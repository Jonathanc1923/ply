#!/usr/bin/env python3
"""
Crypto Up/Down 5m — bot multi-activo para Polymarket
====================================================

Estrategia: ALTA PROBABILIDAD EN CIERRE (< 90 s y probabilidad > 97%) en los mercados 5m de Polymarket
(por defecto: BTC, ETH, SOL, XRP, DOGE, BNB — configurable con ASSETS).

  1. Cada mercado de 5 min tiene un precio de referencia oficial K (priceToBeat: TWAP 60 s de Chainlink).
     Gana "Up" si el TWAP final de 60 s >= K.
  2. Con el precio USD en vivo (promedio Coinbase + Kraken), la volatilidad reciente (sigma/s)
     y el tiempo restante (tau), se calcula continuamente la probabilidad del TWAP final de 60 s.
  3. Cuando faltan menos de 90 s (ENTRY_MIN_REMAINING <= tau < ENTRY_MAX_REMAINING) y la probabilidad
     de "Up" o "Down" supera MIN_PROB (97%), compra en la dirección indicada por esa probabilidad
     siempre que el ask permita ganancia positiva (cost < 1.0) y pasen los filtros de liquidez/riesgo.
  4. Mantiene hasta la resolución oficial de Polymarket y calcula PnL realizado y proyectado en vivo.

Por defecto corre en DRY_RUN (paper trading): NO envía órdenes reales.
"""

import asyncio
import csv
import json
import logging
import math
import os
import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import httpx
import websockets
from dotenv import load_dotenv

load_dotenv()

# ─────────────────────────────── Configuración ───────────────────────────────

def _f(key, default):  return float(os.getenv(key, default))
def _i(key, default):  return int(os.getenv(key, default))
def _b(key, default):  return os.getenv(key, str(default)).strip().lower() in ("1", "true", "yes", "si")


def _assets_env(default: str = "btc,eth,sol,xrp,doge,bnb") -> tuple[str, ...]:
    raw = os.getenv("ASSETS", default)
    items = [a.strip().lower() for a in raw.split(",") if a.strip()]
    seen = []
    for a in items:
        if a not in seen:
            seen.append(a)
    return tuple(seen) or ("btc",)


def _data_path(env_key: str, default_name: str) -> str:
    explicit = os.getenv(env_key, "").strip()
    if explicit:
        return explicit
    data_dir = os.getenv("DATA_DIR", "").strip()
    return os.path.join(data_dir, default_name) if data_dir else default_name


def _ensure_parent_dir(path: str) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


@dataclass
class Config:
    dry_run: bool = _b("DRY_RUN", True)
    stop: bool = _b("STOP", False)
    assets: tuple[str, ...] = _assets_env("btc,eth,sol,xrp,doge,bnb")
    private_key: str = os.getenv("POLYMARKET_PRIVATE_KEY", "")
    wallet: str = os.getenv("POLYMARKET_WALLET_ADDRESS", "")

    # Tamaño y riesgo (globales para todos los activos)
    stake_usd: float = _f("STAKE_USD", 1.0)                 # $ por operación (fijo)
    max_daily_loss: float = _f("MAX_DAILY_LOSS", 10.0)      # se detiene el día al perder esto
    max_trades_day: int = _i("MAX_TRADES_DAY", 500)
    max_open: int = _i("MAX_OPEN", 12)                      # posiciones sin resolver a la vez
    loss_streak_pause: int = _i("LOSS_STREAK_PAUSE", 5)     # pérdidas seguidas → pausa
    pause_minutes: int = _i("PAUSE_MINUTES", 60)

    # Modelo
    fee_rate: float = _f("FEE_RATE", 0.05)                  # fee = acciones*rate*p*(1-p). Oficial 5m = 0.05
    min_prob: float = _f("MIN_PROB", 0.97)                  # probabilidad mínima (> 97%) para entrar
    min_edge: float = _f("MIN_EDGE", -1.0)                  # desactivado por defecto (solo exige prob > MIN_PROB y cost < 1)
    shrink: float = _f("SHRINK", 1.0)                       # 1.0 para no limitar la probabilidad por debajo de 97%
    vol_lookback_s: int = _i("VOL_LOOKBACK_S", 900)
    vol_floor: float = _f("VOL_FLOOR", 0.00004)             # sigma mínima por segundo
    vol_max: float = _f("VOL_MAX", 0.00080)                 # sigma máxima: por encima = noticias/caos → no operar
    oracle_basis_sigma: float = _f("ORACLE_BASIS_SIGMA", 0.00025)  # margen incertidumbre feed USD vs Chainlink TWAP

    # Cuándo entrar (< 90 s restantes y probabilidad > 97%)
    entry_min_remaining: int = _i("ENTRY_MIN_REMAINING", 3)     # evitar los últimos 3 s donde la orden no alcanza a llenar
    entry_max_remaining: int = _i("ENTRY_MAX_REMAINING", 90)    # entrar solo cuando falten < 90 s para el cierre
    min_price: float = _f("MIN_PRICE", 0.01)
    max_price: float = _f("MAX_PRICE", 0.99)                # nunca comprar a $1.00 (ganancia 0)
    max_spread: float = _f("MAX_SPREAD", 0.08)
    min_depth_usd: float = _f("MIN_DEPTH_USD", 2.0)         # liquidez mínima en el ask (hasta +1 centavo)
    max_feed_age_s: float = _f("MAX_FEED_AGE_S", 15.0)      # tolera pares con menor frecuencia de tick (BNB/DOGE)
    max_feed_divergence: float = _f("MAX_FEED_DIVERGENCE", 0.0025)  # Coinbase vs Kraken (USD)
    tick_interval_s: float = _f("TICK_INTERVAL_S", 1.0)

    trades_csv: str = _data_path("TRADES_CSV", "trades.csv")
    windows_csv: str = _data_path("WINDOWS_CSV", "windows.csv")
    state_file: str = _data_path("STATE_FILE", "state.json")
    tz: str = os.getenv("TZ_NAME", "America/Lima")

    # Servidor HTTP opcional (para Render Web Service: usa PORT si está definido)
    port: int | None = int(os.getenv("PORT")) if os.getenv("PORT", "").strip().isdigit() else None
    report_token: str = os.getenv("REPORT_TOKEN", "").strip()


CFG = Config()
WINDOW = 300
TWAP_WINDOW = 60.0
GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
KRAKEN_WS = "wss://ws.kraken.com/v2"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    datefmt="%H:%M:%S")
log = logging.getLogger("poly5m")


# ─────────────────────────────── Matemática ───────────────────────────────

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def prob_up(
    S: float,
    K: float,
    sigma_s: float,
    tau_s: float,
    shrink: float,
    twap_so_far: float | None = None,
    basis_sigma: float = 0.00025,
) -> float:
    """Probabilidad de que el TWAP final de 60 s termine >= K. sigma_s = volatilidad por segundo (log)."""
    if tau_s <= 0:
        ref = twap_so_far if twap_so_far is not None else S
        return 1.0 if ref >= K else 0.0
    if tau_s >= TWAP_WINDOW:
        s_eff = S
        tau_eff = tau_s - (2.0 * TWAP_WINDOW / 3.0)     # varianza exacta del TWAP de 60 s: tau - 40
    else:
        elapsed = TWAP_WINDOW - tau_s
        s_eff = ((elapsed * twap_so_far + tau_s * S) / TWAP_WINDOW) if twap_so_far is not None else S
        tau_eff = (tau_s / 3.0) * ((tau_s / TWAP_WINDOW) ** 2)
    denom = math.hypot(sigma_s * math.sqrt(max(tau_eff, 0.0)), basis_sigma)
    if denom <= 0:
        return 1.0 if s_eff >= K else 0.0
    z = math.log(s_eff / K) / denom
    p = norm_cdf(z)
    return 0.5 + shrink * (p - 0.5)


def fee_per_share(price: float, rate: float) -> float:
    return rate * price * (1.0 - price)


def cost_per_share(ask: float, rate: float) -> float:
    return ask + fee_per_share(ask, rate)


def asset_from_slug(slug: str) -> str:
    return slug.split("-", 1)[0].lower() if slug else ""


# ─────────────────────────────── Feeds de precio multi-activo ───────────────────────────────

class MultiPriceFeed:
    """Feeds USD reales (Coinbase + Kraken, sin sesgo USDT) para múltiples activos en 2 WebSockets."""

    def __init__(self, assets: tuple[str, ...]):
        self.assets = assets
        self.last = {a: {"coinbase": (None, 0.0), "kraken": (None, 0.0)} for a in assets}
        self.samples = {a: deque(maxlen=3600) for a in assets}

    def _set(self, asset: str, src: str, price):
        if asset in self.last:
            self.last[asset][src] = (float(price), time.time())

    def fresh(self, asset: str, src: str):
        p, t = self.last[asset][src]
        return p if p is not None and time.time() - t <= CFG.max_feed_age_s else None

    def price(self, asset: str):
        a, b = self.fresh(asset, "coinbase"), self.fresh(asset, "kraken")
        if a and b:
            return 0.5 * (a + b)
        return a or b

    def divergence_ok(self, asset: str):
        a, b = self.fresh(asset, "coinbase"), self.fresh(asset, "kraken")
        if a and b:
            return abs(a - b) / a <= CFG.max_feed_divergence
        return True

    def twap_since(self, asset: str, start_ts: float) -> float | None:
        pts = [p for t, p in self.samples[asset] if t >= start_ts]
        return (sum(pts) / len(pts)) if pts else None

    def vol_sample_count(self, asset: str, now: float | None = None) -> int:
        cutoff = (now if now is not None else time.time()) - CFG.vol_lookback_s
        return sum(1 for t, _ in self.samples[asset] if t >= cutoff)

    def sigma_per_second(self, asset: str):
        cutoff = time.time() - CFG.vol_lookback_s
        pts = [p for t, p in self.samples[asset] if t >= cutoff]
        if len(pts) < 120:
            return None
        rets = [math.log(pts[i] / pts[i - 1]) for i in range(1, len(pts)) if pts[i - 1] > 0]
        if len(rets) < 2:
            return None
        m = sum(rets) / len(rets)
        var = sum((r - m) ** 2 for r in rets) / max(1, len(rets) - 1)
        return max(math.sqrt(var), CFG.vol_floor)

    async def sampler(self):
        while True:
            now_i = int(time.time())
            for a in self.assets:
                p = self.price(a)
                if p:
                    self.samples[a].append((now_i, p))
            await asyncio.sleep(1.0 - (time.time() % 1.0))

    async def coinbase_ws(self):
        products = [f"{a.upper()}-USD" for a in self.assets]
        sub = {"type": "subscribe", "product_ids": products, "channels": ["ticker"]}
        while True:
            try:
                async with websockets.connect(COINBASE_WS, ping_interval=20) as ws:
                    await ws.send(json.dumps(sub))
                    log.info(f"Coinbase USD WS conectado ({', '.join(products)})")
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except (ValueError, TypeError):
                            continue
                        if msg.get("type") == "ticker" and msg.get("price") and msg.get("product_id"):
                            asset = str(msg["product_id"]).split("-", 1)[0].lower()
                            self._set(asset, "coinbase", msg["price"])
            except Exception as e:
                log.warning(f"Coinbase WS caído: {e}; reintento en 3 s")
                await asyncio.sleep(3)

    async def kraken_ws(self):
        symbols = [f"{a.upper()}/USD" for a in self.assets]
        sub = {"method": "subscribe", "params": {"channel": "ticker", "symbol": symbols}}
        while True:
            try:
                async with websockets.connect(KRAKEN_WS, ping_interval=20) as ws:
                    await ws.send(json.dumps(sub))
                    log.info(f"Kraken USD WS conectado ({', '.join(symbols)})")
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except (ValueError, TypeError):
                            continue
                        if msg.get("channel") == "ticker" and msg.get("data"):
                            for item in msg["data"]:
                                sym = str(item.get("symbol", ""))
                                last_px = item.get("last")
                                if "/" in sym and last_px:
                                    asset = sym.split("/", 1)[0].lower()
                                    self._set(asset, "kraken", last_px)
            except Exception as e:
                log.warning(f"Kraken WS caído: {e}; reintento en 3 s")
                await asyncio.sleep(3)


# ─────────────────────────────── Polymarket datos ───────────────────────────────

@dataclass
class Market:
    asset: str
    window_start: int
    slug: str
    tokens: dict            # {"Up": token_id, "Down": token_id}
    strike: float | None = None


async def fetch_event_strike(http: httpx.AsyncClient, slug: str) -> float | None:
    """Lee el priceToBeat oficial (Chainlink 60s TWAP) desde Gamma /events."""
    r = await http.get(f"{GAMMA}/events", params={"slug": slug})
    if r.status_code != 200:
        return None
    data = r.json()
    if not data:
        return None
    meta = (data[0] or {}).get("eventMetadata") or {}
    if isinstance(meta, dict) and meta.get("priceToBeat") is not None:
        return float(meta["priceToBeat"])
    return None


async def fetch_market(http: httpx.AsyncClient, asset: str, ws_ts: int) -> Market | None:
    slug = f"{asset}-updown-5m-{ws_ts}"
    strike = None
    m = None

    r_ev = await http.get(f"{GAMMA}/events", params={"slug": slug})
    if r_ev.status_code == 200 and r_ev.json():
        ev = r_ev.json()[0]
        meta = ev.get("eventMetadata") or {}
        if isinstance(meta, dict) and meta.get("priceToBeat") is not None:
            strike = float(meta["priceToBeat"])
        mkts = ev.get("markets") or []
        if mkts:
            m = mkts[0]

    if m is None:
        r = await http.get(f"{GAMMA}/markets/slug/{slug}")
        if r.status_code != 200:
            return None
        m = r.json()
        meta = m.get("eventMetadata") or {}
        if strike is None and isinstance(meta, dict) and meta.get("priceToBeat") is not None:
            strike = float(meta["priceToBeat"])

    outcomes = json.loads(m["outcomes"]) if isinstance(m["outcomes"], str) else m["outcomes"]
    ids = json.loads(m["clobTokenIds"]) if isinstance(m["clobTokenIds"], str) else m["clobTokenIds"]
    tokens = {str(o).strip().capitalize(): t for o, t in zip(outcomes, ids)}
    if "Up" not in tokens or "Down" not in tokens:
        log.warning(f"Outcomes inesperados en {slug}: {outcomes}")
        return None
    return Market(asset, ws_ts, slug, tokens, strike)


async def fetch_book(http: httpx.AsyncClient, token_id: str):
    r = await http.get(f"{CLOB}/book", params={"token_id": token_id})
    r.raise_for_status()
    b = r.json()
    asks = [(float(a["price"]), float(a["size"])) for a in b.get("asks", [])]
    bids = [(float(x["price"]), float(x["size"])) for x in b.get("bids", [])]
    if not asks:
        return None
    best_ask = min(p for p, _ in asks)
    best_bid = max((p for p, _ in bids), default=0.0)
    depth = sum(p * s for p, s in asks if p <= best_ask + 0.01 + 1e-9)
    return {"ask": best_ask, "bid": best_bid, "spread": best_ask - best_bid, "depth_usd": depth}


async def fetch_resolution(http: httpx.AsyncClient, slug: str):
    """Devuelve 'Up' / 'Down' con la resolución oficial de Polymarket (funciona también en mercados cerrados)."""
    r = await http.get(f"{GAMMA}/markets/slug/{slug}")
    if r.status_code == 200:
        m = r.json()
        prices = m.get("outcomePrices")
        outcomes = m.get("outcomes")
        if prices and outcomes:
            prices = json.loads(prices) if isinstance(prices, str) else prices
            outcomes = json.loads(outcomes) if isinstance(outcomes, str) else outcomes
            for o, p in zip(outcomes, prices):
                if float(p) >= 0.99:
                    return str(o).strip().capitalize()

    r_ev = await http.get(f"{GAMMA}/events", params={"slug": slug})
    if r_ev.status_code == 200 and r_ev.json():
        meta = (r_ev.json()[0] or {}).get("eventMetadata") or {}
        if isinstance(meta, dict) and meta.get("finalPrice") is not None and meta.get("priceToBeat") is not None:
            return "Up" if float(meta["finalPrice"]) >= float(meta["priceToBeat"]) else "Down"
    return None


# ─────────────────────────────── Ejecución ───────────────────────────────

class Executor:
    def __init__(self):
        self.client = None

    async def _client(self):
        if self.client is None:
            from polymarket import AsyncSecureClient        # pip install polymarket-client
            self.client = await AsyncSecureClient.create(private_key=CFG.private_key, wallet=CFG.wallet)
        return self.client

    async def buy(self, token_id: str, amount: float, ref_ask: float):
        """Devuelve (ok, precio_promedio_estimado, acciones, detalle)."""
        est_shares = amount / cost_per_share(ref_ask, CFG.fee_rate)
        if CFG.dry_run:
            return True, ref_ask, est_shares, "paper"
        c = await self._client()
        resp = await c.place_market_order(asset_id=token_id, side="BUY", amount=f"{amount:.2f}")
        if not resp.ok:
            return False, None, 0.0, f"rechazada: {resp.message}"
        return True, ref_ask, est_shares, f"order_id={getattr(resp, 'order_id', '?')}"


# ─────────────────────────────── Riesgo + estado ───────────────────────────────

class Risk:
    def __init__(self):
        self.s = {"day": "", "pnl_day": 0.0, "trades_day": 0, "loss_streak": 0,
                  "pause_until": 0.0, "open": [], "pnl_total": 0.0}
        if os.path.exists(CFG.state_file):
            try:
                with open(CFG.state_file, encoding="utf-8") as f:
                    self.s.update(json.load(f))
            except Exception:
                pass
        self._roll_day()

    def save(self):
        _ensure_parent_dir(CFG.state_file)
        with open(CFG.state_file, "w", encoding="utf-8") as f:
            json.dump(self.s, f, indent=2)

    def _roll_day(self):
        today = datetime.now(ZoneInfo(CFG.tz)).strftime("%Y-%m-%d")
        if self.s["day"] != today:
            self.s.update(day=today, pnl_day=0.0, trades_day=0)
            self.save()

    def can_trade(self):
        self._roll_day()
        if CFG.stop or os.path.exists("STOP"):
            return False, "detenido (STOP)"
        if self.s["pnl_day"] <= -CFG.max_daily_loss:
            return False, "límite de pérdida diaria"
        if self.s["trades_day"] >= CFG.max_trades_day:
            return False, "máximo de operaciones del día"
        if time.time() < self.s["pause_until"]:
            return False, "pausa por racha perdedora"
        if len(self.s["open"]) >= CFG.max_open:
            return False, "máximo de posiciones abiertas"
        return True, ""

    def on_open(self, pos: dict):
        self.s["open"].append(pos)
        self.s["trades_day"] += 1
        self.save()

    def on_close(self, pos: dict, pnl: float):
        self.s["open"] = [p for p in self.s["open"] if p["slug"] != pos["slug"]]
        self.s["pnl_day"] += pnl
        self.s["pnl_total"] += pnl
        if pnl < 0:
            self.s["loss_streak"] += 1
            if self.s["loss_streak"] >= CFG.loss_streak_pause:
                self.s["pause_until"] = time.time() + CFG.pause_minutes * 60
                self.s["loss_streak"] = 0
                log.warning(f"{CFG.loss_streak_pause} pérdidas seguidas → pausa de {CFG.pause_minutes} min")
        else:
            self.s["loss_streak"] = 0
        self.save()


TRADE_FIELDS = ["opened_at", "asset", "slug", "side", "strike", "spot", "remaining_s", "sigma_s",
                "p_model", "ask", "cost", "edge", "stake", "shares", "mode", "detail",
                "result", "pnl", "closed_at"]
WINDOW_FIELDS = ["window_start", "asset", "slug", "strike", "traded", "best_edge", "last_skip_reason"]


def append_csv(path, fields, row):
    _ensure_parent_dir(path)
    new = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if new:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in fields})


def read_csv_rows(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    try:
        with open(path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
            for r in rows:
                if not r.get("asset") and r.get("slug"):
                    r["asset"] = asset_from_slug(r["slug"])
            return rows
    except Exception:
        return []


def _fmt_local_iso(iso_str: str | None, tz: ZoneInfo) -> str:
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(tz).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return iso_str


def rewrite_trade(path, slug, updates):
    if not os.path.exists(path):
        return
    rows = read_csv_rows(path)
    for r in rows:
        if r["slug"] == slug and not r.get("result"):
            r.update({k: str(v) for k, v in updates.items()})
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=TRADE_FIELDS)
        w.writeheader()
        w.writerows([{k: r.get(k, "") for k in TRADE_FIELDS} for r in rows])


# ─────────────────────────────── Bot ───────────────────────────────

class Bot:
    def __init__(self):
        self.assets = CFG.assets
        self.feed = MultiPriceFeed(self.assets)
        self.risk = Risk()
        self.exe = Executor()
        self.markets: dict[str, Market | None] = {a: None for a in self.assets}
        self.traded_window: dict[str, int | None] = {a: None for a in self.assets}
        self.win_stats: dict[str, dict] = {a: {} for a in self.assets}
        self.live_quote: dict[str, dict] = {a: {} for a in self.assets}
        self._last_strike_poll: dict[str, float] = {a: 0.0 for a in self.assets}
        self.started_at = time.time()

    async def run(self):
        mode = "PAPER (sin dinero real)" if CFG.dry_run else "REAL"
        assets_lbl = ", ".join(a.upper() for a in self.assets)
        log.info(
            f"Modo {mode} | activos [{assets_lbl}] | regla: <{CFG.entry_max_remaining}s y prob >{CFG.min_prob:.0%} | "
            f"stake ${CFG.stake_usd} | max_price {CFG.max_price:.2f} | fee_rate {CFG.fee_rate}"
        )
        if not CFG.dry_run and (not CFG.private_key or not CFG.wallet):
            sys.exit("Faltan POLYMARKET_PRIVATE_KEY / POLYMARKET_WALLET_ADDRESS en .env")
        limits = httpx.Limits(max_connections=40, max_keepalive_connections=20)
        async with httpx.AsyncClient(timeout=8.0, limits=limits) as http:
            tasks = [
                self.feed.coinbase_ws(),
                self.feed.kraken_ws(),
                self.feed.sampler(),
                self.loop(http),
                self.settler(http),
            ]
            if CFG.port is not None:
                tasks.append(self.http_server(CFG.port))
            await asyncio.gather(*tasks)

    def _status_payload(self) -> dict:
        now = time.time()
        tz = ZoneInfo(CFG.tz)
        local_dt = datetime.fromtimestamp(now, tz=tz)
        can_trade, block_reason = self.risk.can_trade()

        ws_ts = int(now // WINDOW * WINDOW)
        remaining = max(0.0, ws_ts + WINDOW - now)

        markets_list = []
        for a in self.assets:
            px = self.feed.price(a)
            cb = self.feed.fresh(a, "coinbase")
            kr = self.feed.fresh(a, "kraken")
            sigma = self.feed.sigma_per_second(a)
            vol_pts = self.feed.vol_sample_count(a, now)
            mkt = self.markets.get(a)
            st = self.win_stats[a].get(ws_ts, {})
            lq = self.live_quote.get(a, {})
            strike = mkt.strike if (mkt and mkt.window_start == ws_ts) else None
            p_up_live = None
            if px and strike and sigma and remaining > 0:
                twap_cur = self.feed.twap_since(a, ws_ts + WINDOW - TWAP_WINDOW) if remaining < TWAP_WINDOW else None
                p_up_live = round(
                    prob_up(px, strike, sigma, remaining, CFG.shrink, twap_cur, CFG.oracle_basis_sigma), 4
                )
            markets_list.append({
                "asset": a,
                "symbol": a.upper(),
                "slug": mkt.slug if (mkt and mkt.window_start == ws_ts) else f"{a}-updown-5m-{ws_ts}",
                "loaded": bool(mkt and mkt.window_start == ws_ts),
                "window_start": ws_ts,
                "window_end": ws_ts + WINDOW,
                "window_start_local": datetime.fromtimestamp(ws_ts, tz=tz).strftime("%H:%M:%S"),
                "window_end_local": datetime.fromtimestamp(ws_ts + WINDOW, tz=tz).strftime("%H:%M:%S"),
                "remaining_s": int(remaining),
                "price": px,
                "coinbase": cb,
                "kraken": kr,
                "divergence_ok": self.feed.divergence_ok(a),
                "sigma_s": round(sigma, 6) if sigma is not None else None,
                "vol_samples": vol_pts,
                "vol_required": 120,
                "strike": strike,
                "traded": bool(st.get("traded", False)),
                "best_edge": round(st["best_edge"], 4) if st.get("best_edge", -1.0) > -0.99 else None,
                "last_skip_reason": st.get("reason", ""),
                "p_up": p_up_live,
                "p_down": round(1.0 - p_up_live, 4) if p_up_live is not None else None,
                "up_ask": lq.get("up_ask"),
                "down_ask": lq.get("down_ask"),
            })

        all_trades = read_csv_rows(CFG.trades_csv)
        closed = [r for r in all_trades if r.get("result")]
        n = len(closed)
        wins = sum(r["result"] == "WIN" for r in closed)
        losses = n - wins
        pnl_csv = sum(float(r["pnl"]) for r in closed) if n else 0.0
        staked_total = sum(float(r["stake"]) for r in closed) if n else 0.0
        avg_p = (sum(float(r["p_model"]) for r in closed) / n) if n else None
        avg_cost = (sum(float(r["cost"]) for r in closed) / n) if n else None
        win_rate = (wins / n) if n else None
        roi = (pnl_csv / staked_total) if staked_total > 0 else None

        # Desglose por activo
        open_by_asset = {}
        for pos in self.risk.s["open"]:
            pa = pos.get("asset") or asset_from_slug(pos.get("slug", ""))
            open_by_asset[pa] = open_by_asset.get(pa, 0) + 1

        by_asset = []
        asset_order = list(self.assets) + sorted({r["asset"] for r in all_trades if r.get("asset") and r["asset"] not in self.assets})
        for a in asset_order:
            a_closed = [r for r in closed if r.get("asset") == a]
            an = len(a_closed)
            aw = sum(r["result"] == "WIN" for r in a_closed)
            al = an - aw
            apnl = sum(float(r["pnl"]) for r in a_closed) if an else 0.0
            astk = sum(float(r["stake"]) for r in a_closed) if an else 0.0
            by_asset.append({
                "asset": a,
                "symbol": a.upper(),
                "closed": an,
                "wins": aw,
                "losses": al,
                "open": open_by_asset.get(a, 0),
                "win_rate": round(aw / an, 4) if an else None,
                "staked": round(astk, 2),
                "pnl": round(apnl, 4),
                "roi": round(apnl / astk, 4) if astk > 0 else None,
                "avg_p_model": round(sum(float(r["p_model"]) for r in a_closed) / an, 4) if an else None,
                "avg_cost": round(sum(float(r["cost"]) for r in a_closed) / an, 4) if an else None,
            })

        equity_curve = []
        cum = 0.0
        for r in closed:
            pnl_val = float(r["pnl"])
            cum += pnl_val
            equity_curve.append({
                "t": _fmt_local_iso(r.get("closed_at") or r.get("opened_at"), tz),
                "asset": r.get("asset", ""),
                "slug": r.get("slug", ""),
                "pnl": round(pnl_val, 4),
                "cum_pnl": round(cum, 4),
                "result": r.get("result", ""),
            })

        buckets = {}
        for r in closed:
            k = min(int(float(r["p_model"]) * 10), 9)
            buckets.setdefault(k, []).append(r["result"] == "WIN")
        calibration = [
            {
                "bucket": f"{k * 10}-{k * 10 + 10}%",
                "count": len(v),
                "wins": sum(v),
                "win_rate": round(sum(v) / len(v), 4),
                "expected": round((k * 10 + 5) / 100.0, 2),
            }
            for k, v in sorted(buckets.items())
        ]

        open_positions = []
        open_projected_pnl = 0.0
        for pos in self.risk.s["open"]:
            pa = pos.get("asset") or asset_from_slug(pos.get("slug", ""))
            cur_px = self.feed.price(pa) if pa in self.feed.last else None
            rem_pos = int(pos["end"] - now)
            in_the_money = None
            proj_pnl = 0.0
            if cur_px is not None and pos.get("strike") is not None:
                in_the_money = (cur_px >= pos["strike"]) if pos["side"] == "Up" else (cur_px < pos["strike"])
                proj_pnl = (pos["shares"] - pos["stake"]) if in_the_money else -pos["stake"]
                open_projected_pnl += proj_pnl
            open_positions.append({
                **pos,
                "asset": pa,
                "symbol": pa.upper(),
                "current_price": cur_px,
                "end_local": datetime.fromtimestamp(pos["end"], tz=tz).strftime("%H:%M:%S"),
                "remaining_s": rem_pos,
                "in_the_money": in_the_money,
                "projected_pnl": round(proj_pnl, 4) if in_the_money is not None else None,
            })

        recent_trades = []
        for r in reversed(all_trades[-150:]):
            recent_trades.append({
                **r,
                "symbol": (r.get("asset") or asset_from_slug(r.get("slug", ""))).upper(),
                "opened_local": _fmt_local_iso(r.get("opened_at"), tz),
                "closed_local": _fmt_local_iso(r.get("closed_at"), tz),
            })

        all_windows = read_csv_rows(CFG.windows_csv)
        recent_windows = []
        for w in reversed(all_windows[-60:]):
            ws_val = int(float(w["window_start"])) if w.get("window_start") else 0
            recent_windows.append({
                **w,
                "symbol": (w.get("asset") or asset_from_slug(w.get("slug", ""))).upper(),
                "time_local": datetime.fromtimestamp(ws_val, tz=tz).strftime("%Y-%m-%d %H:%M:%S") if ws_val else "",
            })

        pnl_total = self.risk.s["pnl_total"]
        pnl_day = self.risk.s["pnl_day"]
        pnl_live_total = pnl_total + open_projected_pnl
        pnl_live_day = pnl_day + open_projected_pnl

        return {
            "status": "ok",
            "mode": "paper" if CFG.dry_run else "real",
            "assets": list(self.assets),
            "stopped": CFG.stop or os.path.exists("STOP"),
            "can_trade": can_trade,
            "block_reason": block_reason,
            "tz": CFG.tz,
            "server_time_iso": datetime.fromtimestamp(now, tz=timezone.utc).isoformat(timespec="seconds"),
            "local_time": local_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "uptime_s": int(now - self.started_at),
            "pause_remaining_s": max(0, int(self.risk.s["pause_until"] - now)),
            "window": {
                "window_start": ws_ts,
                "window_end": ws_ts + WINDOW,
                "window_start_local": datetime.fromtimestamp(ws_ts, tz=tz).strftime("%H:%M:%S"),
                "window_end_local": datetime.fromtimestamp(ws_ts + WINDOW, tz=tz).strftime("%H:%M:%S"),
                "remaining_s": int(remaining),
            },
            "markets": markets_list,
            "by_asset": by_asset,
            "summary": {
                "day": self.risk.s["day"],
                "pnl_day": round(pnl_day, 4),
                "pnl_total": round(pnl_total, 4),
                "open_projected_pnl": round(open_projected_pnl, 4),
                "pnl_live_day": round(pnl_live_day, 4),
                "pnl_live_total": round(pnl_live_total, 4),
                "verdict": "GANANDO" if pnl_live_total > 0.0001 else ("PERDIENDO" if pnl_live_total < -0.0001 else "NEUTRO"),
                "day_verdict": "GANANDO" if pnl_live_day > 0.0001 else ("PERDIENDO" if pnl_live_day < -0.0001 else "NEUTRO"),
                "trades_day": self.risk.s["trades_day"],
                "max_trades_day": CFG.max_trades_day,
                "max_daily_loss": CFG.max_daily_loss,
                "loss_streak": self.risk.s["loss_streak"],
                "loss_streak_pause": CFG.loss_streak_pause,
                "open_count": len(self.risk.s["open"]),
                "max_open": CFG.max_open,
                "stake_usd": CFG.stake_usd,
                "min_prob": CFG.min_prob,
                "entry_max_remaining": CFG.entry_max_remaining,
                "min_edge": CFG.min_edge,
                "min_price": CFG.min_price,
                "max_price": CFG.max_price,
                "shrink": CFG.shrink,
                "fee_rate": CFG.fee_rate,
                "closed_count": n,
                "wins": wins,
                "losses": losses,
                "win_rate": round(win_rate, 4) if win_rate is not None else None,
                "staked_total": round(staked_total, 2),
                "roi": round(roi, 4) if roi is not None else None,
                "avg_p_model": round(avg_p, 4) if avg_p is not None else None,
                "avg_cost": round(avg_cost, 4) if avg_cost is not None else None,
            },
            "open_positions": open_positions,
            "equity_curve": equity_curve,
            "calibration": calibration,
            "trades": recent_trades,
            "windows": recent_windows,
        }

    async def http_server(self, port: int):
        """Servidor HTTP liviano para dashboard, health checks y reporte (usado en Render Web Service)."""
        dashboard_path = Path(__file__).resolve().parent / "dashboard.html"

        def _is_authorized(parsed, headers) -> bool:
            if not CFG.report_token:
                return True
            q_token = (parse_qs(parsed.query).get("token") or [""])[0]
            auth_hdr = headers.get("authorization", "")
            bearer = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else ""
            return (q_token == CFG.report_token) or (bearer == CFG.report_token)

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                try:
                    raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
                except Exception:
                    return
                lines = raw.decode("utf-8", errors="ignore").split("\r\n")
                req_line = lines[0] if lines else ""
                parts = req_line.split(" ")
                method = parts[0].upper() if len(parts) >= 1 else "GET"
                target = parts[1] if len(parts) >= 2 else "/"
                parsed = urlsplit(target)
                path = parsed.path
                headers = {}
                for line in lines[1:]:
                    if ":" in line:
                        k, v = line.split(":", 1)
                        headers[k.strip().lower()] = v.strip()

                status = "200 OK"
                ctype = "application/json; charset=utf-8"
                body = ""

                if path == "/":
                    if dashboard_path.exists():
                        ctype = "text/html; charset=utf-8"
                        body = dashboard_path.read_text(encoding="utf-8")
                    else:
                        body = json.dumps({"status": "ok", "mode": "paper" if CFG.dry_run else "real"})
                elif path == "/health":
                    payload = {
                        "status": "ok",
                        "mode": "paper" if CFG.dry_run else "real",
                        "assets": list(self.assets),
                        "stopped": CFG.stop or os.path.exists("STOP"),
                        "day": self.risk.s["day"],
                        "trades_day": self.risk.s["trades_day"],
                        "open_positions": len(self.risk.s["open"]),
                        "pnl_day": round(self.risk.s["pnl_day"], 4),
                        "pnl_total": round(self.risk.s["pnl_total"], 4),
                        "prices": {a: self.feed.price(a) for a in self.assets},
                    }
                    body = json.dumps(payload, indent=2)
                elif path == "/api/status":
                    if not _is_authorized(parsed, headers):
                        status = "401 Unauthorized"
                        body = json.dumps({"error": "Unauthorized"})
                    else:
                        body = json.dumps(self._status_payload())
                elif path == "/report":
                    if not _is_authorized(parsed, headers):
                        status = "401 Unauthorized"
                        ctype = "text/plain; charset=utf-8"
                        body = "Unauthorized\n"
                    else:
                        ctype = "text/plain; charset=utf-8"
                        body = build_report() + "\n"
                else:
                    status = "404 Not Found"
                    ctype = "text/plain; charset=utf-8"
                    body = "Not Found\n"

                data = body.encode("utf-8")
                resp = (
                    f"HTTP/1.1 {status}\r\n"
                    f"Content-Type: {ctype}\r\n"
                    f"Cache-Control: no-store\r\n"
                    f"Content-Length: {len(data)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("utf-8")
                writer.write(resp)
                if method != "HEAD":
                    writer.write(data)
                await writer.drain()
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

        server = await asyncio.start_server(handle, host="0.0.0.0", port=port)
        log.info(f"Servidor HTTP activo en 0.0.0.0:{port} (/, /health, /api/status, /report)")
        async with server:
            await server.serve_forever()

    def _close_window_log(self, asset: str):
        mkt = self.markets.get(asset)
        if mkt and mkt.window_start in self.win_stats[asset]:
            st = self.win_stats[asset].pop(mkt.window_start)
            append_csv(CFG.windows_csv, WINDOW_FIELDS, {
                "window_start": mkt.window_start, "asset": asset, "slug": mkt.slug,
                "strike": mkt.strike, "traded": st["traded"],
                "best_edge": round(st["best_edge"], 4), "last_skip_reason": st["reason"]})

    async def loop(self, http):
        while True:
            try:
                await self.tick(http)
            except Exception as e:
                log.error(f"tick: {e}")
            await asyncio.sleep(CFG.tick_interval_s)

    async def _prepare_asset(self, http: httpx.AsyncClient, asset: str, ws_ts: int, now: float, remaining: float):
        """Carga mercado/strike y libros de órdenes del activo; devuelve candidato evaluado o None."""
        mkt = self.markets.get(asset)
        if mkt is None or mkt.window_start != ws_ts:
            self._close_window_log(asset)
            try:
                mkt = await fetch_market(http, asset, ws_ts)
            except Exception as e:
                log.warning(f"fetch_market {asset}: {e}")
                mkt = None
            self.markets[asset] = mkt
            self.live_quote[asset] = {}
            self.win_stats[asset][ws_ts] = {"traded": False, "best_edge": -1.0, "reason": "sin evaluar"}
            if mkt:
                log.info(f"Ventana {mkt.slug} cargada" + (f" (strike {mkt.strike})" if mkt.strike else ""))
            return None

        st = self.win_stats[asset].setdefault(ws_ts, {"traded": False, "best_edge": -1.0, "reason": ""})

        def skip(reason):
            st["reason"] = reason
            return None

        if mkt.strike is None:
            if now - self._last_strike_poll[asset] >= 3.0:
                self._last_strike_poll[asset] = now
                try:
                    mkt.strike = await fetch_event_strike(http, mkt.slug)
                    if mkt.strike is not None:
                        log.info(f"Strike oficial {mkt.slug}: {mkt.strike}")
                except Exception as e:
                    log.warning(f"fetch_event_strike {mkt.slug}: {e}")
            if mkt.strike is None:
                return skip("esperando priceToBeat oficial")

        if self.traded_window.get(asset) == ws_ts:
            return skip("ya se operó esta ventana")
        if not (CFG.entry_min_remaining <= remaining < CFG.entry_max_remaining):
            return skip(f"esperando < {CFG.entry_max_remaining} s (faltan {int(remaining)} s)")

        ok, why = self.risk.can_trade()
        if not ok:
            return skip(why)

        S = self.feed.price(asset)
        if S is None:
            return skip("feed de precio viejo")
        if not self.feed.divergence_ok(asset):
            return skip("Coinbase y Kraken divergen")
        sigma = self.feed.sigma_per_second(asset)
        if sigma is None:
            return skip("calentando volatilidad")
        if sigma > CFG.vol_max:
            return skip("volatilidad extrema")

        twap_cur = self.feed.twap_since(asset, ws_ts + WINDOW - TWAP_WINDOW) if remaining < TWAP_WINDOW else None
        p_up = prob_up(S, mkt.strike, sigma, remaining, CFG.shrink, twap_cur, CFG.oracle_basis_sigma)
        p_down = 1.0 - p_up

        # Dirección marcada por la probabilidad dominante
        if p_up >= p_down:
            target_side, target_p = "Up", p_up
        else:
            target_side, target_p = "Down", p_down

        if target_p <= CFG.min_prob:
            return skip(f"prob. {target_side} {target_p:.1%} <= {CFG.min_prob:.0%}")

        try:
            books = await asyncio.gather(
                fetch_book(http, mkt.tokens["Up"]),
                fetch_book(http, mkt.tokens["Down"]),
            )
        except Exception as e:
            return skip(f"error libro: {e}")

        self.live_quote[asset] = {
            "up_ask": books[0]["ask"] if books[0] else None,
            "down_ask": books[1]["ask"] if books[1] else None,
        }

        b = books[0] if target_side == "Up" else books[1]
        if not b:
            return skip(f"libro vacío ({target_side})")
        if not (CFG.min_price <= b["ask"] <= CFG.max_price):
            return skip(f"ask {b['ask']:.2f} fuera de rango ({CFG.min_price:.2f}-{CFG.max_price:.2f})")

        cost = cost_per_share(b["ask"], CFG.fee_rate)
        if cost >= 1.0:
            return skip(f"sin margen de ganancia (costo {cost:.4f} >= 1.00)")
        edge = target_p - cost
        st["best_edge"] = max(st["best_edge"], edge)

        if edge < CFG.min_edge:
            return skip(f"ventaja insuficiente ({edge:.3f})")
        if b["spread"] > CFG.max_spread:
            return skip(f"spread ancho ({b['spread']:.2f})")
        if b["depth_usd"] < CFG.min_depth_usd:
            return skip(f"poca liquidez (${b['depth_usd']:.2f})")

        return {
            "asset": asset, "market": mkt, "st": st, "side": target_side, "book": b,
            "p": target_p, "cost": cost, "edge": edge, "spot": S, "sigma": sigma, "remaining": remaining,
        }

    async def tick(self, http):
        now = time.time()
        ws_ts = int(now // WINDOW * WINDOW)
        remaining = ws_ts + WINDOW - now

        # Fase 1: preparar mercados y libros en paralelo para todos los activos
        results = await asyncio.gather(
            *(self._prepare_asset(http, a, ws_ts, now, remaining) for a in self.assets),
            return_exceptions=True,
        )

        # Fase 2: ejecutar candidatos ordenados de mayor a menor probabilidad (control de riesgo atómico)
        candidates = [r for r in results if isinstance(r, dict)]
        candidates.sort(key=lambda x: x["p"], reverse=True)

        for cand in candidates:
            asset = cand["asset"]
            mkt = cand["market"]
            st = cand["st"]
            b = cand["book"]

            ok, why = self.risk.can_trade()
            if not ok:
                st["reason"] = why
                continue

            try:
                fresh = await fetch_book(http, mkt.tokens[cand["side"]])
            except Exception:
                st["reason"] = "error al confirmar libro"
                continue
            if not fresh or fresh["ask"] > b["ask"] + 0.01:
                st["reason"] = "el ask se movió"
                continue
            fresh_cost = cost_per_share(fresh["ask"], CFG.fee_rate)
            fresh_edge = cand["p"] - fresh_cost
            if fresh_cost >= 1.0 or fresh_edge < CFG.min_edge or not (CFG.min_price <= fresh["ask"] <= CFG.max_price):
                st["reason"] = "ask ya no rentable al confirmar"
                continue

            ok, fill_px, shares, detail = await self.exe.buy(mkt.tokens[cand["side"]], CFG.stake_usd, fresh["ask"])
            if not ok:
                log.warning(f"Orden falló ({mkt.slug}): {detail}")
                st["reason"] = "orden rechazada"
                continue

            self.traded_window[asset] = ws_ts
            st["traded"] = True
            st["reason"] = "ya se operó esta ventana"
            pos = {"asset": asset, "slug": mkt.slug, "side": cand["side"], "stake": CFG.stake_usd,
                   "shares": shares, "strike": mkt.strike, "end": ws_ts + WINDOW}
            self.risk.on_open(pos)
            append_csv(CFG.trades_csv, TRADE_FIELDS, {
                "opened_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "asset": asset, "slug": mkt.slug, "side": cand["side"], "strike": mkt.strike,
                "spot": cand["spot"], "remaining_s": int(cand["remaining"]), "sigma_s": f"{cand['sigma']:.6f}",
                "p_model": round(cand["p"], 4), "ask": fresh["ask"], "cost": round(fresh_cost, 4),
                "edge": round(fresh_edge, 4), "stake": CFG.stake_usd, "shares": round(shares, 4),
                "mode": "paper" if CFG.dry_run else "real", "detail": detail})
            log.info(f"ENTRADA [{asset.upper()}] {cand['side']} @ {fresh['ask']:.2f} | p={cand['p']:.3f} "
                     f"edge={fresh_edge:.3f} | faltan {int(cand['remaining'])} s | {detail}")

    async def settler(self, http):
        """Resuelve posiciones abiertas únicamente con el resultado oficial de Polymarket."""
        while True:
            await asyncio.sleep(10)
            for pos in list(self.risk.s["open"]):
                if time.time() < pos["end"] + 10:
                    continue
                winner = None
                try:
                    winner = await fetch_resolution(http, pos["slug"])
                except Exception as e:
                    log.warning(f"fetch_resolution {pos['slug']}: {e}")
                if winner is None:
                    continue
                won = winner == pos["side"]
                pnl = (pos["shares"] - pos["stake"]) if won else -pos["stake"]
                self.risk.on_close(pos, pnl)
                rewrite_trade(CFG.trades_csv, pos["slug"], {
                    "result": "WIN" if won else "LOSS", "pnl": round(pnl, 4),
                    "closed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
                asset = (pos.get("asset") or asset_from_slug(pos["slug"])).upper()
                log.info(f"CIERRE [{asset}] {pos['slug']} {pos['side']} → {winner} | pnl {pnl:+.3f} | "
                         f"día {self.risk.s['pnl_day']:+.2f} | total {self.risk.s['pnl_total']:+.2f}")


# ─────────────────────────────── Reporte ───────────────────────────────

def build_report() -> str:
    if not os.path.exists(CFG.trades_csv):
        return "Todavía no hay trades.csv"
    rows = [r for r in read_csv_rows(CFG.trades_csv) if r.get("result")]
    if not rows:
        return "No hay operaciones cerradas todavía"
    n = len(rows)
    wins = sum(r["result"] == "WIN" for r in rows)
    pnl = sum(float(r["pnl"]) for r in rows)
    staked = sum(float(r["stake"]) for r in rows)
    avg_p = sum(float(r["p_model"]) for r in rows) / n
    avg_cost = sum(float(r["cost"]) for r in rows) / n
    lines = [
        f"Operaciones cerradas: {n}",
        f"Aciertos:             {wins}/{n} = {wins / n:.1%}",
        f"Prob. media modelo:   {avg_p:.1%}   (si los aciertos quedan muy por debajo, el modelo está sobreconfiado)",
        f"Costo medio/acción:   {avg_cost:.3f}  (punto de equilibrio: aciertos > costo medio)",
        f"PnL total:            {pnl:+.2f} USD sobre {staked:.2f} USD apostados (ROI {pnl / staked:+.1%})",
    ]
    if n >= 30:
        se = math.sqrt(max(wins / n * (1 - wins / n), 1e-9) / n)
        lines.append(f"Margen sobre equilibrio: {(wins / n - avg_cost):+.3f} ± {1.96 * se:.3f} (95%)")
        lines.append("→ Hay ventaja real solo si el margen es positivo y mayor que el ±.")
    else:
        lines.append("Con menos de 30 operaciones no se puede concluir nada.")

    lines.append("\nDesglose por activo:")
    by_a = {}
    for r in rows:
        by_a.setdefault(r.get("asset", "?").upper(), []).append(r)
    for sym in sorted(by_a):
        ar = by_a[sym]
        an = len(ar)
        aw = sum(x["result"] == "WIN" for x in ar)
        apnl = sum(float(x["pnl"]) for x in ar)
        astk = sum(float(x["stake"]) for x in ar)
        lines.append(f"  {sym:<5s}: {aw:>3}/{an:<3} ({aw / an:5.1%}) | PnL {apnl:+7.2f} USD | ROI {apnl / astk:+6.1%}")

    lines.append("\nCalibración (prob. del modelo vs. aciertos reales):")
    buckets = {}
    for r in rows:
        k = min(int(float(r["p_model"]) * 10), 9)
        buckets.setdefault(k, []).append(r["result"] == "WIN")
    for k in sorted(buckets):
        v = buckets[k]
        lines.append(f"  {k * 10:>2}-{k * 10 + 10}%: {len(v):>4} ops, aciertos {sum(v) / len(v):.0%}")
    return "\n".join(lines)


def report():
    print(build_report())


if __name__ == "__main__":
    if "--report" in sys.argv:
        report()
    else:
        try:
            asyncio.run(Bot().run())
        except KeyboardInterrupt:
            log.info("Detenido por el usuario")
