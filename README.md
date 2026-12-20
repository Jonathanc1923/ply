# Polymarket 5m Multi-Activo Bot

Bot automatizado en Python para los mercados **Up/Down de 5 minutos** en Polymarket (**BTC, ETH, SOL, XRP, DOGE y BNB**, configurable vía `ASSETS`), basado en valoración por probabilidad log-normal para TWAP de 60 s (feeds USD de Coinbase + Kraken, `priceToBeat` y resolución oficial de Polymarket) frente al libro de órdenes CLOB.

Corre por defecto en modo **paper trading** (`DRY_RUN=true`) sin dinero real y abre operación cuando faltan **menos de 90 segundos** y la probabilidad supera **97%** (`MIN_PROB=0.97`) en la dirección dominante (`Up` o `Down`).

## Despliegue en Render

### Opción A — Blueprint automático (`render.yaml`)
1. Entra a [Render](https://dashboard.render.com) → **New +** → **Blueprint**.
2. Conecta el repositorio `Jonathanc1923/ply`.
3. Render leerá automáticamente `render.yaml` (Python `3.11.11`, región **Frankfurt** para evitar el geobloqueo de Polymarket en EE. UU., modo `DRY_RUN=true`).
4. Haz clic en **Apply**.

### Opción B — Manual (Web Service o Background Worker)
- **Region:** `Frankfurt` (o `Singapore`; evitar regiones de EE. UU. por restricciones de Polymarket).
- **Build Command:** `pip install --upgrade pip && pip install -r requirements.txt`
- **Start Command:** `python -u bot.py`
- **Health Check Path (si usas Web Service):** `/health`

### Panel web y endpoints disponibles (cuando `PORT` está definido, ej. Render Web Service)
- `GET /`: **interfaz gráfica en vivo** (`dashboard.html`) con actualización automática cada 3 segundos:
  - Indicador global **GANANDO / PERDIENDO / NEUTRO**, reloj con zona horaria (`TZ_NAME`) y uptime.
  - KPIs de PnL total, PnL del día, ROI, aciertos, operaciones del día y racha.
  - Panel de los 6 mercados activos de 5 min (precio USD Coinbase/Kraken, strike oficial `priceToBeat`, cuenta regresiva, probabilidad del modelo, asks y mejor edge por moneda).
  - Tabla de **Rendimiento por Activo** y filtro por moneda en el historial.
  - Posiciones abiertas con estado en vivo (**EN GANANCIA / EN PÉRDIDA**).
  - Gráfica de evolución del PnL acumulado, calibración del modelo y tablas de operaciones (`trades.csv`) y ventanas evaluadas (`windows.csv`).
- `GET /api/status`: datos completos en JSON consumidos por el panel (protegido por `REPORT_TOKEN` si está configurado).
- `GET /health`: health check liviano en JSON para Render.
- `GET /report`: reporte en texto plano de `trades.csv` (protegido por `REPORT_TOKEN` si está configurado).

### Pasar a operación 24/7 y modo real
1. **Plan Free vs. 24/7**: en el plan *Free* de Web Service, Render duerme el servicio tras 15 minutos sin tráfico HTTP y borra `trades.csv` / `state.json` en cada redeploy. Para correr 24/7 sin cortes ni pérdida de historial:
   - Usa un plan pago (`Starter`) como **Background Worker** (`type: worker`) o **Web Service** con un **Persistent Disk** montado en `/var/data` y agrega la variable de entorno `DATA_DIR=/var/data`.
2. **Modo real**: solo después de validar ventaja positiva en `--report` / `/report`, añade en Render → **Environment**:
   - `DRY_RUN=false`
   - `POLYMARKET_PRIVATE_KEY=<tu_llave_privada>`
   - `POLYMARKET_WALLET_ADDRESS=<tu_wallet>`
3. **Freno de emergencia en Render**: cambia la variable `STOP=true` y guarda para detener nuevas compras sin perder seguimiento de posiciones abiertas.

## Uso local

```bash
python -m venv venv
# Windows: venv\Scripts\activate  |  Linux/Mac: source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python -u bot.py
```

Para ver el reporte local:
```bash
python bot.py --report
```
