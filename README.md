# Polymarket BTC Up/Down 5m Bot

Bot automatizado en Python para los mercados **BTC Up/Down de 5 minutos** en Polymarket, basado en valoración por probabilidad log-normal (Chainlink RTDS + Binance) frente al libro de órdenes CLOB.

Corre por defecto en modo **paper trading** (`DRY_RUN=true`) sin dinero real.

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

### Endpoints disponibles (solo cuando `PORT` está definido, ej. Render Web Service)
- `GET /health` o `GET /`: estado del bot en JSON (modo, PnL diario/total, operaciones del día, precio BTC y ventana actual). No expone claves ni direcciones.
- `GET /report`: devuelve el reporte de `trades.csv` (si configuras `REPORT_TOKEN`, requiere `?token=<TOKEN>` o header `Authorization: Bearer <TOKEN>`).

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
