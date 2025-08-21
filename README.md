# ETH Realtime Triggers + FastAPI

FastAPI service that runs a Binance websocket listener for **ETH/USDT** 1-minute candles,
computes RSI, and alerts via Telegram when price crosses **LEVEL_UP/LEVEL_DOWN** or RSI goes
above 70 / below 30. Levels are persisted in `config.yaml` and can be updated via API.

## Files

- `config.yaml` — main config (edit your Telegram TG_TOKEN/TG_CHAT here)
- `config.py` — config manager (loads/saves YAML, thread-safe)
- `eth_realtime_triggers.py` — websocket triggers (can run standalone)
- `app.py` — FastAPI app with endpoints to update levels and control the runner
- `requirements.txt` — Python deps

## Setup

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Edit `config.yaml` and set your `TG_TOKEN` and `TG_CHAT`.

## Run

Start API (autostarts the triggers by default):

```bash
uvicorn app:app --host 0.0.0.0 --port 8000 --reload
uvicorn app:app --host 127.0.0.1 --port 8000 --reload
```

Or run triggers only (no API):

```bash
python eth_realtime_triggers.py
```

## API Endpoints

- `GET /status` — runner status + last price/RSI + (masked) config
- `GET /config` — current config (masked token)
- `PATCH /config/levels` — update levels

Examples:

```bash
# Update both levels
curl -X PATCH "http://localhost:8000/config/levels"   -H "Content-Type: application/json"   -d '{"LEVEL_UP": 4300, "LEVEL_DOWN": 4100}'

# Update one level
curl -X PATCH "http://localhost:8000/config/levels"   -H "Content-Type: application/json"   -d '{"LEVEL_UP": 4400}'
```

Runner controls:

```bash
curl -X POST http://localhost:8000/start
curl -X POST http://localhost:8000/stop
```

## Notes

- Debounce window (`DEBOUNCE_SEC`) controls how often each trigger can fire.
- Config updates are hot—running triggers read values live without restart.
- For production, consider running `uvicorn` behind `systemd` or Docker.




## docker

docker build -f Dockerfile -t realtime-triggers:latest .