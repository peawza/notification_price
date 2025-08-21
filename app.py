# app.py
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, ConfigDict
from typing import Optional, Dict, Any
import asyncio

from config import ConfigManager
from eth_realtime_triggers import run_triggers, TriggerState

app = FastAPI(
    title="ETH Realtime Strategy API",
    version="2.0.0",
    description=(
        "Realtime Binance klines → Strategy alerts (MTF + Sideway Filter + SR Flip + RSI + Volume + Adaptive RR)\n\n"
        "• Swagger: /docs  • ReDoc: /redoc\n"
        "• Get/patch config: GET /config, PATCH /config/*\n"
        "• Start/Stop worker: POST /start, POST /stop\n"
    ),
    docs_url="/docs",
    redoc_url="/redoc",
)

# serve static UI
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/static/ui_config.html")

# ----- Globals -----
cfg = ConfigManager(path="config.yaml")
state = TriggerState()
stop_event: asyncio.Event = asyncio.Event()
runner_task: Optional[asyncio.Task] = None

# ----- Schemas -----
class PublicConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")
    SYMBOL: str
    INTERVAL: str
    TG_TOKEN: Optional[str] = Field(None, description="masked")
    TG_CHAT: Optional[str] = None
    AUTOSTART: bool = True

    # Indicators
    EMA_FAST: int = 50
    EMA_SLOW: int = 200
    RSI_PERIOD: int = 14
    ADX_PERIOD: int = 14
    ATR_PERIOD: int = 14
    VOL_MA_PERIOD: int = 20

    # MTF
    HIGHER_TF: str = "4h"

    # Sideway filter
    SIDEWAY_ADX_THRESHOLD: float = 20
    SIDEWAY_EMA_DISTANCE: float = 0.02
    SIDEWAY_ATR_THRESHOLD_PCT: float = 0.01

    # Strategy / RR / SR Flip / Risk / Notify
    RR_TREND: float = 1.5
    RR_TREND_STRONG: float = 2.0
    RR_SIDEWAY: float = 1.0
    SR_RETEST_TOLERANCE: float = 0.0015
    TIME_EXIT_BARS: int = 120
    NOTIFY_COOLDOWN_SEC: int = 180
    ADX_STRONG: float = 25

class StatusResponse(BaseModel):
    running: bool
    price: Optional[float] = None
    rsi: Optional[float] = None
    config: PublicConfig

# Patch models (แบ่งตามหมวดให้ UI ใช้งานง่าย)
class IndicatorsPatch(BaseModel):
    EMA_FAST: Optional[int] = None
    EMA_SLOW: Optional[int] = None
    RSI_PERIOD: Optional[int] = None
    ADX_PERIOD: Optional[int] = None
    ATR_PERIOD: Optional[int] = None
    VOL_MA_PERIOD: Optional[int] = None
    INTERVAL: Optional[str] = None
    HIGHER_TF: Optional[str] = None

class SidewayPatch(BaseModel):
    SIDEWAY_ADX_THRESHOLD: Optional[float] = None
    SIDEWAY_EMA_DISTANCE: Optional[float] = None
    SIDEWAY_ATR_THRESHOLD_PCT: Optional[float] = None
    ADX_STRONG: Optional[float] = None

class StrategyPatch(BaseModel):
    RR_TREND: Optional[float] = None
    RR_TREND_STRONG: Optional[float] = None
    RR_SIDEWAY: Optional[float] = None
    SR_RETEST_TOLERANCE: Optional[float] = None
    TIME_EXIT_BARS: Optional[int] = None
    NOTIFY_COOLDOWN_SEC: Optional[int] = None

class TelegramPatch(BaseModel):
    TG_TOKEN: Optional[str] = None
    TG_CHAT: Optional[str] = None

class BasicsPatch(BaseModel):
    SYMBOL: Optional[str] = None
    AUTOSTART: Optional[bool] = None

class MessageResponse(BaseModel):
    message: str
    running: Optional[bool] = None
    config: Optional[PublicConfig] = None

# ----- Worker helpers -----
def is_running() -> bool:
    return runner_task is not None and not runner_task.done()

async def start_worker_if_needed() -> None:
    global runner_task, stop_event
    if not is_running():
        stop_event = asyncio.Event()
        runner_task = asyncio.create_task(run_triggers(cfg, state, stop_event))

async def stop_worker() -> None:
    global runner_task
    if is_running():
        stop_event.set()
        try:
            await asyncio.wait_for(runner_task, timeout=5.0)
        except asyncio.TimeoutError:
            runner_task.cancel()
        runner_task = None

# ----- Lifecycle -----
@app.on_event("startup")
async def on_startup():
    c = cfg.get()
    if getattr(c, "AUTOSTART", True):
        await start_worker_if_needed()

@app.on_event("shutdown")
async def on_shutdown():
    await stop_worker()

# ----- Endpoints -----
@app.get("/status", response_model=StatusResponse, tags=["status"])
async def get_status():
    return {
        "running": is_running(),
        "price": state.last_price,
        "rsi": state.last_rsi,
        "config": cfg.get().public_dict(),
    }

@app.post("/start", response_model=MessageResponse, tags=["runner"])
async def start_runner():
    await start_worker_if_needed()
    return {"message": "Runner started", "running": True, "config": cfg.get().public_dict()}

@app.post("/stop", response_model=MessageResponse, tags=["runner"])
async def stop_runner():
    await stop_worker()
    return {"message": "Runner stopped", "running": False, "config": cfg.get().public_dict()}

@app.get("/config", response_model=PublicConfig, tags=["config"])
async def get_config():
    return cfg.get().public_dict()

def _patch_and_return(payload: Dict[str, Any]):
    updated = cfg.update(**{k: v for k, v in payload.items() if v is not None})
    return JSONResponse({"message": "Config updated", "config": updated.public_dict()})

@app.patch("/config/basics", response_model=MessageResponse, tags=["config"])
async def patch_basics(patch: BasicsPatch):
    return _patch_and_return(patch.model_dump())

@app.patch("/config/indicators", response_model=MessageResponse, tags=["config"])
async def patch_indicators(patch: IndicatorsPatch):
    return _patch_and_return(patch.model_dump())

@app.patch("/config/sideway", response_model=MessageResponse, tags=["config"])
async def patch_sideway(patch: SidewayPatch):
    return _patch_and_return(patch.model_dump())

@app.patch("/config/strategy", response_model=MessageResponse, tags=["config"])
async def patch_strategy(patch: StrategyPatch):
    return _patch_and_return(patch.model_dump())

@app.patch("/config/telegram", response_model=MessageResponse, tags=["config"])
async def patch_telegram(patch: TelegramPatch):
    if patch.TG_TOKEN is None and patch.TG_CHAT is None:
        raise HTTPException(status_code=400, detail="Provide TG_TOKEN and/or TG_CHAT.")
    return _patch_and_return(patch.model_dump())
