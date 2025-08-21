\
import threading
from typing import Optional, Any, Dict
from pydantic import BaseModel, Field
import yaml
import os

class Settings(BaseModel):
    SYMBOL: str = "ethusdt"
    INTERVAL: str = "1m"
    LEVEL_UP: float = 4240.0
    LEVEL_DOWN: float = 4180.0
    DEBOUNCE_SEC: int = 30
    TG_TOKEN: str = ""
    TG_CHAT: str = ""
    AUTOSTART: bool = True

    def public_dict(self) -> Dict[str, Any]:
        # do not expose token publicly by default
        d = self.model_dump()
        if d.get("TG_TOKEN"):
            d["TG_TOKEN"] = "****"  # masked
        return d

class ConfigManager:
    def __init__(self, path: str):
        self._path = path
        self._lock = threading.RLock()
        self._settings = Settings()  # defaults
        self.load()  # try to load from file

    @property
    def path(self) -> str:
        return self._path

    def load(self) -> Settings:
        with self._lock:
            if os.path.exists(self._path):
                with open(self._path, "r", encoding="utf-8") as f:
                    data = yaml.safe_load(f) or {}
                self._settings = Settings(**data)
            else:
                # create default file
                self.save()
            return self._settings

    def get(self) -> Settings:
        with self._lock:
            return self._settings

    def save(self) -> None:
        with self._lock:
            with open(self._path, "w", encoding="utf-8") as f:
                yaml.safe_dump(self._settings.model_dump(), f, sort_keys=False, allow_unicode=True)

    def update(self, **kwargs) -> Settings:
        with self._lock:
            updated = self._settings.model_copy(update={k: v for k, v in kwargs.items() if v is not None})
            self._settings = updated
            self.save()
            return self._settings
