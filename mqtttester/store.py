"""Basit JSON dosya deposu: ayarlar, yayın butonları, dashboard, konu adları, broker, saha cihazları."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

KEYS = ("settings", "buttons", "dashboard", "point_names", "broker", "sim")
PRIVATE = ("broker", "sim")  # arayüzden doğrudan okunup yazılamaz (parola özetleri, cihaz tablosu)
MAX_BYTES = 8_000_000


class Store:
    def __init__(self, directory: Path) -> None:
        self.dir = Path(directory)

    def _path(self, key: str) -> Path:
        if key not in KEYS:
            raise ValueError(f"Bilinmeyen kayıt anahtarı: {key}")
        return self.dir / f"{key}.json"

    def get(self, key: str) -> Any:
        p = self._path(key)
        if not p.exists():
            return None
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def put(self, key: str, value: Any) -> None:
        p = self._path(key)
        data = json.dumps(value, ensure_ascii=False, indent=1)
        if len(data.encode("utf-8")) > MAX_BYTES:
            raise ValueError("Kayıt çok büyük")
        self.dir.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(data, encoding="utf-8")
        os.replace(tmp, p)
