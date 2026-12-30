"""Olay yolu: broker, istemci ve simülatör olaylarını arayüze ve geçmişe dağıtır."""
from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Any

from .protocol.dissect import describe, mask_password
from .protocol.packet import Packet

HISTORY_MAX = 4000
QUEUE_MAX = 5000
HEX_MAX = 3000  # olayda taşınan en çok ham bayt


class EventBus:
    def __init__(self) -> None:
        self.history: deque[dict] = deque(maxlen=HISTORY_MAX)
        self._subs: set[asyncio.Queue] = set()
        self._seq = 0

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAX)
        self._subs.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subs.discard(q)

    def emit(self, kind: str, **data: Any) -> dict:
        self._seq += 1
        ev = {"kind": kind, "id": self._seq, "ts": time.time(), **data}
        if kind in ("frame", "log"):
            self.history.append(ev)
        for q in list(self._subs):
            try:
                q.put_nowait(ev)
            except asyncio.QueueFull:
                pass  # yavaş arayüz: olay atlanır
        return ev

    def clear(self) -> None:
        self.history.clear()

    def frame(self, source: str, direction: str, peer: str, raw: bytes, p: Packet, v: int, fault: str = "", rtt: float | None = None) -> None:
        """Bir MQTT paketi. fault: hata enjeksiyonu bu pakete ne yaptı."""
        info = describe(p, v)
        if fault:
            info["neg"] = True
        shown = mask_password(raw, p)[:HEX_MAX]
        self.emit("frame", source=source, dir=direction, peer=peer, size=len(raw), hex=shown.hex(" ").upper(), cut=len(raw) > HEX_MAX, fault=fault, rtt=rtt, **info)

    def log(self, source: str, msg: str, level: str = "info") -> None:
        self.emit("log", source=source, level=level, msg=msg)
