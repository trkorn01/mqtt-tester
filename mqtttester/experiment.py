"""QoS deneyi: aynı bozuk hattan QoS 0, 1 ve 2 ile mesaj gönderip sonuçları karşılaştırır.

Kendi geçici broker'ını rastgele bir yerel portta açar; ana broker'a ve ayarlarına dokunmaz.
"""
from __future__ import annotations

import asyncio
import random
from collections import Counter

from .broker import Broker, BrokerCfg
from .client import ClientCfg, MqttClient
from .protocol.packet import SubOpt


async def qos_experiment(count: int = 10, loss: int = 30, seed: int | None = None) -> dict:
    """loss: her mesajda hattın kopma olasılığı (%). Kopmaların yarısı mesaj varmadan, yarısı onay dönmeden olur."""
    if not 1 <= count <= 50 or not 0 <= loss <= 100:
        raise ValueError("Mesaj sayısı 1–50, kopma olasılığı 0–100 olmalı")
    rnd = random.Random(seed)
    # üç düzey de aynı kopmaları yaşasın ki karşılaştırma adil olsun
    plan = [rnd.choice(("before", "after")) if rnd.random() * 100 < loss else "ok" for _ in range(count)]
    b = Broker()
    await b.start(BrokerCfg(port=0, sys_interval=0))
    out = []
    try:
        for qos in (0, 1, 2):
            got: list[int] = []
            s = MqttClient(ClientCfg(port=b.port, client_id="abone"), on_message=lambda m, g=got: g.append(int(m.payload)))
            await s.connect()
            await s.subscribe([SubOpt("deney", 2)])
            p = MqttClient(ClientCfg(port=b.port, client_id="yayinci", clean=False, session_expiry=60))
            await p.connect()
            sends = 0
            for i, what in enumerate(plan):
                b.faults.clear()
                if what != "ok":
                    b.set_fault({"kind": "cut_on_publish" if what == "before" else "cut_before_ack", "client": "yayinci", "count": 1})
                sends += 1
                t = asyncio.create_task(p.publish("deney", b"%d" % (i + 1), qos))
                if what != "ok":
                    async with asyncio.timeout(3):
                        while p.connected:
                            await asyncio.sleep(0.002)
                    sends += qos > 0
                    await p.connect()
                await asyncio.wait_for(t, 3)
                await p.ping_wait()  # QoS 0 onaysızdır: sonraki kopma bu mesaja denk gelmesin
            await s.ping_wait()
            n = Counter(got)
            out.append({"qos": qos, "sent": count, "sends": sends, "received": len(got), "unique": len(n), "missing": count - len(n), "dups": len(got) - len(n),
                        "rows": [{"i": i + 1, "line": plan[i], "got": n.get(i + 1, 0)} for i in range(count)]})
            await p.disconnect()
            await s.disconnect()
    finally:
        await b.stop()
    return {"count": count, "loss": loss, "cuts": sum(1 for x in plan if x != "ok"), "results": out}
