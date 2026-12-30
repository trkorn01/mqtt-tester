"""Arayüzün istemcisi: bağlantıyı ayakta tutar, abonelikleri yönetir, gelen konuları ve yayın kaydını tutar."""
from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from dataclasses import asdict, dataclass

from .client import ClientCfg, MqttClient, Refused
from .events import EventBus
from .protocol import packet as K
from .protocol.dissect import props_text, show
from .protocol.packet import Packet, SubOpt
from .protocol.topics import check_filter

MAX_TOPICS = 5000
VALUE_MAX = 20_000


@dataclass
class HealthCfg:
    auto_reconnect: bool = True
    reconnect_interval: float = 5
    reconnect_max: int = 0
    stale_timeout: float = 0
    rtt_warn_ms: float = 500

    def __post_init__(self) -> None:
        if not all(math.isfinite(x) for x in (self.reconnect_interval, self.stale_timeout, self.rtt_warn_ms)) or self.reconnect_interval < 0.05:
            raise ValueError("Sağlık ayarı geçersiz")


class Explorer:
    def __init__(self, bus: EventBus) -> None:
        self.bus = bus
        self.c: MqttClient | None = None
        self.cfg: ClientCfg | None = None
        self.health = HealthCfg()
        self.subs: dict[str, dict] = {}
        self.state, self.reason, self.want = "disconnected", "", False
        self.attempt, self.next_try = 0, 0.0
        self.task: asyncio.Task | None = None
        self.topics: dict[str, dict] = {}
        self.dirty: set[str] = set()
        self._flush: asyncio.TimerHandle | None = None
        self.cmds: deque[dict] = deque(maxlen=1000)
        self._cid = 0
        self.jobs: set[asyncio.Task] = set()
        self.st = {"connects": 0, "disconnects": 0, "reconnects": 0, "messages": 0, "dups": 0, "pub_ok": 0, "pub_fail": 0, "last_data": None, "overflow": 0}
        self.sp: bool | None = None

    def log(self, msg: str, level: str = "info") -> None:
        self.bus.log("client", msg, level)

    def set_state(self, s: str, reason: str = "") -> None:
        self.state, self.reason = s, reason
        self.bus.emit("state")

    # ------------------------------------------------------------ bağlantı
    async def connect(self, cfg: ClientCfg, health: HealthCfg, subs: list[dict]) -> None:
        if self.want or self.state != "disconnected":
            raise RuntimeError("Zaten bağlı ya da bağlanıyor")
        self.cfg, self.health = cfg, health
        self.subs = {}
        for s in subs:
            self._sub_row(s)
        self.c = MqttClient(cfg, self.bus, "client", self._message, self._closed)
        self.want, self.attempt = True, 0
        for k in self.st:
            self.st[k] = None if k == "last_data" else 0
        try:
            await self._open()
        except BaseException as e:
            self.want = False
            self.set_state("disconnected", str(e))
            raise

    async def _open(self) -> None:
        self.set_state("connecting")
        ack = await self.c.connect()
        if not self.want:  # bağlanırken vazgeçildi
            await self.c.disconnect()
            return
        self.sp = ack.sp
        self.st["connects"] += 1
        self.attempt = 0
        if self.c.cid != self.cfg.client_id:
            self.log(f"Broker bize istemci kimliği atadı: {self.c.cid}")
        if ack.sp:
            self.log("Broker eski oturumu hatırladı; bekleyen mesajlar geliyor")
        self.set_state("ready")
        for f in list(self.subs):
            try:
                await self._subscribe(f)
            except (ConnectionError, ValueError) as e:
                self.log(f"{f} aboneliği kurulamadı: {e}", "error")

    def _closed(self, why: str) -> None:
        self.st["disconnects"] += 1
        for s in self.subs.values():
            s["granted"] = None
        self.log(f"Bağlantı kapandı: {why}", "warn" if self.want else "info")
        self.set_state("disconnected", why)
        if self.want and self.health.auto_reconnect:
            if not self.task or self.task.done():
                self.task = asyncio.create_task(self._reconnect())
        else:
            self.want = False
            self.bus.emit("state")

    async def _reconnect(self) -> None:
        while self.want:
            self.next_try = time.monotonic() + self.health.reconnect_interval
            await asyncio.sleep(self.health.reconnect_interval)
            self.attempt += 1
            try:
                await self._open()
                self.st["reconnects"] += 1
                if self.c.connected:
                    return
            except Refused as e:
                self.log(str(e), "error")
                self.set_state("disconnected", str(e))
            except (ConnectionError, OSError, ValueError) as e:
                self.set_state("disconnected", str(e))
                self.log(f"Yeniden bağlanılamadı (#{self.attempt}): {e}", "warn")
            if self.health.reconnect_max and self.attempt >= self.health.reconnect_max:
                self.want = False
                self.set_state("disconnected", f"{self.attempt} denemeden sonra vazgeçildi")

    async def disconnect(self, code: int = 0) -> None:
        self.want = False
        if self.task:
            self.task.cancel()
            self.task = None
        if self.c:
            await self.c.disconnect(code)
        for j in list(self.jobs):
            j.cancel()
        self.set_state("disconnected", "")

    def cut(self) -> None:
        """Kabloyu çek: DISCONNECT yok; açıksa otomatik yeniden bağlanma devreye girer."""
        if not self.c or not self.c.connected:
            raise ConnectionError("Broker'a bağlı değil")
        self.c.abort("Kablo çekildi (DISCONNECT gönderilmedi)")

    def set_options(self, h: HealthCfg) -> None:
        self.health = h

    # ------------------------------------------------------------ abonelik
    def _sub_row(self, d: dict) -> dict:
        f = check_filter(str(d.get("filter", "")).strip())
        qos = int(d.get("qos", 0))
        if qos not in (0, 1, 2) or int(d.get("rh", 0)) not in (0, 1, 2):
            raise ValueError("Abonelik seçenekleri geçersiz")
        if f.startswith("$share/") and d.get("no_local"):
            raise ValueError("Ortak abonelikte \"kendi yayınım gelmesin\" kullanılamaz")
        r = self.subs[f] = {"filter": f, "qos": qos, "no_local": bool(d.get("no_local")), "rap": bool(d.get("rap")), "rh": int(d.get("rh", 0)), "granted": None}
        return r

    async def _subscribe(self, f: str) -> None:
        r = self.subs[f]
        code = (await self.c.subscribe([SubOpt(f, r["qos"], r["no_local"], r["rap"], r["rh"])]))[0]
        r["granted"] = code
        if code >= 0x80:
            self.log(f"{f} aboneliği reddedildi: {K.reason_text(code)}", "error")
        self.bus.emit("state")

    async def subscribe(self, d: dict) -> None:
        r = self._sub_row(d)
        if self.c and self.c.connected:
            await self._subscribe(r["filter"])
            if r["granted"] >= 0x80:
                raise ValueError(f"Broker aboneliği reddetti: {K.reason_text(r['granted'])}")

    async def unsubscribe(self, f: str) -> None:
        if f not in self.subs:
            raise ValueError(f"Abonelik yok: {f}")
        if self.c and self.c.connected:
            await self.c.unsubscribe([f])
        self.subs.pop(f, None)
        self.bus.emit("state")

    # ------------------------------------------------------------ gelen mesajlar
    def _message(self, p: Packet) -> None:
        self.st["messages"] += 1
        self.st["dups"] += p.dup
        self.st["last_data"] = time.monotonic()
        r = self.topics.get(p.topic)
        if r is None:
            if len(self.topics) >= MAX_TOPICS:
                self.st["overflow"] += 1
                return
            r = self.topics[p.topic] = {"topic": p.topic, "n": 0}
        r.update(value=show(p.payload, VALUE_MAX), size=len(p.payload), qos=p.qos, retain=p.retain, dup=p.dup, ts=time.time(), n=r["n"] + 1, props=props_text(p.props))
        self.dirty.add(p.topic)
        if not self._flush:
            self._flush = asyncio.get_running_loop().call_later(0.1, self._flush_now)

    def _flush_now(self) -> None:
        self._flush = None
        rows, self.dirty = [dict(self.topics[t]) for t in self.dirty if t in self.topics], set()
        if rows:
            self.bus.emit("topics", rows=rows)

    def clear_topics(self) -> None:
        self.topics.clear()
        self.dirty.clear()
        self.st["overflow"] = 0
        self.bus.emit("topics_cleared")

    # ------------------------------------------------------------ yayın
    async def publish(self, topic: str, payload: bytes, qos: int, retain: bool, props: dict, label: str = "", wait: float = 1.5) -> dict:
        """Yayınlar ve kaydını tutar. QoS akışı wait saniyede bitmezse arkada izlenmeye devam eder."""
        if not self.c or not self.c.connected:
            raise ConnectionError("Önce bir broker'a bağlanın")
        self._cid += 1
        t0 = time.time()
        rec = {"id": self._cid, "ts": t0, "label": label, "topic": topic, "value": show(payload, 300), "qos": qos, "retain": retain, "status": "sent", "status_text": "Onay bekleniyor", "rtt_ms": None, "done_ts": None, "detail": "", "steps": []}

        def upd() -> None:
            self.bus.emit("command", rec={**rec, "steps": [dict(x) for x in rec["steps"]]})

        def step(text: str) -> None:
            rec["steps"].append({"ms": round((time.time() - t0) * 1000, 1), "text": text})
            upd()

        async def job() -> None:
            try:
                a = await self.c.publish(topic, payload, qos, retain, props, step)
                bad = a is not None and a.code >= 0x80
                rec.update(status="error" if bad else "done", status_text=("Reddedildi" if bad else {0: "Gönderildi", 1: "Onaylandı (PUBACK)", 2: "Tamamlandı (PUBCOMP)"}[qos]),
                           detail=K.reason_text(a.code) if a is not None and a.code else "")
            except (ConnectionError, ValueError) as e:
                rec.update(status="error", status_text="Sonuç bilinmiyor" if rec["steps"] else "Gönderilemedi", detail=str(e))
            except asyncio.CancelledError:
                rec.update(status="error", status_text="Sonuç bilinmiyor", detail="Bağlantı kapatıldı")
            rec["done_ts"] = time.time()
            if qos and rec["status"] == "done":
                rec["rtt_ms"] = round((rec["done_ts"] - t0) * 1000, 1)
            self.st["pub_ok" if rec["status"] == "done" else "pub_fail"] += 1
            upd()

        self.cmds.append(rec)
        t = asyncio.create_task(job())
        self.jobs.add(t)
        t.add_done_callback(self.jobs.discard)
        await asyncio.wait([t], timeout=wait)
        return rec

    # ------------------------------------------------------------ durum
    def info(self) -> dict:
        c, h, now = self.c, self.health, time.monotonic()
        on = bool(c and c.connected)
        issues, lvl = [], "ok" if on else "off"
        age = None if self.st["last_data"] is None else now - self.st["last_data"]
        if on:
            if h.stale_timeout and age is not None and age > h.stale_timeout:
                issues.append(f"{int(age)} s'dir mesaj gelmiyor")
            if h.rtt_warn_ms and c.rtt and c.rtt > h.rtt_warn_ms:
                issues.append(f"PING yanıtı yavaş: {c.rtt:.0f} ms")
            if c.pubs:
                old = max(now - x.t0 for x in c.pubs.values())
                if old > 5:
                    issues.append(f"{len(c.pubs)} yayın onay bekliyor (en eskisi {int(old)} s)")
            bad = [f for f, s in self.subs.items() if s["granted"] is not None and s["granted"] >= 0x80]
            if bad:
                issues.append("Reddedilen abonelik: " + ", ".join(bad))
            if self.st["overflow"]:
                issues.append(f"{MAX_TOPICS} konu sınırı doldu; daha dar bir filtreye abone olun")
            lvl = "warn" if issues else "ok"
        elif self.want:
            lvl = "bad"
            issues.append(self.reason or "Bağlantı koptu")
        cfg = {k: v for k, v in asdict(self.cfg).items() if k not in ("password", "will", "connect_props")} if self.cfg else None
        return {"state": self.state, "reason": self.reason, "want": self.want, "config": cfg, "cid": c.cid if c else "", "session_present": self.sp if on else None,
                "server": props_text(c.server_props) if on else "", "subs": list(self.subs.values()), "topics": len(self.topics),
                "health": {"level": lvl, "issues": issues, "uptime": time.time() - c.since if on else None, "last_rx_age": now - c.last_rx if on else None, "last_data_age": age if on else None,
                           "rtt": c.rtt if c else None, "pending": len(c.pubs) if c else 0, "reconnect_in": max(0, self.next_try - now) if self.want and not on and self.state == "disconnected" else None, "attempt": self.attempt,
                           **{k: v for k, v in self.st.items() if k != "last_data"}, "rx": c.n["rx"] if c else 0, "tx": c.n["tx"] if c else 0}}
