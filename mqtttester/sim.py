"""Saha simülatörü: güneş santrali, batarya, sayaç ve kesici gibi davranan sanal MQTT cihazları.

Her cihaz gerçek bir istemcidir: kendi TCP bağlantısı, istemci kimliği ve son vasiyeti vardır.
"""
from __future__ import annotations

import asyncio
import json
import math
import random
import time
from dataclasses import asdict, dataclass, field

from .client import ClientCfg, MqttClient
from .events import EventBus
from .protocol.packet import Packet, SubOpt, Will
from .protocol.topics import check_topic

KINDS = {
    "inverter": ("Güneş invertörü", "Güç, gerilim, akım, sıcaklık, enerji"),
    "hava": ("Hava istasyonu", "Işınım, panel sıcaklığı, rüzgâr"),
    "bess": ("Batarya (BESS)", "Doluluk, güç, sıcaklık; güç komutu alır"),
    "sayac": ("Şebeke sayacı", "Güç, gerilim, akım, frekans, alınan ve verilen enerji"),
    "kesici": ("Ana kesici", "Konum bilgisi saklanır; AC ve KAPAT komutu alır"),
    "ozel": ("Özel cihaz", "Alanlarını siz belirlersiniz"),
}
MODES = ("sinus", "rastgele", "sabit")
CUSTOM = [{"name": "sicaklik", "lo": 18, "hi": 32, "mode": "sinus"}, {"name": "nem", "lo": 40, "hi": 60, "mode": "rastgele"}]


@dataclass
class DevCfg:
    id: str
    kind: str
    topic: str
    name: str = ""
    period: float = 2
    qos: int = 1
    retain: bool = False
    v: int = 5
    keepalive: int = 10
    will_delay: int = 0
    persistent: bool = False
    fields: list = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError("Bilinmeyen cihaz türü")
        self.id, self.topic = self.id.strip(), self.topic.strip().strip("/")
        if not self.id or len(self.id) > 60:
            raise ValueError("Cihaz kimliği 1–60 karakter olmalı")
        check_topic(self.topic)
        if self.topic.startswith("$"):
            raise ValueError("Cihaz konusu $ ile başlayamaz")
        if not (math.isfinite(self.period) and 0.1 <= self.period <= 86400):
            raise ValueError("Gönderim aralığı 0,1 ile 86400 s arasında olmalı")
        if self.qos not in (0, 1, 2) or self.v not in (4, 5) or not 0 <= self.keepalive <= 65535 or not 0 <= self.will_delay <= 86400:
            raise ValueError("Cihaz ayarı geçersiz")
        if self.kind == "ozel":
            self.fields = [parse_field(f) for f in (self.fields or CUSTOM)]
            if len(self.fields) > 50:
                raise ValueError("En çok 50 alan")


def parse_field(f: dict) -> dict:
    r = {"name": str(f.get("name", "")).strip(), "lo": float(f.get("lo", 0)), "hi": float(f.get("hi", 100)), "mode": f.get("mode", "sinus")}
    if not r["name"] or r["mode"] not in MODES or not math.isfinite(r["lo"] + r["hi"]):
        raise ValueError("Alan: ad, en düşük, en yüksek ve biçim (sinus, rastgele, sabit) gerekir")
    return r


class Plant:
    """Cihazların paylaştığı küçük santral modeli. Bir gün day saniyede geçer."""

    def __init__(self) -> None:
        self.day = 300.0
        self.t0 = self.last = time.monotonic() - self.day * 0.35  # sabahın ilerisinden başla
        self.closed = True
        self.soc, self.batt_set = 55.0, None  # None = otomatik
        self.e_in = self.e_out = 0.0
        self.e_inv: dict[str, float] = {}
        self.ninv = 1
        self.cloud = 1.0
        self.p_inv = self.p_batt = self.p_load = self.p_grid = self.irr = 0.0

    def hour(self) -> float:
        return ((time.monotonic() - self.t0) / self.day * 24) % 24

    def step(self) -> None:
        now = time.monotonic()
        dt = min(now - self.last, 10)
        if dt < 0.05:
            return
        self.last = now
        h, hours = self.hour(), dt / self.day * 24
        self.cloud = min(1, max(0.35, self.cloud + random.uniform(-0.08, 0.085)))
        self.irr = max(0.0, math.sin((h - 6) / 12 * math.pi)) * 980 * self.cloud if 6 < h < 18 else 0.0
        self.p_inv = 500 * self.irr / 1000 if self.closed else 0.0  # bir invertör, kW
        self.p_load = 260 + 90 * math.sin((h - 9) / 24 * 2 * math.pi) + random.uniform(-8, 8) if self.closed else 0.0
        pv = self.p_inv * self.ninv
        want = self.batt_set if self.batt_set is not None else max(-250, min(250, self.p_load - pv))
        if (want > 0 and self.soc <= 5) or (want < 0 and self.soc >= 98) or not self.closed:
            want = 0.0
        self.p_batt = want  # + deşarj, - şarj
        self.soc = min(100, max(0, self.soc - self.p_batt * hours / 3000 * 100))
        self.p_grid = self.p_load - pv - self.p_batt if self.closed else 0.0  # + alış, - satış
        self.e_in += max(0, self.p_grid) * hours
        self.e_out += max(0, -self.p_grid) * hours


class Device:
    def __init__(self, sim: "Sim", cfg: DevCfg) -> None:
        self.sim, self.cfg = sim, cfg
        self.c: MqttClient | None = None
        self.task: asyncio.Task | None = None
        self.state, self.why = "off", ""  # off | connecting | on | frozen | lost
        self.last: dict = {}
        self.sent = 0
        self.energy = 0.0
        self.jobs: set[asyncio.Task] = set()

    # ---- ömür
    def start(self) -> None:
        if self.task and not self.task.done():
            raise RuntimeError(f"{self.cfg.id} zaten çalışıyor")
        self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        d, s = self.cfg, self.sim
        while True:
            self.state = "connecting"
            s.changed()
            self.c = c = MqttClient(ClientCfg(s.target["host"], s.target["port"], d.id, d.v, clean=not d.persistent, session_expiry=3600 if d.persistent and d.v == 5 else 0, keepalive=d.keepalive, user=s.target.get("user", ""), password=s.target.get("password", ""),
                                              will=Will(d.topic + "/durum", b"offline", 1, True, {"will_delay": d.will_delay} if d.v == 5 and d.will_delay else {})), None if s.quiet() else s.bus, d.id, self._message)
            try:
                await c.connect()
                self.state, self.why = "on", ""
                s.changed()
                if d.kind in ("bess", "kesici"):
                    await c.subscribe([SubOpt(d.topic + "/komut", 1)])
                await self._pub("durum", b"online", 1, True)
                if d.kind == "kesici":
                    await self._pub("konum", self._pos(), 1, True)
                while c.connected:
                    if not c.frozen:
                        await self._telemetry()
                    await asyncio.sleep(d.period)
            except (ConnectionError, OSError, ValueError, TimeoutError) as e:
                self.why = c.why or str(e)
            self.why = c.why or self.why
            c.abort()
            self.state = "lost"
            s.changed()
            await asyncio.sleep(3)

    async def stop(self) -> None:
        """Düzgün kapanış: önce kendisi "offline" yazar, sonra DISCONNECT. Vasiyet yayınlanmaz."""
        self._cancel()
        c = self.c
        if c and c.connected:
            try:
                c.frozen = False
                await c.publish(self.cfg.topic + "/durum", b"offline", 1, True, timeout=1)
            except (ConnectionError, TimeoutError):
                pass
            await c.disconnect()
        self.state, self.why = "off", "Düzgün kapatıldı: vasiyet yayınlanmaz"
        self.sim.changed()

    def cut(self) -> None:
        """Kablo koptu: DISCONNECT yok, broker vasiyeti yayınlar."""
        self._cancel()
        if self.c:
            self.c.abort()
        self.state, self.why = "off", "Bağlantı aniden kesildi: broker vasiyeti yayınlar"
        self.sim.changed()

    def freeze(self) -> None:
        """Cihaz kilitlendi: TCP açık ama ses yok. Broker bunu ancak canlı tutma süresiyle anlar."""
        if self.state != "on":
            raise ValueError(f"{self.cfg.id} bağlı değil")
        self._cancel()
        self.c.frozen = True
        self.state, self.why = "frozen", f"Kilitlendi: broker en geç {self.cfg.keepalive * 1.5:g} s sonra fark eder" if self.cfg.keepalive else "Kilitlendi: canlı tutma 0 olduğu için broker hiç fark etmez"
        self.sim.changed()

    def _cancel(self) -> None:
        if self.task:
            self.task.cancel()
            self.task = None
        for j in list(self.jobs):
            j.cancel()

    # ---- veri
    async def _pub(self, sub: str, data: bytes, qos: int, retain: bool, props: dict | None = None) -> None:
        self.sent += 1
        await self.c.publish(f"{self.cfg.topic}/{sub}", data, qos, retain, props, timeout=10)

    def _pos(self) -> bytes:
        return b"KAPALI" if self.sim.plant.closed else "ACIK".encode()

    async def _telemetry(self) -> None:
        v = self.values()
        if not v:
            return
        self.last = v
        data = json.dumps(v, ensure_ascii=False).encode()
        try:
            await self._pub("olcum", data, self.cfg.qos, self.cfg.retain, {"payload_format": 1, "content_type": "application/json"} if self.cfg.v == 5 else None)
        except TimeoutError:
            self.sim.bus.log(self.cfg.id, "Yayının onayı 10 s içinde gelmedi", "warn")

    def values(self) -> dict:
        p, k, r = self.sim.plant, self.cfg.kind, random.uniform
        p.ninv = max(1, sum(1 for d in self.sim.devs.values() if d.cfg.kind == "inverter" and d.state == "on"))
        p.step()
        if k == "inverter":
            kw = max(0, p.p_inv * r(0.985, 1.0))
            self.energy += kw * self.cfg.period / p.day * 24
            volt = 800 + r(-6, 6)
            return {"guc_kw": round(kw, 1), "gerilim_v": round(volt, 1), "akim_a": round(kw * 1000 / volt / 1.732, 1), "sicaklik_c": round(28 + kw / 14 + r(-0.4, 0.4), 1), "enerji_kwh": round(self.energy, 1), "durum": "URETIM" if kw > 1 else "BEKLEME"}
        if k == "hava":
            return {"isinim_wm2": round(p.irr, 0), "panel_sicakligi_c": round(18 + p.irr / 30 + r(-0.3, 0.3), 1), "ruzgar_ms": round(4 + 2 * math.sin(p.hour()) + r(-0.5, 0.5), 1)}
        if k == "bess":
            return {"soc_yuzde": round(p.soc, 1), "guc_kw": round(p.p_batt, 1), "gerilim_v": round(1180 + p.soc * 2 + r(-2, 2), 1), "sicaklik_c": round(24 + abs(p.p_batt) / 40 + r(-0.2, 0.2), 1),
                    "mod": "DESARJ" if p.p_batt > 1 else "SARJ" if p.p_batt < -1 else "BEKLEME", "kumanda": "OTOMATIK" if p.batt_set is None else "KOMUT"}
        if k == "sayac":
            kv = 34.5 + r(-0.15, 0.15) if p.closed else 0.0
            return {"guc_kw": round(p.p_grid, 1), "gerilim_kv": round(kv, 2), "akim_a": round(abs(p.p_grid) / kv / 1.732, 2) if kv else 0, "frekans_hz": round(50 + r(-0.02, 0.02), 3) if kv else 0, "alinan_kwh": round(p.e_in, 1), "verilen_kwh": round(p.e_out, 1)}
        if k == "ozel":
            t = time.monotonic()
            return {f["name"]: round({"sinus": lambda f, i: (f["lo"] + f["hi"]) / 2 + (f["hi"] - f["lo"]) / 2 * math.sin(t / 20 + i), "rastgele": lambda f, i: r(f["lo"], f["hi"]), "sabit": lambda f, i: f["lo"]}[f["mode"]](f, i), 3) for i, f in enumerate(self.cfg.fields)}
        return {}

    # ---- komut
    def _message(self, m: Packet) -> None:
        if m.topic != self.cfg.topic + "/komut" or m.retain:
            if m.retain:
                self.sim.bus.log(self.cfg.id, "Saklanan eski komut yok sayıldı (komutlar saklanarak yayınlanmamalı)", "warn")
            return
        text = m.payload.decode("utf-8", "replace").strip()
        ok, msg = self.command(text)
        self.sim.bus.log(self.cfg.id, f"Komut \"{text[:80]}\": {msg}", "info" if ok else "warn")
        t = asyncio.create_task(self._after(m, ok, msg))
        self.jobs.add(t)
        t.add_done_callback(self.jobs.discard)

    async def _after(self, m: Packet, ok: bool, msg: str) -> None:
        try:
            if ok and self.cfg.kind == "kesici":
                await self._pub("konum", self._pos(), 1, True)
            elif ok:
                await self._telemetry()
            if "response_topic" in m.props:  # MQTT 5 istek/yanıt
                pr = {"correlation_data": m.props["correlation_data"]} if "correlation_data" in m.props else {}
                await self.c.publish(m.props["response_topic"], json.dumps({"tamam": ok, "mesaj": msg}, ensure_ascii=False).encode(), 1, False, pr, timeout=5)
        except (ConnectionError, TimeoutError, ValueError) as e:
            self.sim.bus.log(self.cfg.id, f"Komut yanıtı gönderilemedi: {e}", "warn")

    def command(self, text: str) -> tuple[bool, str]:
        p = self.sim.plant
        if self.cfg.kind == "kesici":
            t = text.upper().replace("Ç", "C").strip('" ')
            if t not in ("AC", "KAPAT"):
                return False, "Bilinmeyen komut; AC ya da KAPAT gönderin"
            p.closed = t == "KAPAT"
            return True, "Kesici kapandı" if p.closed else "Kesici açıldı"
        if self.cfg.kind == "bess":
            try:
                j = json.loads(text)
            except ValueError:
                return False, 'JSON bekleniyor, ör. {"guc_kw": -100}'
            if isinstance(j, dict) and j.get("mod") == "OTOMATIK":
                p.batt_set = None
                return True, "Otomatik moda geçildi"
            kw = j.get("guc_kw") if isinstance(j, dict) else None
            if not isinstance(kw, (int, float)) or isinstance(kw, bool) or not math.isfinite(kw) or abs(kw) > 500:
                return False, "guc_kw -500 ile 500 arasında bir sayı olmalı (+ deşarj, - şarj)"
            p.batt_set = float(kw)
            return True, f"Güç ayarı {kw:g} kW"
        return False, "Bu cihaz komut almaz"

    def row(self) -> dict:
        return {**asdict(self.cfg), "state": self.state, "why": self.why, "sent": self.sent, "last": self.last}


def demo() -> list[DevCfg]:
    return [DevCfg("ges-inv1", "inverter", "tesis/ges/inv1", "İnvertör 1"), DevCfg("ges-inv2", "inverter", "tesis/ges/inv2", "İnvertör 2"), DevCfg("ges-hava", "hava", "tesis/ges/hava", "Hava istasyonu", 5, 0),
            DevCfg("bess-1", "bess", "tesis/bess", "Batarya", 2), DevCfg("sayac-1", "sayac", "tesis/sebeke/sayac", "Şebeke sayacı", 2), DevCfg("kesici-1", "kesici", "tesis/sebeke/kesici", "Ana kesici", 5)]


class Sim:
    def __init__(self, bus: EventBus, own_ports=lambda: ()) -> None:
        """own_ports: kendi broker'ımızın portu; oraya bağlanan cihazların paketleri zaten broker kaydında görünür."""
        self.bus, self.own_ports = bus, own_ports
        self.plant = Plant()
        self.target = {"host": "127.0.0.1", "port": 1883, "user": "", "password": ""}
        self.devs: dict[str, Device] = {d.id: Device(self, d) for d in demo()}

    def quiet(self) -> bool:
        return self.target["host"] in ("127.0.0.1", "localhost") and self.target["port"] in self.own_ports()

    def changed(self) -> None:
        self.bus.emit("state")

    def dev(self, i: str) -> Device:
        if i not in self.devs:
            raise ValueError(f"Cihaz yok: {i}")
        return self.devs[i]

    def set_target(self, d: dict) -> None:
        if self.active():
            raise RuntimeError("Önce cihazları durdurun")
        self.target = {"host": d["host"], "port": int(d["port"]), "user": d.get("user", ""), "password": d.get("password", "")}

    def active(self) -> bool:
        return any(d.state != "off" for d in self.devs.values())

    async def action(self, i: str, act: str) -> None:
        if act not in ("start", "stop", "cut", "freeze"):
            raise ValueError("Bilinmeyen işlem")
        if i == "*":
            if act == "start":
                ds = [d for d in self.devs.values() if d.state == "off"]
            else:
                ds = [d for d in self.devs.values() if d.state != "off"]
        else:
            ds = [self.dev(i)]
        if act == "stop":
            await asyncio.gather(*(d.stop() for d in ds))
            return
        for d in ds:
            if act == "start" and d.state == "frozen":
                d.cut()
            getattr(d, act)()

    async def save(self, d: dict, old: str = "") -> None:
        cfg = DevCfg(**d)
        if cfg.id != old and cfg.id in self.devs:
            raise ValueError(f"{cfg.id} kimliği zaten var; MQTT'de her istemcinin kimliği tek olmalı")
        run = False
        if old:
            run = self.dev(old).state != "off"
            await self.dev(old).stop()
            self.devs = {(cfg.id if k == old else k): (Device(self, cfg) if k == old else v) for k, v in self.devs.items()}
        else:
            if len(self.devs) >= 100:
                raise ValueError("En çok 100 cihaz")
            self.devs[cfg.id] = Device(self, cfg)
        if run:
            self.devs[cfg.id].start()
        self.changed()

    async def delete(self, i: str) -> None:
        await self.dev(i).stop()
        del self.devs[i]
        self.changed()

    async def reset(self) -> None:
        await self.action("*", "stop")
        self.plant = Plant()
        self.devs = {d.id: Device(self, d) for d in demo()}
        self.changed()

    def dump(self) -> dict:
        return {"devices": [asdict(d.cfg) for d in self.devs.values()], "target": {k: v for k, v in self.target.items() if k != "password"}, "day": self.plant.day}

    def load(self, d: dict) -> None:
        if self.active():
            raise RuntimeError("Önce cihazları durdurun")
        if not isinstance(d, dict) or not isinstance(d.get("devices"), list) or len(d["devices"]) > 100:
            raise ValueError("Cihaz listesi bulunamadı")
        cfgs = [DevCfg(**x) for x in d["devices"]]
        if len({c.id for c in cfgs}) != len(cfgs):
            raise ValueError("Aynı kimlik iki kez kullanılmış")
        self.set_day(float(d.get("day", 300)))
        self.devs = {c.id: Device(self, c) for c in cfgs}
        t = d.get("target")
        if isinstance(t, dict) and t.get("host"):
            self.set_target({**t, "port": t.get("port", 1883)})
        self.changed()

    def set_day(self, s: float) -> None:
        if not (math.isfinite(s) and 30 <= s <= 86400):
            raise ValueError("Bir günün süresi 30–86400 s olmalı")
        h, p = self.plant.hour(), self.plant
        p.day, p.t0 = s, time.monotonic() - h / 24 * s

    async def close(self) -> None:
        for d in self.devs.values():
            await d.stop()

    def info(self) -> dict:
        p = self.plant
        return {"target": {k: v for k, v in self.target.items() if k != "password"}, "day": p.day, "hour": round(p.hour(), 2), "active": self.active(), "devices": [d.row() for d in self.devs.values()],
                "plant": {"pv": round(p.p_inv * sum(1 for d in self.devs.values() if d.cfg.kind == "inverter" and d.state == "on"), 1), "load": round(p.p_load, 1), "batt": round(p.p_batt, 1), "grid": round(p.p_grid, 1), "soc": round(p.soc, 1), "closed": p.closed}}
