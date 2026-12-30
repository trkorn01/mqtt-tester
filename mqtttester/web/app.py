"""Web arayüzü sunucusu: REST + WebSocket."""
from __future__ import annotations

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .. import __version__, net
from ..broker import FAULTS, Broker, BrokerCfg
from ..client import ClientCfg
from ..events import EventBus
from ..experiment import qos_experiment
from ..explorer import Explorer, HealthCfg
from ..protocol import packet as K
from ..protocol.dissect import dissect
from ..protocol.topics import check_topic
from ..sim import KINDS, MODES, Sim
from ..store import KEYS as STORE_KEYS
from ..store import PRIVATE, Store

STATIC = Path(__file__).parent / "static"


def default_data_dir() -> Path:
    """Ayarların saklandığı klasör: ortam değişkeni, kurulu sürümde %APPDATA%, kaynakta proje/data."""
    env = os.environ.get("MQTTTESTER_DATA")
    if env:
        return Path(env)
    if getattr(sys, "frozen", False):
        return Path(os.environ.get("APPDATA") or str(Path.home())) / "MQTT Tester" / "data"
    return Path(__file__).resolve().parents[2] / "data"


DATA_DIR = default_data_dir()


class HealthM(BaseModel):
    auto_reconnect: bool = True
    reconnect_interval: float = Field(5, ge=1, le=3600)
    reconnect_max: int = Field(0, ge=0, le=100000)
    stale_timeout: float = Field(0, ge=0, le=86400)
    rtt_warn_ms: float = Field(500, ge=0, le=600000)


class WillM(BaseModel):
    topic: str = Field(max_length=2000)
    payload: str = Field("", max_length=100_000)
    qos: int = Field(1, ge=0, le=2)
    retain: bool = True
    delay: int = Field(0, ge=0, le=86400 * 365)


class SubM(BaseModel):
    filter: str = Field(max_length=2000)
    qos: int = Field(1, ge=0, le=2)
    no_local: bool = False
    rap: bool = False
    rh: int = Field(0, ge=0, le=2)


class ConnReq(BaseModel):
    host: str
    port: int = Field(1883, ge=1, le=65535)
    client_id: str = Field("", max_length=2000)
    v: int = 5
    clean: bool = True
    session_expiry: int = Field(0, ge=0, le=0xFFFFFFFF)
    keepalive: int = Field(30, ge=0, le=65535)
    user: str = Field("", max_length=2000)
    password: str = Field("", max_length=20000)
    connect_timeout: float = Field(5, gt=0, le=120)
    receive_maximum: int = Field(0, ge=0, le=65535)
    will: WillM | None = None
    health: HealthM = HealthM()
    subs: list[SubM] = Field([], max_length=200)


class PubReq(BaseModel):
    topic: str = Field(max_length=2000)
    payload: str = Field("", max_length=4_000_000)
    format: str = "text"
    qos: int = Field(0, ge=0, le=2)
    retain: bool = False
    label: str = Field("", max_length=120)
    content_type: str = Field("", max_length=200)
    message_expiry: int | None = Field(None, ge=0, le=0xFFFFFFFF)
    response_topic: str = Field("", max_length=2000)
    correlation: str = Field("", max_length=2000)
    user_props: list[tuple[str, str]] = Field([], max_length=50)


class HexReq(BaseModel):
    hex: str = Field(max_length=200_000)
    v: int = 5


class NetReq(BaseModel):
    host: str
    port: int | None = Field(None, ge=1, le=65535)
    count: int = Field(4, ge=1, le=20)
    timeout: float = Field(3, gt=0, le=30)


class BrokerReq(BaseModel):
    host: str = "127.0.0.1"
    port: int = Field(1883, ge=0, le=65535)
    allow_anonymous: bool = True
    max_packet: int = 1_048_576
    max_inflight: int = 20
    max_queue: int = 1000
    queue_qos0: bool = False
    sys_interval: float = 10


class UserReq(BaseModel):
    name: str
    password: str = Field("", max_length=1000)


class KickReq(BaseModel):
    cid: str
    mode: str


class FaultReq(BaseModel):
    id: str = ""
    kind: str = ""
    client: str = Field("*", max_length=300)
    count: int = 0
    delay: float = 2
    on: bool = True


class TopicReq(BaseModel):
    topic: str | None = None


class ActReq(BaseModel):
    id: str
    act: str


class DevReq(BaseModel):
    old: str = ""
    cfg: dict[str, Any]


class TargetReq(BaseModel):
    host: str = "127.0.0.1"
    port: int = Field(1883, ge=1, le=65535)
    user: str = Field("", max_length=1000)
    password: str = Field("", max_length=1000)
    day: float = 300


class ExpReq(BaseModel):
    count: int = Field(12, ge=1, le=50)
    loss: int = Field(40, ge=0, le=100)


def build_payload(r: PubReq) -> bytes:
    if r.format == "hex":
        try:
            return bytes.fromhex("".join(c for c in r.payload if c not in " \t\r\n:-,"))
        except ValueError:
            raise ValueError("Geçersiz onaltılık metin") from None
    if r.format == "json":
        try:
            json.loads(r.payload)
        except ValueError as e:
            raise ValueError(f"JSON hatalı: {e}") from None
    elif r.format != "text":
        raise ValueError("Bilinmeyen yük biçimi")
    return r.payload.encode("utf-8")


def build_props(r: PubReq) -> dict:
    p: dict = {}
    if r.format != "hex" and (r.content_type or r.response_topic or r.format == "json"):
        p["payload_format"] = 1
    if r.content_type or r.format == "json":
        p["content_type"] = r.content_type or "application/json"
    if r.message_expiry is not None:
        p["message_expiry"] = r.message_expiry
    if r.response_topic:
        p["response_topic"] = check_topic(r.response_topic)
    if r.correlation:
        p["correlation_data"] = r.correlation.encode()
    if r.user_props:
        p["user_property"] = [tuple(x) for x in r.user_props]
    return p


def create_app(data_dir: Path | None = None) -> FastAPI:
    bus, store = EventBus(), Store(Path(data_dir or DATA_DIR))
    broker, client = Broker(bus), Explorer(bus)
    sim = Sim(bus, lambda: (broker.port,) if broker.server else ())
    saved = store.get("broker") or {}
    try:
        broker.cfg = BrokerCfg(**saved.get("config", {}))
        broker.users = {str(k): str(v) for k, v in saved.get("users", {}).items()}
    except (ValueError, TypeError, AttributeError) as e:
        bus.log("broker", f"Kayıtlı broker ayarı okunamadı, varsayılan kullanılıyor: {e}", "error")
    if store.get("sim"):
        try:
            sim.load(store.get("sim"))
        except (ValueError, TypeError, KeyError) as e:
            bus.log("sim", f"Kayıtlı cihazlar yüklenemedi, demo açıldı: {e}", "error")

    def save_broker() -> None:
        store.put("broker", {"config": vars(broker.cfg), "users": broker.users})

    def save_sim() -> None:
        store.put("sim", sim.dump())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield
        await sim.close()
        await client.disconnect()
        await broker.stop()

    app = FastAPI(title="MQTT Tester", lifespan=lifespan)
    app.state.bus, app.state.broker, app.state.client, app.state.sim = bus, broker, client, sim
    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    @app.middleware("http")
    async def same_origin(req: Request, call_next):
        """Başka bir web sitesinin yerel API'ye komut göndermesini engeller."""
        o = req.headers.get("origin")
        if req.method not in ("GET", "HEAD") and o and urlsplit(o).netloc != req.headers.get("host"):
            return JSONResponse({"detail": "Farklı kaynaktan istek reddedildi"}, 403)
        return await call_next(req)

    async def run(fn, *a, **kw):
        try:
            r = fn(*a, **kw)
            return await r if asyncio.iscoroutine(r) else r
        except (ValueError, TypeError, KeyError, RuntimeError, ConnectionError, TimeoutError, OSError) as e:
            raise HTTPException(400, f"Eksik alan: {e}" if isinstance(e, KeyError) else str(e) or type(e).__name__) from e

    OK = {"ok": True}

    @app.get("/")
    async def index():
        return FileResponse(STATIC / "index.html")

    # --------------------------------------------------------------------- genel
    @app.get("/api/meta")
    async def meta():
        return {"version": __version__, "mqtt": True, "types": {K.NAMES[t]: [t, K.TR[t]] for t in K.NAMES}, "reasons": {k: list(v) for k, v in K.REASONS.items()}, "v4_codes": K.V4_CODES,
                "props": [[i, d[0], d[1], d[2], [K.NAMES.get(x, "vasiyet") for x in d[3]]] for i, d in K.PROPS.items()], "faults": {k: list(v) for k, v in FAULTS.items()}, "kinds": {k: list(v) for k, v in KINDS.items()}, "modes": MODES}

    @app.get("/api/state")
    async def state():
        return {"client": client.info(), "broker": broker.info(), "sim": sim.info()}

    @app.get("/api/store/{key}")
    async def store_get(key: str):
        if key not in STORE_KEYS or key in PRIVATE:
            raise HTTPException(404, "Bilinmeyen anahtar")
        return {"key": key, "value": store.get(key)}

    @app.put("/api/store/{key}")
    async def store_put(key: str, b: dict):
        if key not in STORE_KEYS or key in PRIVATE:
            raise HTTPException(404, "Bilinmeyen anahtar")
        await run(store.put, key, b.get("value"))
        return OK

    def unhex(s: str) -> bytes:
        try:
            return bytes.fromhex("".join(c for c in s if c not in " \t\r\n:-,"))
        except ValueError:
            raise HTTPException(400, "Geçersiz onaltılık metin") from None

    @app.post("/api/decode")
    async def decode(r: HexReq):
        return dissect(unhex(r.hex), r.v)

    @app.post("/api/net/ping")
    async def net_ping(r: NetReq):
        return await run(net.ping, r.host, r.count)

    @app.post("/api/net/port")
    async def net_port(r: NetReq):
        if r.port is None:
            raise HTTPException(400, "Port gerekli")
        return await run(net.port_check, r.host, r.port, r.timeout)

    @app.post("/api/log/clear")
    async def clear_log():
        bus.clear()
        bus.emit("log_cleared", source="ui")
        return OK

    # --------------------------------------------------------------------- istemci
    @app.post("/api/client/connect")
    async def c_connect(r: ConnReq):
        await run(net.check_host, r.host)

        def cfg() -> ClientCfg:
            d = r.model_dump(exclude={"will", "health", "subs"})
            w = r.will and K.Will(r.will.topic, r.will.payload.encode(), r.will.qos, r.will.retain, {"will_delay": r.will.delay} if r.will.delay and r.v == 5 else {})
            return ClientCfg(**{**d, "will": w or None})
        await run(client.connect, await run(cfg), await run(lambda: HealthCfg(**r.health.model_dump())), [s.model_dump() for s in r.subs])
        return OK

    @app.post("/api/client/disconnect")
    async def c_disconnect():
        await run(client.disconnect)
        return OK

    @app.post("/api/client/cut")
    async def c_cut():
        await run(client.cut)
        return OK

    @app.post("/api/client/ping")
    async def c_ping():
        await run(lambda: client.c.ping() if client.c else (_ for _ in ()).throw(ConnectionError("Broker'a bağlı değil")))
        return OK

    @app.post("/api/client/options")
    async def c_options(r: HealthM):
        await run(lambda: client.set_options(HealthCfg(**r.model_dump())))
        return OK

    @app.post("/api/client/subscribe")
    async def c_sub(r: SubM):
        await run(client.subscribe, r.model_dump())
        return OK

    @app.post("/api/client/unsubscribe")
    async def c_unsub(r: TopicReq):
        await run(client.unsubscribe, r.topic or "")
        return OK

    @app.get("/api/client/topics")
    async def c_topics():
        return list(client.topics.values())

    @app.post("/api/client/topics/clear")
    async def c_topics_clear():
        client.clear_topics()
        return OK

    @app.post("/api/client/publish")
    async def c_publish(r: PubReq):
        props = await run(build_props, r)
        await run(check_topic, r.topic)
        return await run(client.publish, r.topic, await run(build_payload, r), r.qos, r.retain, props if client.cfg and client.cfg.v == 5 else {}, r.label)

    @app.get("/api/client/commands")
    async def c_commands():
        return list(client.cmds)

    @app.post("/api/client/commands/clear")
    async def c_commands_clear():
        client.cmds.clear()
        bus.emit("commands_cleared")
        return OK

    @app.post("/api/client/raw")
    async def c_raw(r: HexReq):
        raw = unhex(r.hex)
        await run(lambda: client.c.raw(raw) if client.c else (_ for _ in ()).throw(ConnectionError("Broker'a bağlı değil")))
        return {"bytes": len(raw)}

    # --------------------------------------------------------------------- broker
    @app.post("/api/broker/start")
    async def b_start(r: BrokerReq):
        await run(net.check_host, r.host)
        cfg = await run(lambda: BrokerCfg(**r.model_dump()))
        await run(broker.start, cfg)
        await run(save_broker)
        return {"port": broker.port}

    @app.post("/api/broker/stop")
    async def b_stop():
        await run(broker.stop)
        return OK

    @app.post("/api/broker/kick")
    async def b_kick(r: KickReq):
        await run(broker.kick, r.cid, r.mode)
        return OK

    @app.post("/api/broker/user")
    async def b_user(r: UserReq):
        await run(broker.set_user, r.name, r.password)
        await run(save_broker)
        return OK

    @app.post("/api/broker/user/delete")
    async def b_user_del(r: UserReq):
        broker.users.pop(r.name, None)
        await run(save_broker)
        broker.changed()
        return OK

    @app.get("/api/broker/retained")
    async def b_ret():
        return broker.retained_rows()

    @app.post("/api/broker/retained/clear")
    async def b_ret_clear(r: TopicReq):
        return {"n": broker.clear_retained(r.topic)}

    @app.get("/api/broker/deliveries")
    async def b_del():
        return list(broker.traces)

    @app.post("/api/broker/deliveries/clear")
    async def b_del_clear():
        broker.traces.clear()
        bus.emit("deliveries_cleared")
        return OK

    @app.post("/api/broker/fault")
    async def b_fault(r: FaultReq):
        return vars(await run(broker.set_fault, r.model_dump()))

    @app.post("/api/broker/fault/delete")
    async def b_fault_del(r: FaultReq):
        broker.faults.pop(r.id, None)
        broker.changed()
        return OK

    @app.post("/api/experiment")
    async def experiment(r: ExpReq):
        return await run(qos_experiment, r.count, r.loss)

    # --------------------------------------------------------------------- saha simülatörü
    @app.post("/api/sim/action")
    async def s_action(r: ActReq):
        await run(sim.action, r.id, r.act)
        return OK

    @app.post("/api/sim/target")
    async def s_target(r: TargetReq):
        await run(net.check_host, r.host)
        await run(sim.set_day, r.day)
        t = r.model_dump(exclude={"day"})
        if t != sim.target:
            await run(sim.set_target, t)
        await run(save_sim)
        return OK

    @app.post("/api/sim/save")
    async def s_save(r: DevReq):
        await run(sim.save, r.cfg, r.old)
        await run(save_sim)
        return OK

    @app.post("/api/sim/delete")
    async def s_delete(r: ActReq):
        await run(sim.delete, r.id)
        await run(save_sim)
        return OK

    @app.post("/api/sim/demo")
    async def s_demo():
        await run(sim.reset)
        await run(save_sim)
        return OK

    @app.get("/api/sim/export")
    async def s_export():
        return JSONResponse(sim.dump(), headers={"Content-Disposition": 'attachment; filename="mqtt-saha.json"'})

    @app.post("/api/sim/import")
    async def s_import(r: dict):
        await run(sim.load, r)
        await run(save_sim)
        return OK

    # ---------------------------------------------------------------- WebSocket
    @app.websocket("/ws")
    async def ws(sock: WebSocket):
        o = sock.headers.get("origin")
        if o and urlsplit(o).netloc != sock.headers.get("host"):
            await sock.close(1008)
            return
        await sock.accept()
        q = bus.subscribe()
        try:
            await sock.send_json({"kind": "history", "events": list(bus.history)})
            while True:
                batch = [await q.get()]
                while not q.empty() and len(batch) < 200:
                    batch.append(q.get_nowait())
                await sock.send_json({"kind": "batch", "events": batch})
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            bus.unsubscribe(q)

    return app


def __getattr__(name: str):
    """uvicorn "mqtttester.web.app:app" için; içe aktarmada yan etki olmasın diye tembel."""
    if name == "app":
        a = globals()["app"] = create_app()
        return a
    raise AttributeError(name)
