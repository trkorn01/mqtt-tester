"""MQTT 3.1.1 / 5.0 broker: oturumlar, abonelikler, QoS akışları, saklanan mesajlar, son vasiyet, hata enjeksiyonu.

Her şey tek asyncio döngüsünde çalışır; kilit gerekmez. Oturum ve saklanan mesajlar bellektedir.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import math
import os
import time
import uuid
from collections import OrderedDict, deque
from dataclasses import asdict, dataclass, field

from . import __version__
from .events import EventBus
from .protocol import packet as K
from .protocol.dissect import show
from .protocol.packet import MqttError, Packet, SubOpt, Will
from .protocol.topics import check_filter, check_topic, matches, split_share

NEVER = 0xFFFFFFFF
MAX_CONNS = 500
SEND_BUFFER_MAX = 16_000_000  # bu kadar bayt gönderilmeyi bekliyorsa istemci okumuyordur
ALIAS_MAX = 20
FORWARD = ("payload_format", "message_expiry", "content_type", "response_topic", "correlation_data", "user_property")

FAULTS = {
    "lose_in": ("Yayını yolda kaybet", "İstemcinin PUBLISH'i broker'a hiç ulaşmamış gibi davranılır"),
    "lose_out": ("Teslimatı yolda kaybet", "Broker mesajı gönderdi sanır, aboneye ulaşmaz"),
    "lose_ack": ("Onayı kaybet", "Broker mesajı alır ama PUBACK, PUBREC ya da PUBCOMP göndermez"),
    "delay_ack": ("Onayı geciktir", "PUBACK, PUBREC ve PUBCOMP belirlenen süre kadar geç gider"),
    "cut_before_ack": ("Onaydan önce kopar", "Broker mesajı alır, dağıtır, onay göndermeden bağlantıyı keser"),
    "cut_on_publish": ("Mesaj gelmeden kopar", "Mesaj broker'a ulaşmadan bağlantı kesilir"),
    "no_ping": ("PINGRESP gönderme", "İstemci broker'ın öldüğünü düşünür"),
    "refuse": ("Bağlantıyı reddet", "CONNECT'e \"broker hizmet veremiyor\" yanıtı verilir"),
}


@dataclass
class BrokerCfg:
    host: str = "127.0.0.1"
    port: int = 1883
    allow_anonymous: bool = True
    max_packet: int = 1_048_576
    max_inflight: int = 20
    max_queue: int = 1000
    queue_qos0: bool = False
    sys_interval: float = 10

    def __post_init__(self) -> None:
        if not 0 <= self.port <= 65535:
            raise ValueError("Port 0..65535 olmalı")
        if not 128 <= self.max_packet <= 268_435_460:
            raise ValueError("En büyük paket 128 bayt ile 256 MB arasında olmalı")
        if not 1 <= self.max_inflight <= 65535:
            raise ValueError("Onaysız mesaj sınırı 1..65535 olmalı")
        if not 0 <= self.max_queue <= 1_000_000:
            raise ValueError("Kuyruk sınırı 0..1000000 olmalı")
        if not (math.isfinite(self.sys_interval) and 0 <= self.sys_interval <= 86400):
            raise ValueError("$SYS aralığı 0..86400 s olmalı")


@dataclass
class Message:
    topic: str
    payload: bytes
    qos: int
    retain: bool
    props: dict
    origin: str = ""
    ts: float = field(default_factory=time.time)
    expires: float | None = None
    trace: dict | None = None

    def live(self) -> bool:
        return self.expires is None or time.time() < self.expires


@dataclass
class Out:
    """Bir aboneye giden mesaj."""
    msg: Message
    qos: int
    retain: bool
    subids: list
    to: dict | None  # teslim izi satırı
    pid: int = 0
    state: str = "queued"  # queued | puback | pubrec | pubcomp
    sent: bool = False


@dataclass
class Session:
    cid: str
    v: int
    user: str | None = None
    expiry: float = 0  # s; NEVER = sonsuz
    subs: dict[str, tuple[SubOpt, int | None]] = field(default_factory=dict)
    queue: deque[Out] = field(default_factory=deque)
    inflight: OrderedDict[int, Out] = field(default_factory=OrderedDict)
    inq2: set[int] = field(default_factory=set)
    conn: "Conn | None" = None
    will: Will | None = None
    will_timer: asyncio.TimerHandle | None = None
    expire_timer: asyncio.TimerHandle | None = None
    created: float = field(default_factory=time.time)
    left: float | None = None
    left_why: str = ""
    dropped: int = 0
    next_pid: int = 0

    def pid(self) -> int:
        for _ in range(65535):
            self.next_pid = self.next_pid % 65535 + 1
            if self.next_pid not in self.inflight:
                return self.next_pid
        raise RuntimeError("Paket numarası kalmadı")


@dataclass
class Fault:
    id: str
    kind: str
    client: str = "*"  # istemci kimliği; * = hepsi, sonda * = öyle başlayanlar
    count: int = 0  # 0 = kapatılana kadar
    delay: float = 2.0
    on: bool = True
    hits: int = 0

    def hit(self, kind: str, cid: str) -> bool:
        if not self.on or self.kind != kind:
            return False
        c = self.client
        if not (cid.startswith(c[:-1]) if c.endswith("*") else c == cid):
            return False
        self.hits += 1
        if self.count and self.hits >= self.count:
            self.on = False
        return True


class Conn:
    """Tek bir TCP bağlantısı."""

    def __init__(self, broker: "Broker", rd: asyncio.StreamReader, wr: asyncio.StreamWriter) -> None:
        self.b, self.rd, self.wr = broker, rd, wr
        pn = wr.get_extra_info("peername")
        self.peer = f"{pn[0]}:{pn[1]}" if pn else "?"
        self.s: Session | None = None
        self.v, self.cid, self.keepalive = 4, "", 0
        self.rx = self.tx = self.rx_msgs = self.tx_msgs = 0
        self.since = self.last_rx = time.time()
        self.window, self.max_out = broker.cfg.max_inflight, 0
        self.alias: dict[int, str] = {}
        self.clean_exit = False
        self.closed = False
        self.why = ""

    def send(self, p: Packet, fault: str = "") -> None:
        """Paketi yazar. fault doluysa yalnız kayda düşer, hatta gitmez."""
        if self.closed:
            return
        raw = K.encode(p, self.v)
        if not fault:
            if self.wr.transport.get_write_buffer_size() > SEND_BUFFER_MAX:
                self.b.log(f"{self.cid}: gönderilen veriyi okumuyor, bağlantı kapatıldı", "warn")
                self.abort("İstemci okumuyor")
                return
            self.wr.write(raw)
            self.tx += len(raw)
        self.b.frame("tx", self, raw, p, fault)

    def close(self, code: int = 0, why: str = "") -> None:
        """Düzgün kapatır; MQTT 5'te nedenini DISCONNECT ile bildirir."""
        if self.closed:
            return
        if code and self.v >= 5 and self.s:
            self.send(Packet(K.DISCONNECT, code=code))
        self.why = self.why or why or K.reason_text(code)
        self.closed = True
        self.wr.close()

    def abort(self, why: str) -> None:
        """Kabloyu çeker gibi keser: DISCONNECT yok, tamponda bekleyen atılır."""
        self.why = self.why or why
        self.closed = True
        self.wr.transport.abort()


class Broker:
    def __init__(self, bus: EventBus | None = None, source: str = "broker") -> None:
        self.bus, self.source = bus, source
        self.cfg = BrokerCfg()
        self.users: dict[str, str] = {}
        self.server: asyncio.Server | None = None
        self.port = 0
        self.started: float | None = None
        self.sessions: dict[str, Session] = {}
        self.retained: dict[str, Message] = {}
        self.faults: dict[str, Fault] = {}
        self.conns: set[Conn] = set()
        self.tasks: set[asyncio.Task] = set()
        self.traces: deque[dict] = deque(maxlen=500)
        self._dirty: dict[int, dict] = {}
        self._flush: asyncio.TimerHandle | None = None
        self._seq = 0
        self._share: dict[str, int] = {}
        self._sys: asyncio.Task | None = None
        self.n = {"rx": 0, "tx": 0, "pub_in": 0, "pub_out": 0, "dropped": 0, "refused": 0, "wills": 0}

    # ------------------------------------------------------------ kayıt
    def log(self, msg: str, level: str = "info") -> None:
        if self.bus:
            self.bus.log(self.source, msg, level)

    def frame(self, d: str, c: Conn, raw: bytes, p: Packet, fault: str = "") -> None:
        self.n[d] += 1
        if self.bus:
            self.bus.frame(self.source, d, c.cid or c.peer, raw, p, c.v, fault)

    def changed(self) -> None:
        if self.bus:
            self.bus.emit("state")

    # ------------------------------------------------------------ yaşam döngüsü
    async def start(self, cfg: BrokerCfg) -> None:
        if self.server:
            raise RuntimeError("Broker zaten çalışıyor")
        try:
            self.server = await asyncio.start_server(self._accept, cfg.host, cfg.port, limit=2 ** 20)
        except OSError as e:
            busy = getattr(e, "winerror", None) == 10048 or e.errno in (48, 98, 10048)
            raise RuntimeError(f"{cfg.port} portu dolu; bu bilgisayarda başka bir broker (ör. Mosquitto) çalışıyor olabilir" if busy else f"Broker başlatılamadı: {e.strerror or e}") from e
        self.cfg = cfg
        self.port = self.server.sockets[0].getsockname()[1]
        self.started = time.time()
        self._sys = asyncio.create_task(self._sys_loop())
        self.log(f"Broker {cfg.host}:{self.port} adresinde dinliyor")
        self.changed()

    async def stop(self) -> None:
        if not self.server:
            return
        srv, self.server = self.server, None
        srv.close()
        self._sys.cancel()
        for c in list(self.conns):
            c.close(0x8B, "Broker kapanıyor")
        for t in list(self.tasks):
            if t is not asyncio.current_task():
                t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for s in self.sessions.values():
            for tm in (s.will_timer, s.expire_timer):
                if tm:
                    tm.cancel()
        self.sessions.clear()
        self.retained.clear()
        self.started = None
        self.log("Broker durdu; oturumlar ve saklanan mesajlar silindi")
        self.changed()

    async def _sys_loop(self) -> None:
        self._sys_pub("version", f"MQTT Tester {__version__}")
        while self.cfg.sys_interval:
            on = sum(1 for s in self.sessions.values() if s.conn)
            for k, v in (("uptime", f"{int(time.time() - (self.started or time.time()))} seconds"), ("clients/connected", on), ("clients/disconnected", len(self.sessions) - on), ("messages/received", self.n["rx"]),
                         ("messages/sent", self.n["tx"]), ("publish/messages/received", self.n["pub_in"]), ("publish/messages/sent", self.n["pub_out"]), ("publish/messages/dropped", self.n["dropped"]),
                         ("retained messages/count", sum(1 for t in self.retained if not t.startswith("$"))), ("subscriptions/count", sum(len(s.subs) for s in self.sessions.values()))):
                self._sys_pub(k, str(v))
            await asyncio.sleep(self.cfg.sys_interval)

    def _sys_pub(self, k: str, v: str) -> None:
        self.route(Message("$SYS/broker/" + k, v.encode(), 0, True, {}))

    # ------------------------------------------------------------ bağlantı
    async def _accept(self, rd: asyncio.StreamReader, wr: asyncio.StreamWriter) -> None:
        t = asyncio.current_task()
        self.tasks.add(t)
        c = Conn(self, rd, wr)
        self.conns.add(c)
        try:
            if len(self.conns) > MAX_CONNS or not self.server:
                c.abort("Bağlantı sınırı")
                return
            await self._serve(c)
        except asyncio.CancelledError:
            c.why = c.why or "Broker kapanıyor"
        finally:
            c.closed = True
            wr.close()
            self.conns.discard(c)
            self.tasks.discard(t)
            self._gone(c)

    async def _serve(self, c: Conn) -> None:
        try:
            async with asyncio.timeout(10):
                raw = await K.read_packet(c.rd, self.cfg.max_packet)
            if raw[0] >> 4 != K.CONNECT:
                c.why = "İlk paket CONNECT değil"
                self.log(f"{c.peer}: ilk paket CONNECT değil, bağlantı kapatıldı (MQTT istemcisi olmayabilir)", "warn")
                return
            if not self._connect(c, K.decode(raw), raw):
                return
            while not c.closed:
                async with asyncio.timeout(c.keepalive * 1.5 if c.keepalive else None):
                    raw = await K.read_packet(c.rd, self.cfg.max_packet)
                c.last_rx = time.time()
                c.rx += len(raw)
                if c.closed:
                    return  # kapatılmışken tamponda kalan
                self._packet(c, K.decode(raw, c.v), raw)
        except TimeoutError:
            if c.s:
                c.close(0x8D, f"{c.keepalive * 1.5:g} s boyunca ses çıkmadı (canlı tutma {c.keepalive} s)")
            else:
                c.why = "CONNECT gelmedi"
        except asyncio.IncompleteReadError:
            c.why = c.why or ("Bağlantı DISCONNECT olmadan kapandı" if c.s else "CONNECT gelmeden kapandı")
        except (ConnectionError, OSError):
            c.why = c.why or "Bağlantı koptu"
        except MqttError as e:
            self.log(f"{c.cid or c.peer}: {e}; bağlantı kapatıldı", "error")
            if not c.s and e.code == 0x84:  # hangi sürüm olduğu bilinmiyor: 3.1.1 biçimiyle reddet
                c.v = 4
                c.send(Packet(K.CONNACK, code=1))
            c.close(e.code, str(e))

    def _connect(self, c: Conn, p: Packet, raw: bytes) -> bool:
        c.v, c.keepalive = p.v, p.keepalive
        v5 = p.v >= 5
        c.cid = p.cid
        c.rx += len(raw)
        self.frame("rx", c, raw, p)
        props: dict = {}

        def refuse(code: int) -> bool:
            self.n["refused"] += 1
            why = K.reason_text(code)
            c.send(Packet(K.CONNACK, code=code if v5 else K.V5_TO_V4.get(code, 5)))
            self.log(f"{c.cid or c.peer}: bağlantı reddedildi — {why}", "warn")
            c.close(why=why)
            return False

        if self.fault("refuse", c.cid):
            return refuse(0x88)
        if "auth_method" in p.props:
            return refuse(0x8C)
        if not p.cid:
            if not v5 and not p.clean:
                return refuse(0x85)
            c.cid = f"oto-{uuid.uuid4().hex[:10]}"
            if v5:
                props["assigned_client_id"] = c.cid
        if not self._auth(p):
            return refuse(0x86)
        if p.will:
            try:
                check_topic(p.will.topic)
            except ValueError:
                return refuse(0x90)
        old = self.sessions.get(c.cid)
        if old and old.conn:
            self.log(f"{c.cid}: aynı kimlikle yeni bağlantı açıldı, eskisi kapatılıyor", "warn")
            prev = old.conn
            if p.clean:
                old.expiry = 0  # yeni bağlantı temiz başlıyor: eski oturum burada biter
            prev.close(0x8E)
            self._gone(prev)
            old = self.sessions.get(c.cid)
        if old and p.clean:
            self._end(old, "Temiz oturum istendi")
            old = None
        s = old or Session(c.cid, p.v)
        s.v, s.user, s.conn, s.left, s.left_why = p.v, p.user, c, None, ""
        s.expiry = p.props.get("session_expiry", 0) if v5 else (0 if p.clean else NEVER)
        for tm in (s.will_timer, s.expire_timer):
            if tm:
                tm.cancel()
        s.will_timer = s.expire_timer = None
        s.will = p.will
        self.sessions[c.cid] = s
        c.s = s
        if v5:
            c.window = min(c.window, p.props.get("receive_maximum", 65535))
            c.max_out = p.props.get("maximum_packet_size", 0)
            props |= {"topic_alias_maximum": ALIAS_MAX, "maximum_packet_size": self.cfg.max_packet}
        c.send(Packet(K.CONNACK, sp=bool(old), props=props))
        self._resume(s)
        self.changed()
        return True

    def _auth(self, p: Packet) -> bool:
        if p.user is None:
            return self.cfg.allow_anonymous
        h = self.users.get(p.user)
        if h is None:
            return self.cfg.allow_anonymous and not self.users
        return check_password(h, p.password or b"")

    def _gone(self, c: Conn) -> None:
        """Bağlantı bitti: vasiyet ve oturum ömrü burada işler. İki kez çağrılırsa ikincisi boştur."""
        s = c.s
        if not s or s.conn is not c:
            return
        s.conn, s.left, s.left_why = None, time.time(), c.why or "Bağlantı koptu"
        self.log(f"{s.cid} ayrıldı: {s.left_why}", "info" if c.clean_exit else "warn")
        if self.server is None:
            return
        loop = asyncio.get_running_loop()
        if c.clean_exit:
            s.will = None
        if s.will:
            delay = min(s.will.props.get("will_delay", 0), s.expiry)
            if delay > 0:
                s.will_timer = loop.call_later(delay, self._will, s)
                self.log(f"{s.cid}: vasiyet {delay:g} s sonra yayınlanacak (istemci dönmezse)")
            else:
                self._will(s)
        if s.expiry <= 0:
            self._end(s, "Oturum bağlantıyla birlikte bitti")
        elif s.expiry != NEVER:
            s.expire_timer = loop.call_later(s.expiry, self._end, s, "Oturum ömrü doldu")
        self.changed()

    def _will(self, s: Session) -> None:
        w, s.will = s.will, None
        s.will_timer = None
        if not w:
            return
        self.n["wills"] += 1
        self.log(f"{s.cid} için son vasiyet yayınlanıyor: {w.topic} = {show(w.payload, 80)}", "warn")
        self.route(self._message(w.topic, w.payload, w.qos, w.retain, w.props, s.cid), will=True)

    def _end(self, s: Session, why: str) -> None:
        if s.will and not s.conn:
            self._will(s)
        for tm in (s.will_timer, s.expire_timer):
            if tm:
                tm.cancel()
        for o in [*s.inflight.values(), *s.queue]:
            self._mark(o, "silindi", why)
        s.queue.clear()
        s.inflight.clear()
        if self.sessions.get(s.cid) is s:
            del self.sessions[s.cid]
        self.changed()

    # ------------------------------------------------------------ gelen paketler
    def _packet(self, c: Conn, p: Packet, raw: bytes) -> None:
        s, t = c.s, p.type
        if t == K.PUBLISH:
            self._publish(c, p, raw)
            return
        self.frame("rx", c, raw, p)
        if t == K.PUBACK or t == K.PUBCOMP:
            o = s.inflight.get(p.pid)
            if o and o.state == ("puback" if t == K.PUBACK else "pubcomp"):
                del s.inflight[p.pid]
                self._mark(o, "teslim" if p.code < 0x80 else "reddedildi")
                self._pump(s)
        elif t == K.PUBREC:
            o = s.inflight.get(p.pid)
            if o and p.code >= 0x80 and o.state == "pubrec":
                del s.inflight[p.pid]
                self._mark(o, "reddedildi")
                self._pump(s)
                return
            if o and o.state in ("pubrec", "pubcomp"):
                o.state = "pubcomp"
                self._mark(o, "tamamlanıyor")
            c.send(Packet(K.PUBREL, pid=p.pid, code=0 if o or c.v < 5 else 0x92))
        elif t == K.PUBREL:
            known = p.pid in s.inq2
            s.inq2.discard(p.pid)
            self._ack(c, Packet(K.PUBCOMP, pid=p.pid, code=0 if known or c.v < 5 else 0x92))
        elif t == K.SUBSCRIBE:
            self._subscribe(c, p)
        elif t == K.UNSUBSCRIBE:
            codes = [0 if s.subs.pop(f, None) else 0x11 for f in p.filters]
            c.send(Packet(K.UNSUBACK, pid=p.pid, codes=codes if c.v >= 5 else []))
            self.changed()
        elif t == K.PINGREQ:
            c.send(Packet(K.PINGRESP), "kaybedildi (hata enjeksiyonu)" if self.fault("no_ping", c.cid) else "")
        elif t == K.DISCONNECT:
            if "session_expiry" in p.props:
                if not s.expiry and p.props["session_expiry"]:
                    raise MqttError("Oturum ömrü sonradan sıfırdan büyütülemez", 0x82)
                s.expiry = p.props["session_expiry"]
            c.clean_exit = p.code == 0
            c.close(why="Düzgün ayrıldı" if p.code == 0 else "Ayrıldı, vasiyetinin yayınlanmasını istedi" if p.code == 4 else K.reason_text(p.code))
        else:
            raise MqttError(f"{p.name} paketini istemci gönderemez" if t != K.CONNECT else "İkinci CONNECT", 0x82)

    def _publish(self, c: Conn, p: Packet, raw: bytes) -> None:
        s = c.s
        if self.fault("lose_in", c.cid):
            self.frame("rx", c, raw, p, "yolda kayboldu (hata enjeksiyonu)")
            return
        if self.fault("cut_on_publish", c.cid):
            self.frame("rx", c, raw, p, "yolda kayboldu, bağlantı koptu (hata enjeksiyonu)")
            c.abort("Hata enjeksiyonu: mesaj gelmeden koptu")
            return
        a = p.props.get("topic_alias")
        if a:
            if a > ALIAS_MAX:
                raise MqttError(f"Konu takma adı {a}, sınır {ALIAS_MAX}", 0x94)
            if p.topic:
                c.alias[a] = p.topic
            elif a in c.alias:
                p.topic = c.alias[a]
            else:
                raise MqttError(f"Takma ad {a} henüz bir konuya bağlanmadı", 0x82)
        self.frame("rx", c, raw, p)
        self.n["pub_in"] += 1
        c.rx_msgs += 1
        try:
            check_topic(p.topic)
            if p.props.get("payload_format") == 1:
                p.payload.decode("utf-8")
            if "response_topic" in p.props:
                check_topic(p.props["response_topic"])
        except UnicodeDecodeError:
            if not p.qos:
                self.log(f"{c.cid}: yük UTF-8 denmiş ama değil, mesaj atıldı", "warn")
                return
            c.send(Packet(K.PUBACK if p.qos == 1 else K.PUBREC, pid=p.pid, code=0x99))
            return
        except ValueError as e:
            raise MqttError(str(e), 0x90) from None
        if p.topic.startswith("$SYS/"):  # broker'ın kendi konuları
            if p.qos:
                self._ack(c, Packet(K.PUBACK if p.qos == 1 else K.PUBREC, pid=p.pid, code=0x87 if c.v >= 5 else 0))
            return
        got = 1
        if p.qos == 2 and p.pid in s.inq2:
            self.log(f"{c.cid}: #{p.pid} numaralı QoS 2 mesajı ikinci kez geldi, dağıtılmadı")
        else:
            if p.qos == 2:
                s.inq2.add(p.pid)
            got = self.route(self._message(p.topic, p.payload, p.qos, p.retain, p.props, c.cid))
        if self.fault("cut_before_ack", c.cid):
            c.abort("Hata enjeksiyonu: onaydan önce koptu")
            return
        if p.qos:
            self._ack(c, Packet(K.PUBACK if p.qos == 1 else K.PUBREC, pid=p.pid, code=0 if got or c.v < 5 else 0x10))

    def _ack(self, c: Conn, p: Packet) -> None:
        if self.fault("lose_ack", c.cid):
            c.send(p, "kayboldu (hata enjeksiyonu)")
            return
        f = self.fault("delay_ack", c.cid)
        if f:
            asyncio.get_running_loop().call_later(f.delay, c.send, p)
        else:
            c.send(p)

    def _subscribe(self, c: Conn, p: Packet) -> None:
        s, codes, fresh = c.s, [], []
        sid = p.props.get("subscription_id")
        for o in p.subs:
            try:
                check_filter(o.filter)
                share = split_share(o.filter)[0]
            except ValueError as e:
                self.log(f"{c.cid}: {e}", "warn")
                codes.append(0x8F if c.v >= 5 else 0x80)
                continue
            if share and o.no_local:
                raise MqttError("Ortak abonelikte \"kendi yayınım gelmesin\" kullanılamaz", 0x82)
            new = o.filter not in s.subs
            s.subs[o.filter] = (o, sid)
            codes.append(o.qos)
            if not share and (o.rh == 0 or (o.rh == 1 and new)):
                fresh.append((o, sid))
        c.send(Packet(K.SUBACK, pid=p.pid, codes=codes))
        for o, i in fresh:
            for m in list(self.retained.values()):
                if matches(o.filter, m.topic):
                    if m.live():
                        self._queue(s, m, min(o.qos, m.qos), True, [i] if i else [], self._to(m, s, min(o.qos, m.qos), True))
                    else:
                        del self.retained[m.topic]
        self.changed()

    # ------------------------------------------------------------ dağıtım
    @staticmethod
    def _message(topic: str, payload: bytes, qos: int, retain: bool, props: dict, origin: str) -> Message:
        m = Message(topic, payload, qos, retain, {k: v for k, v in props.items() if k in FORWARD}, origin)
        if "message_expiry" in m.props:
            m.expires = m.ts + m.props["message_expiry"]
        return m

    def route(self, m: Message, will: bool = False) -> int:
        """Mesajı eşleşen abonelere dağıtır; kaç oturuma verildiğini döndürür."""
        sys_topic = m.topic.startswith("$")
        if m.retain:
            if m.payload:
                self.retained[m.topic] = m
            else:
                self.retained.pop(m.topic, None)
        if self.bus and not sys_topic:
            self._seq += 1
            m.trace = {"id": self._seq, "ts": m.ts, "topic": m.topic, "value": show(m.payload, 200), "qos": m.qos, "retain": m.retain, "from": m.origin, "size": len(m.payload), "will": will, "to": []}
            self.traces.append(m.trace)
            self._touch(m.trace)
        got, shares = 0, {}
        for s in list(self.sessions.values()):
            best, ids, rap = -1, [], False
            for f, (o, sid) in s.subs.items():
                share, flt = split_share(f)
                if not matches(flt, m.topic):
                    continue
                if share:
                    shares.setdefault(f, []).append((s, o, sid))
                    continue
                if o.no_local and s.cid == m.origin:
                    continue
                best = max(best, o.qos)
                rap = rap or o.rap
                if sid:
                    ids.append(sid)
            if best >= 0:
                got += 1
                q = min(best, m.qos)
                self._queue(s, m, q, m.retain and rap, ids, self._to(m, s, q))
        for f, members in shares.items():
            on = [x for x in members if x[0].conn] or members
            i = self._share[f] = self._share.get(f, -1) + 1
            s, o, sid = on[i % len(on)]
            got += 1
            q = min(o.qos, m.qos)
            self._queue(s, m, q, m.retain and o.rap, [sid] if sid else [], self._to(m, s, q))
        return got

    def _to(self, m: Message, s: Session, qos: int, old: bool = False) -> dict | None:
        if m.trace is None:
            return None
        to = {"cid": s.cid, "qos": qos, "st": "", "ms": None, "note": "saklanan mesaj" if old else "", "t0": time.time()}
        m.trace["to"].append(to)
        if len(m.trace["to"]) > 200:
            del m.trace["to"][0]
        self._touch(m.trace)
        return to

    def _queue(self, s: Session, m: Message, qos: int, retain: bool, ids: list, to: dict | None) -> None:
        o = Out(m, qos, retain, ids, to)
        if not qos and s.conn:
            self._send_out(s, o)
            return
        if not s.conn and not qos and not self.cfg.queue_qos0:
            self._drop(s, o, "çevrimdışı")
        elif len(s.queue) >= self.cfg.max_queue:
            self._drop(s, o, "kuyruk dolu")
        else:
            s.queue.append(o)
            self._mark(o, "kuyrukta")
            self._pump(s)

    def _drop(self, s: Session, o: Out, why: str) -> None:
        s.dropped += 1
        self.n["dropped"] += 1
        self._mark(o, "atıldı", why)

    def _pump(self, s: Session) -> None:
        """Onaysız mesaj penceresi elverdikçe kuyruktan gönderir."""
        while s.conn and not s.conn.closed and s.queue and (not s.queue[0].qos or len(s.inflight) < s.conn.window):
            o = s.queue.popleft()
            if not o.msg.live():
                self._drop(s, o, "ömrü doldu")
                continue
            if o.qos:
                o.pid = s.pid()
                o.state = "puback" if o.qos == 1 else "pubrec"
                s.inflight[o.pid] = o
            self._send_out(s, o)

    def _send_out(self, s: Session, o: Out) -> None:
        c, m = s.conn, o.msg
        props = {}
        if c.v >= 5:
            props = dict(m.props)
            if m.expires is not None:
                props["message_expiry"] = max(0, math.ceil(m.expires - time.time()))
            if o.subids:
                props["subscription_id"] = o.subids
        p = Packet(K.PUBLISH, topic=m.topic, payload=m.payload, qos=o.qos, retain=o.retain, pid=o.pid, dup=o.sent, props=props)
        if c.max_out and len(K.encode(p, c.v)) > c.max_out:
            s.inflight.pop(o.pid, None)
            self._drop(s, o, "istemcinin paket sınırını aşıyor")
            return
        again, o.sent = o.sent, bool(o.qos)
        lost = self.fault("lose_out", c.cid)
        c.send(p, "yolda kayboldu (hata enjeksiyonu)" if lost else "")
        self.n["pub_out"] += 1
        c.tx_msgs += 1
        self._mark(o, "kayboldu" if lost and not o.qos else "onay bekliyor" if o.qos else "gönderildi", "yolda kayboldu; yeniden bağlanınca tekrar gönderilir" if lost and o.qos else "yeniden gönderildi" if again else None)

    def _resume(self, s: Session) -> None:
        """Yeniden bağlanınca onaysız mesajları aynı numarayla tekrar gönderir."""
        for pid, o in list(s.inflight.items()):
            if o.state == "pubcomp":
                s.conn.send(Packet(K.PUBREL, pid=pid))
            elif o.msg.live():
                self._send_out(s, o)
            else:
                del s.inflight[pid]
                self._drop(s, o, "ömrü doldu")
        self._pump(s)

    # ------------------------------------------------------------ teslim izi
    def _mark(self, o: Out, st: str, note: str | None = None) -> None:
        if o.to is None:
            return
        o.to["st"] = st
        if note is not None:
            o.to["note"] = note
        if st == "teslim":
            o.to["ms"] = round((time.time() - o.to["t0"]) * 1000, 1)
        if o.msg.trace:
            self._touch(o.msg.trace)

    def _touch(self, tr: dict) -> None:
        self._dirty[tr["id"]] = tr
        if not self._flush and self.bus:
            self._flush = asyncio.get_running_loop().call_later(0.15, self._flush_now)

    def _flush_now(self) -> None:
        self._flush = None
        rows, self._dirty = list(self._dirty.values()), {}
        if rows and self.source == "broker":
            self.bus.emit("deliveries", rows=[{**r, "to": [dict(x) for x in r["to"]]} for r in rows])

    # ------------------------------------------------------------ hata kuralları
    def fault(self, kind: str, cid: str) -> Fault | None:
        for f in self.faults.values():
            if f.hit(kind, cid):
                self.changed()
                return f
        return None

    def set_fault(self, d: dict) -> Fault:
        if d.get("kind") not in FAULTS:
            raise ValueError("Bilinmeyen hata türü")
        f = Fault(d.get("id") or uuid.uuid4().hex[:8], d["kind"], (d.get("client") or "*").strip(), int(d.get("count") or 0), float(d.get("delay") or 2), bool(d.get("on", True)))
        if f.count < 0 or not 0 < f.delay <= 3600:
            raise ValueError("Adet 0 ya da büyük, gecikme 0–3600 s olmalı")
        self.faults[f.id] = f
        self.changed()
        return f

    # ------------------------------------------------------------ yönetim
    def session(self, cid: str) -> Session:
        s = self.sessions.get(cid)
        if not s:
            raise ValueError(f"Oturum yok: {cid}")
        return s

    def kick(self, cid: str, mode: str) -> None:
        s = self.session(cid)
        if mode == "delete":
            if s.conn:
                s.expiry = 0
                s.conn.close(0x98)
                self._gone(s.conn)
            else:
                self._end(s, "Kullanıcı sildi")
            return
        if not s.conn:
            raise ValueError(f"{cid} zaten bağlı değil")
        if mode == "cut":
            s.conn.abort("Bağlantı arayüzden koparıldı")
        elif mode == "disconnect":
            s.conn.close(0x98, "Broker kapattı")
        else:
            raise ValueError("Bilinmeyen işlem")

    def clear_retained(self, topic: str | None) -> int:
        """topic None ise $ ile başlayanlar dışındaki hepsi."""
        ts = [topic] if topic is not None else [t for t in self.retained if not t.startswith("$")]
        n = sum(1 for t in ts if self.retained.pop(t, None))
        self.changed()
        return n

    def retained_rows(self) -> list[dict]:
        return [{"topic": t, "value": show(m.payload, 300), "qos": m.qos, "size": len(m.payload), "ts": m.ts, "from": m.origin, "left": None if m.expires is None else round(m.expires - time.time())}
                for t, m in sorted(self.retained.items()) if m.live()]

    def set_user(self, name: str, password: str) -> None:
        name = name.strip()
        if not name or len(name) > 100:
            raise ValueError("Kullanıcı adı 1–100 karakter olmalı")
        if not password:
            raise ValueError("Parola boş olamaz")
        self.users[name] = hash_password(password.encode())
        self.changed()

    def info(self) -> dict:
        now = time.time()

        def row(s: Session) -> dict:
            c = s.conn
            d = {"cid": s.cid, "v": K.VERSIONS[s.v], "user": s.user, "on": c is not None, "expiry": s.expiry, "queue": len(s.queue), "inflight": len(s.inflight), "inq2": len(s.inq2), "dropped": s.dropped,
                 "subs": [{**asdict(o), "id": i} for o, i in s.subs.values()], "will": {"topic": s.will.topic, "value": show(s.will.payload, 80), "qos": s.will.qos, "retain": s.will.retain, "delay": s.will.props.get("will_delay", 0)} if s.will else None,
                 "left": s.left and now - s.left, "why": s.left_why}
            if c:
                d |= {"peer": c.peer, "since": now - c.since, "idle": now - c.last_rx, "keepalive": c.keepalive, "rx": c.rx_msgs, "tx": c.tx_msgs, "rx_bytes": c.rx, "tx_bytes": c.tx}
            return d
        return {"running": self.server is not None, "host": self.cfg.host, "port": self.port if self.server else self.cfg.port, "config": asdict(self.cfg), "uptime": self.started and now - self.started,
                "sessions": sorted((row(s) for s in self.sessions.values()), key=lambda r: (not r["on"], r["cid"])), "retained": sum(1 for t in self.retained if not t.startswith("$")), "users": sorted(self.users),
                "faults": [asdict(f) for f in self.faults.values()], "n": self.n}


def hash_password(pw: bytes) -> str:
    salt = os.urandom(16)
    return salt.hex() + ":" + hashlib.scrypt(pw, salt=salt, n=4096, r=8, p=1).hex()


def check_password(h: str, pw: bytes) -> bool:
    salt, d = h.split(":")
    return hmac.compare_digest(hashlib.scrypt(pw, salt=bytes.fromhex(salt), n=4096, r=8, p=1).hex(), d)
