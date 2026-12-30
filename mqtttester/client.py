"""MQTT 3.1.1 / 5.0 istemci motoru. Arayüzün istemcisi, saha cihazları ve QoS deneyi bunu kullanır."""
from __future__ import annotations

import asyncio
import logging
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field

from .events import EventBus
from .protocol import packet as K
from .protocol.packet import MqttError, Packet, SubOpt, Will
from .protocol.topics import check_filter, check_topic

MAX_PACKET = 16_777_216


@dataclass
class ClientCfg:
    host: str = "127.0.0.1"
    port: int = 1883
    client_id: str = "mqtt-tester"
    v: int = 5
    clean: bool = True
    session_expiry: int = 0  # yalnız MQTT 5
    keepalive: int = 30
    user: str = ""
    password: str = ""
    will: Will | None = None
    connect_timeout: float = 5
    ack_timeout: float = 10
    receive_maximum: int = 0  # 0 = bildirme
    connect_props: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not 1 <= self.port <= 65535:
            raise ValueError("Port 1..65535 olmalı")
        if self.v not in K.VERSIONS:
            raise ValueError("Sürüm 4 (3.1.1) ya da 5 olmalı")
        if not 0 <= self.keepalive <= 65535:
            raise ValueError("Canlı tutma 0..65535 s olmalı")
        if not 0 <= self.session_expiry <= 0xFFFFFFFF:
            raise ValueError("Oturum ömrü geçersiz")
        if self.v == 4 and not self.clean and not self.client_id:
            raise ValueError("3.1.1'de kalıcı oturum için istemci kimliği gerekir")
        if self.password and not self.user and self.v == 4:
            raise ValueError("3.1.1'de parola için kullanıcı adı da gerekir")
        if self.will:
            check_topic(self.will.topic)


class Refused(ConnectionError):
    pass


@dataclass
class Pub:
    """Onayı beklenen yayın."""
    p: Packet
    done: asyncio.Future
    t0: float
    state: str  # puback | pubrec | pubcomp
    step: Callable[[str], None] | None = None


class MqttClient:
    def __init__(self, cfg: ClientCfg, bus: EventBus | None = None, source: str = "client", on_message: Callable[[Packet], None] | None = None, on_close: Callable[[str], None] | None = None) -> None:
        self.cfg, self.bus, self.source = cfg, bus, source
        self.on_message, self.on_close = on_message, on_close
        self.cid = cfg.client_id
        self.connected = False
        self.session_present = False
        self.server_props: dict = {}
        self.pubs: OrderedDict[int, Pub] = OrderedDict()
        self.waits: dict[int, asyncio.Future] = {}
        self.inq2: set[int] = set()
        self.alias: dict[int, str] = {}
        self.wr: asyncio.StreamWriter | None = None
        self.tasks: list[asyncio.Task] = []
        self.frozen = False
        self.why = ""
        self.keepalive = cfg.keepalive
        self.since: float | None = None
        self.last_rx = self.last_tx = 0.0
        self.ping_t: float | None = None
        self.rtt: float | None = None
        self.n = {"rx": 0, "tx": 0, "pub_in": 0, "pub_out": 0, "dup_in": 0}
        self._pid = 0
        self._room = asyncio.Event()

    # ------------------------------------------------------------ alt düzey
    def send(self, p: Packet) -> None:
        if not self.connected and p.type != K.CONNECT:
            raise ConnectionError("Broker'a bağlı değil")
        if self.frozen:
            return
        raw = K.encode(p, self.cfg.v)
        limit = self.server_props.get("maximum_packet_size")
        if limit and len(raw) > limit:
            raise ValueError(f"Mesaj {len(raw)} bayt; broker en çok {limit} bayt kabul ediyor")
        self.wr.write(raw)
        self.last_tx = time.monotonic()
        self.n["tx"] += 1
        if self.bus:
            self.bus.frame(self.source, "tx", self.cid, raw, p, self.cfg.v)

    def raw(self, data: bytes) -> None:
        if not self.connected:
            raise ConnectionError("Broker'a bağlı değil")
        self.wr.write(data)
        if self.bus:
            self.bus.log(self.source, f"Ham {len(data)} bayt gönderildi: {data[:60].hex(' ').upper()}")

    def pid(self) -> int:
        for _ in range(65535):
            self._pid = self._pid % 65535 + 1
            if self._pid not in self.pubs and self._pid not in self.waits:
                return self._pid
        raise RuntimeError("Paket numarası kalmadı")

    # ------------------------------------------------------------ bağlantı
    async def connect(self) -> Packet:
        c = self.cfg
        self.why, self.frozen, self.server_props, self.ping_t = "", False, {}, None
        self.alias.clear()
        try:
            async with asyncio.timeout(c.connect_timeout):
                rd, self.wr = await asyncio.open_connection(c.host, c.port, limit=2 ** 20)
        except TimeoutError:
            raise ConnectionError(f"{c.host}:{c.port} {c.connect_timeout:g} s içinde yanıt vermedi") from None
        except OSError as e:
            busy = getattr(e, "winerror", None) in (1225, 10061) or e.errno in (111, 61, 10061)
            raise ConnectionError(f"{c.host}:{c.port} bağlantıyı reddetti; bu portta çalışan broker yok" if busy else f"{c.host}:{c.port} adresine bağlanılamadı: {e.strerror or e}") from e
        props = dict(c.connect_props)
        if c.v >= 5:
            if c.session_expiry:
                props["session_expiry"] = c.session_expiry
            if c.receive_maximum:
                props["receive_maximum"] = c.receive_maximum
        try:
            self.send(Packet(K.CONNECT, v=c.v, cid=c.client_id, clean=c.clean, keepalive=c.keepalive, user=c.user or None, password=c.password.encode() if c.password else None, will=c.will, props=props if c.v >= 5 else {}))
            async with asyncio.timeout(c.connect_timeout):
                raw = await K.read_packet(rd, MAX_PACKET)
            old = c.v >= 5 and len(raw) == 4 and raw[:2] == b"\x20\x02"  # 3.1.1 biçiminde yanıt: özellik uzunluğu yok
            p = K.decode(raw, 4 if old else c.v)
        except TimeoutError:
            self.wr.transport.abort()
            raise ConnectionError("TCP bağlandı ama broker CONNACK göndermedi; bu port MQTT olmayabilir ya da TLS bekliyor olabilir") from None
        except MqttError as e:
            self.wr.transport.abort()
            raise ConnectionError(f"Karşı taraf MQTT konuşmuyor: {e}") from None
        except (asyncio.IncompleteReadError, OSError):
            self.wr.close()
            raise ConnectionError("Karşı taraf MQTT yanıtı vermeden bağlantıyı kapattı; TLS bekliyor ya da bu sürümü desteklemiyor olabilir") from None
        self._log_rx(raw, p)
        if old:
            self.wr.close()
            raise Refused("Broker MQTT 5.0 desteklemiyor; İstemci ayarları sayfasında 3.1.1 seçin")
        if p.type != K.CONNACK or p.code:
            self.wr.close()
            raise Refused(f"Broker reddetti: {K.reason_text(p.code, c.v, K.CONNACK)}" + (f" ({p.props['reason_string']})" if "reason_string" in p.props else "") if p.type == K.CONNACK else f"CONNACK yerine {p.name} geldi")
        self.server_props = p.props
        self.cid = p.props.get("assigned_client_id", c.client_id)
        self.keepalive = p.props.get("server_keep_alive", c.keepalive)
        self.session_present, self.connected = p.sp, True
        self.since, self.last_rx = time.time(), time.monotonic()
        self._resume()
        self.tasks = [asyncio.create_task(self._read(rd)), asyncio.create_task(self._pinger())]
        return p

    def _resume(self) -> None:
        if not self.session_present:
            self.inq2.clear()
            for x in self.pubs.values():
                if not x.done.done():
                    x.done.set_exception(ConnectionError("Broker oturumu saklamamış; onaysız mesajın sonucu bilinmiyor"))
            self.pubs.clear()
            return
        for pid, x in self.pubs.items():
            if x.state == "pubcomp":
                self.send(Packet(K.PUBREL, pid=pid))
            else:
                x.p.dup = True
                self.send(x.p)
                if x.step:
                    x.step("yeniden bağlanınca PUBLISH tekrar gönderildi (DUP=1)")

    def _lost(self, why: str) -> None:
        if not self.connected:
            return
        self.connected = False
        self.why = self.why or why
        self._room.set()
        for f in self.waits.values():
            if not f.done():
                f.set_exception(ConnectionError(self.why))
        self.waits.clear()
        me = asyncio.current_task()
        for t in self.tasks:
            if t is not me:
                t.cancel()
        self.wr.close()
        if self.on_close:
            self.on_close(self.why)

    async def disconnect(self, code: int = 0, props: dict | None = None) -> None:
        if not self.connected:
            return
        self.why = "Bağlantıyı biz kapattık"
        self.frozen = False
        try:
            self.send(Packet(K.DISCONNECT, code=code, props=props or {}))
            async with asyncio.timeout(2):
                await self.wr.drain()
        except (OSError, TimeoutError):
            pass
        self._lost(self.why)
        for x in self.pubs.values():  # biz kapattık: kimse yeniden bağlanıp tamamlamayacak
            if not x.done.done():
                x.done.set_exception(ConnectionError("Onay gelmeden bağlantı kapatıldı"))
        self.pubs.clear()

    def abort(self, why: str = "Bağlantı aniden kesildi") -> None:
        """DISCONNECT göndermeden keser: broker son vasiyeti yayınlar."""
        if self.connected:
            self.why = why
            self.wr.transport.abort()
            self._lost(why)

    # ------------------------------------------------------------ okuma
    def _log_rx(self, raw: bytes, p: Packet, rtt: float | None = None) -> None:
        self.n["rx"] += 1
        self.last_rx = time.monotonic()
        if self.bus:
            self.bus.frame(self.source, "rx", self.cid, raw, p, self.cfg.v, rtt=rtt)

    async def _read(self, rd: asyncio.StreamReader) -> None:
        try:
            while True:
                raw = await K.read_packet(rd, MAX_PACKET)
                if self.frozen:
                    continue
                self._packet(raw, K.decode(raw, self.cfg.v))
        except asyncio.IncompleteReadError:
            self._lost("Broker bağlantıyı kapattı")
        except MqttError as e:
            if self.bus:
                self.bus.log(self.source, f"Broker'dan bozuk paket: {e}", "error")
            self._lost(f"Bozuk paket: {e}")
        except OSError as e:
            self._lost(f"Bağlantı koptu: {e.strerror or e}")

    def _packet(self, raw: bytes, p: Packet) -> None:
        t, rtt = p.type, None
        x = self.pubs.get(p.pid)
        if x and t in (K.PUBACK, K.PUBREC, K.PUBCOMP):
            rtt = round((time.monotonic() - x.t0) * 1000, 1)
        if t == K.PINGRESP and self.ping_t:
            rtt, self.ping_t = round((time.monotonic() - self.ping_t) * 1000, 1), None
            self.rtt = rtt
        self._log_rx(raw, p, rtt)
        if t == K.PUBLISH:
            a = p.props.get("topic_alias")
            if a:
                if p.topic:
                    self.alias[a] = p.topic
                else:
                    p.topic = self.alias.get(a, "")
            new = True
            if p.qos == 2:
                new = p.pid not in self.inq2
                self.inq2.add(p.pid)
            self.n["dup_in"] += p.dup
            if new:
                self.n["pub_in"] += 1
                if self.on_message:
                    try:
                        self.on_message(p)
                    except Exception as e:  # noqa: BLE001 - uygulama hatası bağlantıyı düşürmemeli
                        logging.getLogger(__name__).exception("mesaj işlenemedi")
                        if self.bus:
                            self.bus.log(self.source, f"{p.topic} mesajı işlenemedi: {e}", "error")
            if p.qos and self.connected:
                self.send(Packet(K.PUBACK if p.qos == 1 else K.PUBREC, pid=p.pid))
        elif t == K.PUBREL:
            self.inq2.discard(p.pid)
            self.send(Packet(K.PUBCOMP, pid=p.pid))
        elif t == K.PUBACK or t == K.PUBCOMP:
            if x and x.state == ("puback" if t == K.PUBACK else "pubcomp"):
                self._done(p, x)
        elif t == K.PUBREC:
            if x and p.code >= 0x80:
                self._done(p, x)
                return
            if x:
                x.state = "pubcomp"
                if x.step:
                    x.step("PUBREC alındı, PUBREL gönderildi")
            self.send(Packet(K.PUBREL, pid=p.pid))
        elif t in (K.SUBACK, K.UNSUBACK):
            f = self.waits.pop(p.pid, None)
            if f and not f.done():
                f.set_result(p)
        elif t == K.DISCONNECT:
            self.why = f"Broker kapattı: {K.reason_text(p.code)}"

    def _done(self, p: Packet, x: Pub) -> None:
        del self.pubs[p.pid]
        self._room.set()
        if x.step:
            x.step(f"{p.name} alındı" + (f": {K.reason_text(p.code)}" if p.code else ""))
        if not x.done.done():
            x.done.set_result(p)

    async def _pinger(self) -> None:
        ka = self.keepalive
        while ka:
            idle = time.monotonic() - self.last_tx
            wait = max(0.05, ka * 0.8 - idle) if not self.ping_t else max(0.05, ka - (time.monotonic() - self.ping_t))
            await asyncio.sleep(wait)
            now = time.monotonic()
            if self.frozen:
                continue
            if self.ping_t and now - self.ping_t >= ka:
                self.why = f"Broker PINGREQ'e {ka} s yanıt vermedi"
                self.wr.transport.abort()
                self._lost(self.why)
                return
            if not self.ping_t and now - self.last_tx >= ka * 0.8 - 0.05:
                self.ping_t = now
                self.send(Packet(K.PINGREQ))

    def ping(self) -> None:
        self.ping_t = self.ping_t or time.monotonic()
        self.send(Packet(K.PINGREQ))

    async def ping_wait(self) -> None:
        """PINGRESP gelene kadar bekler; önceki bütün mesajlar sırayla işlenmiş olur."""
        self.ping()
        async with asyncio.timeout(self.cfg.ack_timeout):
            while self.ping_t and self.connected:
                await asyncio.sleep(0.002)

    # ------------------------------------------------------------ işlemler
    async def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False, props: dict | None = None, step: Callable[[str], None] | None = None, timeout: float | None = None) -> Packet | None:
        """Yayınlar; QoS 1/2'de akış bitene kadar bekler. Son onay paketini döndürür."""
        check_topic(topic)
        if qos not in (0, 1, 2):
            raise ValueError("QoS 0, 1 ya da 2 olmalı")
        if not self.connected:
            raise ConnectionError("Broker'a bağlı değil")
        if qos > self.server_props.get("maximum_qos", 2):
            raise ValueError(f"Broker en çok QoS {self.server_props['maximum_qos']} destekliyor")
        if retain and not self.server_props.get("retain_available", 1):
            raise ValueError("Broker mesaj saklamayı desteklemiyor")
        p = Packet(K.PUBLISH, topic=topic, payload=payload, qos=qos, retain=retain, props=props or {} if self.cfg.v >= 5 else {})
        if qos == 0:
            self.send(p)
            self.n["pub_out"] += 1
            if step:
                step("PUBLISH gönderildi; QoS 0 olduğu için onay beklenmez")
            return None
        while len(self.pubs) >= self.server_props.get("receive_maximum", 65535):
            self._room.clear()
            await self._room.wait()
            if not self.connected:
                raise ConnectionError(self.why or "Bağlantı koptu")
        p.pid = self.pid()
        x = Pub(p, asyncio.get_running_loop().create_future(), time.monotonic(), "puback" if qos == 1 else "pubrec", step)
        self.pubs[p.pid] = x
        try:
            self.send(p)
        except (ValueError, ConnectionError):
            self.pubs.pop(p.pid, None)
            raise
        self.n["pub_out"] += 1
        if step:
            step(f"PUBLISH gönderildi (#{p.pid})")
        x.done.add_done_callback(lambda f: f.cancelled() or f.exception())  # bekleyen kalmazsa uyarı basmasın
        return await asyncio.wait_for(asyncio.shield(x.done), timeout)

    async def _ask(self, p: Packet) -> Packet:
        p.pid = self.pid()
        f = self.waits[p.pid] = asyncio.get_running_loop().create_future()
        self.send(p)
        try:
            async with asyncio.timeout(self.cfg.ack_timeout):
                return await f
        except TimeoutError:
            self.waits.pop(p.pid, None)
            raise ConnectionError(f"{p.name} yanıtı {self.cfg.ack_timeout:g} s içinde gelmedi") from None

    async def subscribe(self, subs: list[SubOpt], props: dict | None = None) -> list[int]:
        for s in subs:
            check_filter(s.filter)
        return (await self._ask(Packet(K.SUBSCRIBE, subs=subs, props=props or {} if self.cfg.v >= 5 else {}))).codes

    async def unsubscribe(self, filters: list[str]) -> list[int]:
        return (await self._ask(Packet(K.UNSUBSCRIBE, filters=filters))).codes
