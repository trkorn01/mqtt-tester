"""MQTT 3.1.1 ve 5.0 kontrol paketleri: kodlama, çözme ve alan alan iz."""
from __future__ import annotations

import asyncio
import struct
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

CONNECT, CONNACK, PUBLISH, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT, AUTH = range(1, 16)
NAMES = {CONNECT: "CONNECT", CONNACK: "CONNACK", PUBLISH: "PUBLISH", PUBACK: "PUBACK", PUBREC: "PUBREC", PUBREL: "PUBREL", PUBCOMP: "PUBCOMP", SUBSCRIBE: "SUBSCRIBE",
         SUBACK: "SUBACK", UNSUBSCRIBE: "UNSUBSCRIBE", UNSUBACK: "UNSUBACK", PINGREQ: "PINGREQ", PINGRESP: "PINGRESP", DISCONNECT: "DISCONNECT", AUTH: "AUTH"}
TR = {CONNECT: "Bağlanma isteği", CONNACK: "Bağlanma yanıtı", PUBLISH: "Mesaj yayını", PUBACK: "Alındı (QoS 1)", PUBREC: "Teslim aldım (QoS 2, 1/3)", PUBREL: "Serbest bırak (QoS 2, 2/3)",
      PUBCOMP: "Tamamlandı (QoS 2, 3/3)", SUBSCRIBE: "Abone ol", SUBACK: "Abonelik yanıtı", UNSUBSCRIBE: "Abonelikten çık", UNSUBACK: "Abonelik sonu yanıtı",
      PINGREQ: "Orada mısın?", PINGRESP: "Buradayım", DISCONNECT: "Hoşça kal", AUTH: "Ek kimlik doğrulama"}

# kimlik: (ad, Türkçe açıklama, tür, izinli paketler). "W" = vasiyet özellikleri
_ACKS = (PUBACK, PUBREC, PUBREL, PUBCOMP)
_REASON = (CONNACK, *_ACKS, SUBACK, UNSUBACK, DISCONNECT, AUTH)
PROPS: dict[int, tuple[str, str, str, tuple]] = {
    0x01: ("payload_format", "Yük biçimi (1 = UTF-8 metin)", "byte", (PUBLISH, "W")),
    0x02: ("message_expiry", "Mesaj ömrü (s)", "u32", (PUBLISH, "W")),
    0x03: ("content_type", "İçerik türü", "str", (PUBLISH, "W")),
    0x08: ("response_topic", "Yanıt konusu", "str", (PUBLISH, "W")),
    0x09: ("correlation_data", "Eşleştirme verisi", "bin", (PUBLISH, "W")),
    0x0B: ("subscription_id", "Abonelik kimliği", "var", (PUBLISH, SUBSCRIBE)),
    0x11: ("session_expiry", "Oturum ömrü (s)", "u32", (CONNECT, CONNACK, DISCONNECT)),
    0x12: ("assigned_client_id", "Atanan istemci kimliği", "str", (CONNACK,)),
    0x13: ("server_keep_alive", "Broker'ın istediği canlı tutma (s)", "u16", (CONNACK,)),
    0x15: ("auth_method", "Kimlik doğrulama yöntemi", "str", (CONNECT, CONNACK, AUTH)),
    0x16: ("auth_data", "Kimlik doğrulama verisi", "bin", (CONNECT, CONNACK, AUTH)),
    0x17: ("request_problem_info", "Hata ayrıntısı iste", "byte", (CONNECT,)),
    0x18: ("will_delay", "Vasiyet gecikmesi (s)", "u32", ("W",)),
    0x19: ("request_response_info", "Yanıt bilgisi iste", "byte", (CONNECT,)),
    0x1A: ("response_info", "Yanıt bilgisi", "str", (CONNACK,)),
    0x1C: ("server_reference", "Başka sunucu", "str", (CONNACK, DISCONNECT)),
    0x1F: ("reason_string", "Neden açıklaması", "str", _REASON),
    0x21: ("receive_maximum", "Aynı anda onaysız mesaj sınırı", "u16", (CONNECT, CONNACK)),
    0x22: ("topic_alias_maximum", "Konu takma adı sınırı", "u16", (CONNECT, CONNACK)),
    0x23: ("topic_alias", "Konu takma adı", "u16", (PUBLISH,)),
    0x24: ("maximum_qos", "En yüksek QoS", "byte", (CONNACK,)),
    0x25: ("retain_available", "Saklama destekleniyor", "byte", (CONNACK,)),
    0x26: ("user_property", "Kullanıcı özelliği", "pair", (CONNECT, "W", CONNACK, PUBLISH, *_ACKS, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, DISCONNECT, AUTH)),
    0x27: ("maximum_packet_size", "En büyük paket (bayt)", "u32", (CONNECT, CONNACK)),
    0x28: ("wildcard_available", "Joker abonelik destekleniyor", "byte", (CONNACK,)),
    0x29: ("subscription_id_available", "Abonelik kimliği destekleniyor", "byte", (CONNACK,)),
    0x2A: ("shared_available", "Ortak abonelik destekleniyor", "byte", (CONNACK,)),
}
PROP_ID = {d[0]: i for i, d in PROPS.items()}
_FLAG_PROPS = {0x01, 0x17, 0x19, 0x24, 0x25, 0x28, 0x29, 0x2A}  # yalnız 0 ya da 1
_NONZERO = {0x21, 0x23, 0x27, 0x0B}

REASONS: dict[int, tuple[str, str]] = {
    0x00: ("Success", "Başarılı"), 0x01: ("Granted QoS 1", "QoS 1 verildi"), 0x02: ("Granted QoS 2", "QoS 2 verildi"), 0x04: ("Disconnect with Will Message", "Ayrılıyorum, vasiyetimi yine de yayınla"),
    0x10: ("No matching subscribers", "Kabul edildi, ama abone yok"), 0x11: ("No subscription existed", "Böyle bir abonelik yoktu"), 0x18: ("Continue authentication", "Kimlik doğrulama sürüyor"),
    0x19: ("Re-authenticate", "Yeniden kimlik doğrula"), 0x80: ("Unspecified error", "Belirtilmemiş hata"), 0x81: ("Malformed Packet", "Bozuk paket"), 0x82: ("Protocol Error", "Protokol hatası"),
    0x83: ("Implementation specific error", "Uygulamaya özel hata"), 0x84: ("Unsupported Protocol Version", "Protokol sürümü desteklenmiyor"), 0x85: ("Client Identifier not valid", "İstemci kimliği geçersiz"),
    0x86: ("Bad User Name or Password", "Kullanıcı adı ya da parola yanlış"), 0x87: ("Not authorized", "Yetki yok"), 0x88: ("Server unavailable", "Broker hizmet veremiyor"), 0x89: ("Server busy", "Broker meşgul"),
    0x8A: ("Banned", "Engellendi"), 0x8B: ("Server shutting down", "Broker kapanıyor"), 0x8C: ("Bad authentication method", "Kimlik doğrulama yöntemi desteklenmiyor"), 0x8D: ("Keep Alive timeout", "Canlı tutma süresi doldu"),
    0x8E: ("Session taken over", "Aynı kimlikle başka bağlantı açıldı"), 0x8F: ("Topic Filter invalid", "Konu filtresi geçersiz"), 0x90: ("Topic Name invalid", "Konu adı geçersiz"), 0x91: ("Packet Identifier in use", "Paket numarası kullanımda"),
    0x92: ("Packet Identifier not found", "Paket numarası bulunamadı"), 0x93: ("Receive Maximum exceeded", "Onaysız mesaj sınırı aşıldı"), 0x94: ("Topic Alias invalid", "Konu takma adı geçersiz"), 0x95: ("Packet too large", "Paket çok büyük"),
    0x96: ("Message rate too high", "Mesaj hızı çok yüksek"), 0x97: ("Quota exceeded", "Kota aşıldı"), 0x98: ("Administrative action", "Yönetici kapattı"), 0x99: ("Payload format invalid", "Yük biçimi geçersiz"),
    0x9A: ("Retain not supported", "Saklama desteklenmiyor"), 0x9B: ("QoS not supported", "QoS desteklenmiyor"), 0x9C: ("Use another server", "Başka sunucu kullanın"), 0x9D: ("Server moved", "Sunucu taşındı"),
    0x9E: ("Shared Subscriptions not supported", "Ortak abonelik desteklenmiyor"), 0x9F: ("Connection rate exceeded", "Bağlanma hızı aşıldı"), 0xA0: ("Maximum connect time", "En uzun bağlantı süresi doldu"),
    0xA1: ("Subscription Identifiers not supported", "Abonelik kimliği desteklenmiyor"), 0xA2: ("Wildcard Subscriptions not supported", "Joker abonelik desteklenmiyor"),
}
# 3.1.1 CONNACK dönüş kodları
V4_CODES = {0: "Kabul edildi", 1: "Protokol sürümü desteklenmiyor", 2: "İstemci kimliği reddedildi", 3: "Broker hizmet veremiyor", 4: "Kullanıcı adı ya da parola yanlış", 5: "Yetki yok"}
V5_TO_V4 = {0x84: 1, 0x85: 2, 0x88: 3, 0x89: 3, 0x86: 4, 0x87: 5}
VERSIONS = {4: "3.1.1", 5: "5.0"}


class MqttError(ValueError):
    """Karşı tarafın paketi kurala uymuyor; code = MQTT 5 neden kodu."""

    def __init__(self, msg: str, code: int = 0x81) -> None:
        super().__init__(msg)
        self.code = code


@dataclass
class Will:
    topic: str
    payload: bytes = b""
    qos: int = 0
    retain: bool = False
    props: dict = field(default_factory=dict)


@dataclass
class SubOpt:
    filter: str
    qos: int = 0
    no_local: bool = False
    rap: bool = False
    rh: int = 0

    def byte(self, v: int) -> int:
        return self.qos | (self.no_local << 2 | self.rap << 3 | self.rh << 4 if v >= 5 else 0)


@dataclass
class Packet:
    type: int
    pid: int = 0
    code: int = 0
    props: dict = field(default_factory=dict)
    # PUBLISH
    topic: str = ""
    payload: bytes = b""
    qos: int = 0
    dup: bool = False
    retain: bool = False
    # CONNECT
    v: int = 4
    cid: str = ""
    clean: bool = True
    keepalive: int = 0
    user: str | None = None
    password: bytes | None = None
    will: Will | None = None
    # CONNACK
    sp: bool = False
    # SUBSCRIBE / UNSUBSCRIBE / SUBACK / UNSUBACK
    subs: list[SubOpt] = field(default_factory=list)
    filters: list[str] = field(default_factory=list)
    codes: list[int] = field(default_factory=list)

    @property
    def name(self) -> str:
        return NAMES[self.type]


def reason_text(code: int, v: int = 5, t: int = 0) -> str:
    if v < 5 and t == CONNACK:
        return V4_CODES.get(code, f"Bilinmeyen kod {code}")
    if t == SUBACK and code < 3:
        return f"QoS {code} verildi"
    if t == DISCONNECT and code == 0:
        return "Olağan kapanış"
    return REASONS.get(code, ("", f"Bilinmeyen kod 0x{code:02X}"))[1]


# ------------------------------------------------------------------ kodlama
def varint(n: int) -> bytes:
    if not 0 <= n <= 268_435_455:
        raise ValueError("Değişken uzunluklu sayı sınırı aşıldı")
    out = bytearray()
    while True:
        n, b = n >> 7, n & 127
        out.append(b | (128 if n else 0))
        if not n:
            return bytes(out)


def _bin(b: bytes) -> bytes:
    if len(b) > 65535:
        raise ValueError("Alan 65535 bayttan uzun olamaz")
    return struct.pack(">H", len(b)) + b


def _str(s: str) -> bytes:
    return _bin(s.encode("utf-8"))


def _props(d: dict) -> bytes:
    out = bytearray()
    for name, val in d.items():
        i = PROP_ID[name]
        kind = PROPS[i][2]
        many = val if kind == "pair" or (name == "subscription_id" and isinstance(val, (list, tuple))) else [val]
        for x in many:
            out.append(i)
            if kind == "byte":
                out.append(int(x))
            elif kind == "u16":
                out += struct.pack(">H", x)
            elif kind == "u32":
                out += struct.pack(">I", x)
            elif kind == "var":
                out += varint(x)
            elif kind == "str":
                out += _str(x)
            elif kind == "bin":
                out += _bin(x)
            else:
                out += _str(x[0]) + _str(x[1])
    return varint(len(out)) + bytes(out)


def encode(p: Packet, v: int) -> bytes:
    t, flags, b = p.type, 0, bytearray()
    v5 = v >= 5
    if t == CONNECT:
        w = p.will
        cf = p.clean << 1 | (4 | w.qos << 3 | w.retain << 5 if w else 0) | (p.password is not None) << 6 | (p.user is not None) << 7
        b += _str("MQTT") + bytes([v, cf]) + struct.pack(">H", p.keepalive)
        if v5:
            b += _props(p.props)
        b += _str(p.cid)
        if w:
            b += (_props(w.props) if v5 else b"") + _str(w.topic) + _bin(w.payload)
        if p.user is not None:
            b += _str(p.user)
        if p.password is not None:
            b += _bin(p.password)
    elif t == CONNACK:
        b += bytes([p.sp, p.code]) + (_props(p.props) if v5 else b"")
    elif t == PUBLISH:
        flags = p.dup << 3 | p.qos << 1 | p.retain
        b += _str(p.topic) + (struct.pack(">H", p.pid) if p.qos else b"") + (_props(p.props) if v5 else b"") + p.payload
    elif t in _ACKS:
        flags = 2 if t == PUBREL else 0
        b += struct.pack(">H", p.pid)
        if v5 and (p.code or p.props):
            b.append(p.code)
            if p.props:
                b += _props(p.props)
    elif t in (SUBSCRIBE, UNSUBSCRIBE):
        flags = 2
        b += struct.pack(">H", p.pid) + (_props(p.props) if v5 else b"")
        for s in p.subs:
            b += _str(s.filter) + bytes([s.byte(v)])
        for f in p.filters:
            b += _str(f)
    elif t in (SUBACK, UNSUBACK):
        b += struct.pack(">H", p.pid) + (_props(p.props) if v5 else b"")
        if t == SUBACK or v5:
            b += bytes(p.codes)
    elif t in (DISCONNECT, AUTH) and v5 and (p.code or p.props):
        b.append(p.code)
        if p.props:
            b += _props(p.props)
    return bytes([t << 4 | flags]) + varint(len(b)) + bytes(b)


# ------------------------------------------------------------------ çözme
Trace = Callable[[str, str, int, int, Any], None]


class _Reader:
    """Gövdeyi okur; trace verilirse her alanı (grup, ad, konum, uzunluk, değer) bildirir."""

    def __init__(self, raw: bytes, pos: int, end: int, trace: Trace | None) -> None:
        self.raw, self.pos, self.end, self.trace, self.grp = raw, pos, end, trace, "Değişken başlık"

    def left(self) -> int:
        return self.end - self.pos

    def take(self, n: int, name: str, conv=None):
        if self.left() < n:
            raise MqttError(f"Paket erken bitti: {name} için {n} bayt gerekli, {self.left()} bayt var")
        b = self.raw[self.pos:self.pos + n]
        val = conv(b) if conv else b
        self.note(name, self.pos, n, val)
        self.pos += n
        return val

    def note(self, name: str, off: int, n: int, val) -> None:
        if self.trace:
            self.trace(self.grp, name, off, n, val)

    def u8(self, name: str) -> int:
        return self.take(1, name, lambda b: b[0])

    def u16(self, name: str) -> int:
        return self.take(2, name, lambda b: struct.unpack(">H", b)[0])

    def u32(self, name: str) -> int:
        return self.take(4, name, lambda b: struct.unpack(">I", b)[0])

    def var(self, name: str) -> int:
        n, start = 0, self.pos
        for i in range(4):
            if self.pos >= self.end:
                raise MqttError(f"Paket erken bitti: {name}")
            b = self.raw[self.pos]
            self.pos += 1
            n |= (b & 127) << 7 * i
            if not b & 128:
                if i and not b:
                    raise MqttError(f"{name}: uzunluk gereksiz bayt içeriyor")
                self.note(name, start, self.pos - start, n)
                return n
        raise MqttError(f"{name}: uzunluk alanı 4 baytı aşıyor")

    def bin(self, name: str) -> bytes:
        n = self.u16(f"{name}: uzunluk")
        return self.take(n, name)

    def str(self, name: str) -> str:
        n = self.u16(f"{name}: uzunluk")

        def conv(b: bytes) -> str:
            try:
                s = b.decode("utf-8")
            except UnicodeDecodeError:
                raise MqttError(f"{name}: geçerli UTF-8 değil") from None
            if "\0" in s:
                raise MqttError(f"{name}: U+0000 karakteri yasak")
            return s
        return self.take(n, name, conv)

    def props(self, where) -> dict:
        grp, self.grp = self.grp, "Özellik"
        n = self.var("Özellikler uzunluğu")
        if n > self.left():
            raise MqttError("Özellikler uzunluğu paketi aşıyor")
        stop, out = self.pos + n, {}
        end, self.end = self.end, stop
        while self.pos < stop:
            i = self.raw[self.pos]
            if i not in PROPS:
                raise MqttError(f"Bilinmeyen özellik 0x{i:02X}")
            name, tr, kind, allowed = PROPS[i]
            self.u8(f"Özellik 0x{i:02X}")
            if where not in allowed:
                raise MqttError(f"{tr} özelliği bu pakette kullanılamaz", 0x82)
            if kind == "pair":
                out.setdefault(name, []).append((self.str(tr + " adı"), self.str(tr + " değeri")))
                continue
            val = {"byte": self.u8, "u16": self.u16, "u32": self.u32, "var": self.var, "str": self.str, "bin": self.bin}[kind](tr)
            if (i in _FLAG_PROPS and val > 1) or (i in _NONZERO and val == 0):
                raise MqttError(f"{tr}: geçersiz değer {val}", 0x94 if i == 0x23 else 0x82)
            if name == "subscription_id" and where == PUBLISH:
                out.setdefault(name, []).append(val)
            elif name in out:
                raise MqttError(f"{tr} birden çok kez verilmiş", 0x82)
            else:
                out[name] = val
        self.end, self.grp = end, grp
        return out

    def rest(self, name: str) -> bytes:
        return self.take(self.left(), name)


def decode(raw: bytes, v: int = 4, trace: Trace | None = None) -> Packet:
    """Tam bir paketi çözer. CONNECT kendi sürümünü taşır; ötekilerde v bağlantıdan gelir."""
    r = _Reader(raw, 0, len(raw), trace)
    r.grp = "Sabit başlık"
    h = r.take(1, "Paket türü ve bayraklar", lambda b: b[0])
    t, fl = h >> 4, h & 15
    if t == 0:
        raise MqttError("Paket türü 0 yasak")
    n = r.var("Kalan uzunluk")
    if n != r.left():
        raise MqttError(f"Kalan uzunluk {n} diyor, pakette {r.left()} bayt var")
    if t != PUBLISH and fl != (2 if t in (PUBREL, SUBSCRIBE, UNSUBSCRIBE) else 0):
        raise MqttError(f"{NAMES[t]}: bayraklar geçersiz ({fl:04b})")
    r.grp = "Değişken başlık"
    p, v5 = Packet(t, v=v), v >= 5

    if t == CONNECT:
        name = r.str("Protokol adı")
        p.v = r.u8("Protokol sürümü")
        if name != "MQTT" or p.v not in VERSIONS:
            raise MqttError(f"Desteklenmeyen protokol: {name} sürüm {p.v}", 0x84)
        v5 = p.v >= 5
        cf = r.u8("Bağlantı bayrakları")
        if cf & 1:
            raise MqttError("CONNECT ayrılmış biti 0 olmalı")
        p.clean = bool(cf & 2)
        has_will, wq, wr, has_pw, has_user = cf & 4, cf >> 3 & 3, bool(cf & 32), cf & 64, cf & 128
        if wq == 3 or (not has_will and (wq or wr)):
            raise MqttError("Vasiyet bayrakları geçersiz")
        if has_pw and not has_user and not v5:
            raise MqttError("3.1.1'de kullanıcı adı olmadan parola gönderilemez")
        p.keepalive = r.u16("Canlı tutma (s)")
        if v5:
            p.props = r.props(CONNECT)
        r.grp = "Yük"
        p.cid = r.str("İstemci kimliği")
        if has_will:
            wp = r.props("W") if v5 else {}
            p.will = Will(r.str("Vasiyet konusu"), r.bin("Vasiyet mesajı"), wq, wr, wp)
        if has_user:
            p.user = r.str("Kullanıcı adı")
        if has_pw:
            p.password = r.bin("Parola")
    elif t == CONNACK:
        a = r.u8("Oturum bulundu mu")
        if a > 1:
            raise MqttError("CONNACK bayrakları geçersiz")
        p.sp, p.code = bool(a), r.u8("Dönüş kodu" if not v5 else "Neden kodu")
        if v5:
            p.props = r.props(CONNACK)
    elif t == PUBLISH:
        p.dup, p.qos, p.retain = bool(fl & 8), fl >> 1 & 3, bool(fl & 1)
        if p.qos == 3:
            raise MqttError("QoS 3 diye bir düzey yok")
        if p.dup and not p.qos:
            raise MqttError("QoS 0 mesajda DUP olamaz")
        p.topic = r.str("Konu")
        if p.qos:
            p.pid = r.u16("Paket numarası")
        if v5:
            p.props = r.props(PUBLISH)
        r.grp = "Yük"
        p.payload = r.rest("Mesaj")
    elif t in _ACKS:
        p.pid = r.u16("Paket numarası")
        if v5 and r.left():
            p.code = r.u8("Neden kodu")
            if r.left():
                p.props = r.props(t)
    elif t in (SUBSCRIBE, UNSUBSCRIBE, SUBACK, UNSUBACK):
        p.pid = r.u16("Paket numarası")
        if v5:
            p.props = r.props(t)
        r.grp = "Yük"
        if t in (SUBACK, UNSUBACK):
            while r.left() and (t == SUBACK or v5):
                p.codes.append(r.u8(f"{len(p.codes) + 1}. filtrenin sonucu"))
        else:
            if not r.left():
                raise MqttError(f"{NAMES[t]} en az bir filtre içermeli", 0x82)
            while r.left():
                f = r.str("Konu filtresi")
                if t == UNSUBSCRIBE:
                    p.filters.append(f)
                    continue
                o = r.u8("Abonelik seçenekleri")
                if o & 3 == 3 or (o & 0xFC and not v5) or o & 0xC0 or o >> 4 & 3 == 3:
                    raise MqttError("Abonelik seçenekleri geçersiz")
                p.subs.append(SubOpt(f, o & 3, bool(o & 4), bool(o & 8), o >> 4 & 3))
    elif t in (DISCONNECT, AUTH):
        if t == AUTH and not v5:
            raise MqttError("AUTH yalnız MQTT 5'te vardır")
        if v5 and r.left():
            p.code = r.u8("Neden kodu")
            if r.left():
                p.props = r.props(t)
    if p.type in (PUBACK, PUBREC, PUBREL, PUBCOMP, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK) or p.qos:
        if not p.pid:
            raise MqttError("Paket numarası 0 olamaz", 0x82)
    if r.left():
        raise MqttError(f"{NAMES[t]}: paketin sonunda {r.left()} fazla bayt var")
    return p


async def read_packet(rd: asyncio.StreamReader, max_size: int = 268_435_460) -> bytes:
    """Akıştan bir tam paketin ham baytlarını okur. Bağlantı kapanınca IncompleteReadError."""
    head = bytearray(await rd.readexactly(1))
    n = 0
    for i in range(4):
        b = (await rd.readexactly(1))[0]
        head.append(b)
        n |= (b & 127) << 7 * i
        if not b & 128:
            break
    else:
        raise MqttError("Kalan uzunluk 4 baytı aşıyor")
    if len(head) + n > max_size:
        raise MqttError(f"Paket çok büyük: {len(head) + n} bayt (sınır {max_size})", 0x95)
    return bytes(head) + (await rd.readexactly(n) if n else b"")
