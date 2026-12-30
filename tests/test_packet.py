import asyncio

import pytest

from mqtttester.protocol import packet as K
from mqtttester.protocol.dissect import dissect, mask_password, show
from mqtttester.protocol.packet import MqttError, Packet, SubOpt, Will, decode, encode, varint


def rt(p, v):
    raw = encode(p, v)
    q = decode(raw, v)
    assert encode(q, v) == raw
    return q


def test_known_bytes():
    # standarttan elle hesaplanmış örnekler
    assert encode(Packet(K.PUBLISH, topic="a/b", payload=b"hi"), 4) == bytes.fromhex("30 07 00 03 61 2F 62 68 69")
    assert encode(Packet(K.PUBLISH, topic="a/b", payload=b"hi", qos=1, pid=10, retain=True), 5) == bytes.fromhex("33 0A 00 03 61 2F 62 00 0A 00 68 69")
    assert encode(Packet(K.CONNECT, cid="x", keepalive=60), 4) == bytes.fromhex("10 0D 00 04 4D 51 54 54 04 02 00 3C 00 01 78")
    assert encode(Packet(K.PINGREQ), 4) == b"\xC0\0" and encode(Packet(K.DISCONNECT), 5) == b"\xE0\0"
    assert encode(Packet(K.SUBSCRIBE, pid=1, subs=[SubOpt("#", 1)]), 4) == bytes.fromhex("82 06 00 01 00 01 23 01")
    assert encode(Packet(K.PUBREL, pid=2), 4) == bytes.fromhex("62 02 00 02")


def test_varint_limits():
    for n, h in ((0, "00"), (127, "7F"), (128, "80 01"), (16383, "FF 7F"), (16384, "80 80 01"), (268435455, "FF FF FF 7F")):
        assert varint(n) == bytes.fromhex(h)
    with pytest.raises(ValueError):
        varint(268435456)


@pytest.mark.parametrize("v", [4, 5])
def test_roundtrip(v):
    five = v == 5
    w = Will("t/durum", b"offline", 1, True, {"will_delay": 5} if five else {})
    c = rt(Packet(K.CONNECT, v=v, cid="çağrı", clean=False, keepalive=30, user="u", password=b"p", will=w, props={"session_expiry": 100, "user_property": [("a", "b"), ("a", "c")]} if five else {}), v)
    assert c.will == w and c.password == b"p" and not c.clean and c.v == v
    p = rt(Packet(K.PUBLISH, topic="ş/ı", payload="değer".encode(), qos=2, pid=65535, dup=True, props={"message_expiry": 9, "correlation_data": b"\0\1", "subscription_id": [1, 300]} if five else {}), v)
    assert p.dup and p.qos == 2 and p.payload.decode() == "değer"
    assert rt(Packet(K.SUBSCRIBE, pid=3, subs=[SubOpt("a/+", 2, five, five, 2 if five else 0), SubOpt("b", 0)]), v).subs[0].qos == 2
    assert rt(Packet(K.UNSUBSCRIBE, pid=3, filters=["a", "b"]), v).filters == ["a", "b"]
    assert rt(Packet(K.SUBACK, pid=3, codes=[1, 0x80]), v).codes == [1, 0x80]
    assert rt(Packet(K.UNSUBACK, pid=3, codes=[0x11] if five else []), v).pid == 3
    for t in (K.PUBACK, K.PUBREC, K.PUBREL, K.PUBCOMP):
        assert rt(Packet(t, pid=7, code=0x92 if five else 0, props={"reason_string": "x"} if five else {}), v).pid == 7
    assert rt(Packet(K.CONNACK, sp=True, code=0, props={"receive_maximum": 5} if five else {}), v).sp


@pytest.mark.parametrize("h,v,why", [
    ("36 03 00 01 61", 4, "QoS 3"), ("38 03 00 01 61", 4, "DUP"), ("60 02 00 01", 4, "bayrak"), ("82 02 00 01", 4, "en az bir"), ("40 02 00 00", 4, "0 olamaz"),
    ("30 05 00 09 61 62 63", 4, "erken bitti"), ("30 04 00 02 FF FE", 4, "UTF-8"), ("30 03 00 01 00", 4, "karakteri yasak"), ("C0 01 00", 4, "fazla"), ("00 00", 4, "türü 0"), ("F0 00", 4, "AUTH"),
    ("10 0D 00 04 4D 51 54 54 03 02 00 3C 00 01 78", 4, "Desteklenmeyen"), ("10 0D 00 04 4D 51 54 54 04 03 00 3C 00 01 78", 4, "ayrılmış"),
    ("30 06 00 01 61 02 99 00", 5, "Bilinmeyen özellik"), ("30 07 00 01 61 03 23 00 00", 5, "geçersiz değer"), ("30 09 00 01 61 05 11 00 00 00 01", 5, "kullanılamaz"),
    ("30 08 00 01 61 04 01 01 01 01", 5, "birden çok"), ("30 80 80 80 80 01", 4, "4 bayt"),
])
def test_malformed(h, v, why):
    with pytest.raises(MqttError, match=why):
        decode(bytes.fromhex(h), v)


def test_random_bytes_never_crash():
    import random
    rnd = random.Random(1)
    for _ in range(20000):
        n = rnd.randrange(0, 40)
        raw = bytes([rnd.randrange(16, 256), n]) + rnd.randbytes(n)
        for v in (4, 5):
            try:
                encode(decode(raw, v), v)
            except MqttError:
                pass
        dissect(raw)


async def test_read_packet_limits():
    r = asyncio.StreamReader()
    r.feed_data(bytes.fromhex("30 07 00 03 61 2F 62 68 69 C0 00"))
    assert len(await K.read_packet(r)) == 9 and await K.read_packet(r) == b"\xC0\0"
    r.feed_data(bytes.fromhex("30 FF FF 7F"))
    with pytest.raises(MqttError) as e:
        await K.read_packet(r, 1000)
    assert e.value.code == 0x95


def test_dissect_covers_every_byte_and_masks():
    p = Packet(K.CONNECT, v=5, cid="x", user="ali", password=b"gizli", will=Will("w", b"son", 1, True, {"will_delay": 3}), props={"session_expiry": 10})
    raw = encode(p, 5)
    d = dissect(raw + encode(Packet(K.PUBLISH, topic="a", payload=b"1", props={"content_type": "json"}), 5))
    assert not d["error"] and "PUBLISH" in d["summary"] and d["v"] == 5
    seen = sorted(i for f in d["fields"] for i in range(f["off"], f["off"] + f["len"]))
    assert seen == list(range(len(raw) + 14))
    assert "gizli" not in str(d)
    m = mask_password(raw, p)
    assert b"gizli" not in m and len(m) == len(raw) and decode(m, 5).user == "ali"
    assert dissect(b"")["error"] and dissect(b"\x30")["error"]


def test_show():
    assert show("ağ".encode()) == "ağ" and show(b"\xff\x01").startswith("hex FF 01") and show(b"\x01").startswith("hex")
    assert show(("a" * 399 + "ğ").encode()).startswith("aaa")
