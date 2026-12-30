"""Bağımsız istemci (Eclipse paho-mqtt) ile broker'ın uyumu."""
import asyncio
import threading

import pytest

mqtt = pytest.importorskip("paho.mqtt.client")
from conftest import until  # noqa: E402
from paho.mqtt.packettypes import PacketTypes  # noqa: E402
from paho.mqtt.properties import Properties  # noqa: E402
from paho.mqtt.subscribeoptions import SubscribeOptions  # noqa: E402

V = {4: mqtt.MQTTv311, 5: mqtt.MQTTv5}


class Peer:
    def __init__(self, port, cid, v, clean=True, will=None, expiry=0, user=None):
        kw = {} if v == 5 else {"clean_session": clean}
        self.v, self.port, self.got, self.acks, self.props, self.on, self.lost = v, port, [], {}, [], None, None
        self.c = c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=V[v], **kw)
        if will:
            c.will_set(*will)
        if user:
            c.username_pw_set(*user)
        c.on_connect = lambda c, u, f, r, p: setattr(self, "on", (f.session_present, r))
        c.on_message = lambda c, u, m: (self.got.append((m.topic, m.payload, m.qos, bool(m.retain))), self.props.append(m.properties if v == 5 else None))
        c.on_subscribe = lambda c, u, mid, rs, p: self.acks.__setitem__(mid, [r.value for r in rs])
        c.on_publish = lambda c, u, mid, r, p: self.acks.__setitem__(("p", mid), r.value if hasattr(r, "value") else r)
        c.on_disconnect = lambda c, u, f, r, p: setattr(self, "lost", r)
        self.args = {}
        if v == 5:
            pr = Properties(PacketTypes.CONNECT)
            pr.SessionExpiryInterval = expiry
            self.args = {"clean_start": clean, "properties": pr}

    async def up(self):
        await asyncio.to_thread(self.c.connect, "127.0.0.1", self.port, 30, **self.args)
        self.c.loop_start()
        await until(lambda: self.on is not None)
        return self

    async def sub(self, *a, **k):
        _, mid = self.c.subscribe(*a, **k)
        await until(lambda: mid in self.acks)
        return self.acks[mid]

    async def pub(self, *a, **k):
        i = self.c.publish(*a, **k)
        await until(lambda: ("p", i.mid) in self.acks)
        return self.acks[("p", i.mid)]

    async def down(self):
        self.c.disconnect()
        await asyncio.to_thread(self.c.loop_stop)


@pytest.mark.parametrize("v", [4, 5])
async def test_paho_qos_retain_wildcards(rig, v):
    a, b = await Peer(rig.b.port, "a", v).up(), await Peer(rig.b.port, "b", v).up()
    assert await b.sub([("ev/+/isi", 2), ("ev/#", 0)]) == [2, 0]
    for q in (0, 1, 2):
        await a.pub("ev/oda/isi", f"q{q}", q)
        await until(lambda: any(m[1] == f"q{q}".encode() and m[2] == q for m in b.got))
    big = bytes(range(256)) * 800
    await a.pub("ev/buyuk", big, 1, retain=True)
    await until(lambda: any(m[1] == big and not m[3] for m in b.got))
    c = await Peer(rig.b.port, "c", v).up()
    await c.sub("ev/buyuk", 1)
    await until(lambda: ("ev/buyuk", big, 1, True) in c.got)
    for p in (a, b, c):
        await p.down()


@pytest.mark.parametrize("v", [4, 5])
async def test_paho_persistent_session_and_burst(rig, v):
    p = await Peer(rig.b.port, "kalici", v, clean=False, expiry=100).up()
    assert p.on[0] is False
    await p.sub("k/#", 2)
    await p.down()
    await until(lambda: rig.b.sessions["kalici"].conn is None)
    a = await Peer(rig.b.port, "a", v).up()
    for i in range(300):
        a.c.publish("k/x", str(i), 1 + i % 2)
    await until(lambda: len(a.acks) == 300, 8)
    q = await Peer(rig.b.port, "kalici", v, clean=False, expiry=100).up()
    assert q.on[0] is True
    await until(lambda: len(q.got) == 300, 8)
    # sıra yalnız aynı QoS içinde güvencelidir: QoS 2, PUBREL gelince teslim edilir
    for k in (1, 2):
        assert [int(m[1]) for m in q.got if m[2] == k] == list(range(k - 1, 300, 2))
    for x in (a, q):
        await x.down()


@pytest.mark.parametrize("v", [4, 5])
async def test_paho_will_and_auth(rig, v):
    rig.b.set_user("ali", "gizli")
    rig.b.cfg.allow_anonymous = False
    s = await Peer(rig.b.port, "s", v, user=("ali", "gizli")).up()
    await s.sub("durum", 1)
    d = await Peer(rig.b.port, "d", v, will=("durum", b"offline", 1, True), user=("ali", "gizli")).up()
    d.c.loop_stop()
    d.c.socket().close()
    await until(lambda: ("durum", b"offline", 1, False) in s.got)
    bad = await Peer(rig.b.port, "kotu", v, user=("ali", "yanlis")).up()
    assert bad.on[1].is_failure
    bad.c.loop_stop()
    await s.down()


async def test_paho_v5_features(rig):
    a, b = await Peer(rig.b.port, "a", 5).up(), await Peer(rig.b.port, "b", 5).up()
    assert await a.sub("x", options=SubscribeOptions(qos=1, noLocal=True)) == [1]
    assert await a.pub("yok", b"", 1) == 0x10
    pr = Properties(PacketTypes.PUBLISH)
    pr.ResponseTopic, pr.CorrelationData, pr.ContentType, pr.MessageExpiryInterval, pr.UserProperty = "cevap", b"\x01\x02", "text/plain", 30, ("ad", "değer")
    await b.sub("x", 1)
    await a.pub("x", b"1", 1, properties=pr)
    await until(lambda: b.got)
    p = b.props[0]
    assert (p.ResponseTopic, p.CorrelationData, p.ContentType, p.UserProperty) == ("cevap", b"\x01\x02", "text/plain", [("ad", "değer")]) and 28 <= p.MessageExpiryInterval <= 30
    assert not a.got  # no local
    await a.sub("$share/g/is", 1)
    await b.sub("$share/g/is", 1)
    for i in range(10):
        await a.pub("is", str(i), 1)
    await until(lambda: len([m for m in a.got + b.got if m[0] == "is"]) == 10)
    assert {m[0] for m in a.got} & {m[0] for m in b.got} == {"is"}
    # aynı kimlik: eski bağlantı neden koduyla kapanır
    a2 = await Peer(rig.b.port, "a", 5).up()
    await until(lambda: a.lost is not None)
    assert a.lost.value == 0x8E
    for x in (a, a2, b):
        x.c.loop_stop()
    assert threading.active_count() < 30
