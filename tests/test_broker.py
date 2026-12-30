import asyncio

import pytest
from conftest import Rig, until

from mqtttester.broker import NEVER, Broker, BrokerCfg
from mqtttester.protocol import packet as K
from mqtttester.protocol.packet import Packet, SubOpt, Will


@pytest.mark.parametrize("v", [4, 5])
async def test_qos_flows_both_directions(rig, v):
    s, p = await rig.client("abone", v), await rig.client("yayinci", v)
    assert await s.sub("t/#", qos=2) == [2]
    p.pub("t/0", b"sifir")
    m = await s.recv(K.PUBLISH)
    assert (m.topic, m.payload, m.qos, m.retain) == ("t/0", b"sifir", 0, False)
    p.pub("t/1", b"bir", 1, 5)
    assert (await p.recv(K.PUBACK)).pid == 5
    m = await s.recv(K.PUBLISH)
    s.send(Packet(K.PUBACK, pid=m.pid))
    p.pub("t/2", b"iki", 2, 6)
    assert (await p.recv(K.PUBREC)).pid == 6
    p.send(Packet(K.PUBREL, pid=6))
    assert (await p.recv(K.PUBCOMP)).pid == 6
    m = await s.recv(K.PUBLISH)
    assert m.qos == 2
    s.send(Packet(K.PUBREC, pid=m.pid))
    assert (await s.recv(K.PUBREL)).pid == m.pid
    s.send(Packet(K.PUBCOMP, pid=m.pid))
    await until(lambda: not rig.b.sessions["abone"].inflight)
    assert [t["to"][0]["st"] for t in rig.b.traces] == ["gönderildi", "teslim", "teslim"]


async def test_qos_is_minimum_and_single_copy(rig):
    s, p = await rig.client("s"), await rig.client("p")
    await s.sub(SubOpt("a/b", 0), SubOpt("a/+", 1), SubOpt("#", 0))
    p.pub("a/b", qos=2, pid=1)
    assert (await s.recv(K.PUBLISH)).qos == 1
    await s.silent()


async def test_qos2_duplicate_is_not_redelivered(rig):
    s, p = await rig.client("s"), await rig.client("p")
    await s.sub("a")
    p.pub("a", b"1", 2, 9)
    await p.recv(K.PUBREC)
    p.pub("a", b"1", 2, 9, dup=True)
    await p.recv(K.PUBREC)
    await s.recv(K.PUBLISH)
    await s.silent()
    p.send(Packet(K.PUBREL, pid=9))
    await p.recv(K.PUBCOMP)
    p.pub("a", b"2", 2, 9)  # numara artık yeni bir mesaj için
    assert (await s.recv(K.PUBLISH)).payload == b"2"


async def test_retained(rig):
    p = await rig.client("p")
    p.pub("ev/isik", b"acik", retain=True)
    p.pub("ev/isi", b"21", retain=True)
    await until(lambda: {"ev/isik", "ev/isi"} <= set(rig.b.retained))
    s = await rig.client("s")
    await s.sub("ev/#")
    got = {(m.topic, m.payload, m.retain) for m in [await s.recv(K.PUBLISH), await s.recv(K.PUBLISH)]}
    assert got == {("ev/isik", b"acik", True), ("ev/isi", b"21", True)}
    p.pub("ev/isik", b"", retain=True)  # boş yük: saklananı sil, ama mesajı ilet
    m = await s.recv(K.PUBLISH)
    assert m.payload == b"" and not m.retain
    assert "ev/isik" not in rig.b.retained and "ev/isi" in rig.b.retained


async def test_will_on_abrupt_close_only(rig):
    s = await rig.client("s")
    await s.sub("d/#")
    w = Will("d/a", b"offline", 0, True)
    a = await rig.client("a", will=w)
    a.send(Packet(K.DISCONNECT))
    await a.closed()
    await s.silent()
    a = await rig.client("a", will=w)
    a.drop()
    assert (await s.recv(K.PUBLISH)).payload == b"offline"
    assert rig.b.retained["d/a"].payload == b"offline"


async def test_will_on_keepalive_timeout(rig):
    s = await rig.client("s", 5)
    await s.sub("d")
    a = await rig.client("a", 5, keepalive=1, will=Will("d", b"dustu"))
    t = asyncio.get_running_loop().time()
    assert (await s.recv(K.PUBLISH, 3)).payload == b"dustu"
    assert 1.3 < asyncio.get_running_loop().time() - t < 2.2
    assert (await a.recv(K.DISCONNECT)).code == 0x8D


async def test_v5_will_delay_cancelled_on_return(rig):
    s = await rig.client("s", 5)
    await s.sub("d")
    kw = dict(will=Will("d", b"gitti", props={"will_delay": 1}), props={"session_expiry": 60})
    a = await rig.client("a", 5, **kw)
    a.drop()
    await s.silent(0.3)
    a = await rig.client("a", 5, clean=False, props={"session_expiry": 60})
    assert a.ack.sp
    await s.silent(1.1)
    a = await rig.client("a", 5, **kw)  # temiz başlangıç, bu kez dönmüyor
    a.drop()
    assert (await s.recv(K.PUBLISH, timeout=2)).payload == b"gitti"
    a = await rig.client("a", 5, **kw)
    a.send(Packet(K.DISCONNECT, code=4))  # "ayrılıyorum ama vasiyetimi yayınla"
    assert (await s.recv(K.PUBLISH, timeout=2)).payload == b"gitti"


async def test_persistent_session_queues_and_redelivers(rig):
    s, p = await rig.client("s", clean=False), await rig.client("p")
    await s.sub("a", qos=1)
    p.pub("a", b"1", 1, 1)
    m1 = await s.recv(K.PUBLISH)
    assert not m1.dup
    s.drop()  # onaylamadan koptu
    await until(lambda: not rig.b.sessions["s"].conn)
    p.pub("a", b"2", 1, 2)
    p.pub("a", b"q0", 0)
    await until(lambda: len(rig.b.sessions["s"].queue) == 1)
    s = await rig.client("s", clean=False)
    assert s.ack.sp
    a, b = await s.recv(K.PUBLISH), await s.recv(K.PUBLISH)
    assert (a.payload, a.pid, a.dup) == (b"1", m1.pid, True) and (b.payload, b.dup) == (b"2", False)
    await s.silent()  # çevrimdışıyken gelen QoS 0 atıldı
    s = await rig.client("s")  # temiz oturum her şeyi siler
    assert not s.ack.sp and not rig.b.sessions["s"].subs


async def test_qos2_resume_sends_pubrel(rig):
    s, p = await rig.client("s", clean=False), await rig.client("p")
    await s.sub("a", qos=2)
    p.pub("a", b"1", 2, 1)
    m = await s.recv(K.PUBLISH)
    s.send(Packet(K.PUBREC, pid=m.pid))
    await s.recv(K.PUBREL)
    s.drop()
    await until(lambda: not rig.b.sessions["s"].conn)
    s = await rig.client("s", clean=False)
    assert (await s.recv()).type == K.PUBREL  # PUBLISH değil: mesaj zaten teslim


async def test_takeover(rig):
    a = await rig.client("ayni", 5, clean=False, props={"session_expiry": 50})
    await a.sub("x")
    b = await rig.client("ayni", 5, clean=False, props={"session_expiry": 50})
    assert (await a.recv(K.DISCONNECT)).code == 0x8E and await a.closed()
    assert b.ack.sp and rig.b.sessions["ayni"].conn and "x" in rig.b.sessions["ayni"].subs
    b.pub("x")
    await b.recv(K.PUBLISH)


async def test_inflight_window_and_queue_limit():
    r = await Rig().start(max_inflight=2, max_queue=3)
    s, p = await r.client("s"), await r.client("p")
    await s.sub("a", qos=1)
    for i in range(8):
        p.pub("a", b"%d" % i, 1, i + 1)
        await p.recv(K.PUBACK)
    se = r.b.sessions["s"]
    assert len(se.inflight) == 2 and len(se.queue) == 3 and se.dropped == 3
    got = []
    for _ in range(5):
        m = await s.recv(K.PUBLISH)
        got.append(m.payload)
        s.send(Packet(K.PUBACK, pid=m.pid))
    assert got == [b"0", b"1", b"2", b"3", b"4"]
    await r.b.stop()


async def test_v5_features(rig):
    s, p = await rig.client("s", 5), await rig.client("p", 5)
    await s.sub(SubOpt("a", 1, rap=True), props={"subscription_id": 7})
    props = {"content_type": "json", "response_topic": "cevap", "correlation_data": b"\1", "user_property": [("k", "v")], "message_expiry": 30, "topic_alias": 3}
    p.pub("a", b"1", 1, 1, retain=True, props=props)
    m = await s.recv(K.PUBLISH)
    assert m.retain and m.props["subscription_id"] == [7] and m.props["user_property"] == [("k", "v")] and m.props["correlation_data"] == b"\1" and 28 <= m.props["message_expiry"] <= 30
    assert "topic_alias" not in m.props
    await p.recv(K.PUBACK)
    p.pub("", b"2", 0, props={"topic_alias": 3})
    assert (await s.recv(K.PUBLISH)).topic == "a"
    p.pub("bos", b"", 1, 2)
    assert (await p.recv(K.PUBACK)).code == 0x10  # abone yok
    n = await rig.client("n", 5)
    await n.sub(SubOpt("n", 0, no_local=True))
    n.pub("n")
    await n.silent()
    await n.sub(SubOpt("a", 0, rh=2))
    await n.silent()
    await n.sub(SubOpt("a", 0, rh=1))  # abonelik zaten var
    await n.silent()
    a = await rig.client("", 5)
    assert a.ack.props["assigned_client_id"] in rig.b.sessions
    p.pub("", b"2", 0, props={"topic_alias": 9})
    assert (await p.recv(K.DISCONNECT)).code == 0x82


async def test_message_expiry(rig):
    p = await rig.client("p", 5)
    s = await rig.client("s", 5, clean=False, props={"session_expiry": 100})
    await s.sub("a", qos=1)
    s.drop()
    await until(lambda: not rig.b.sessions["s"].conn)
    p.pub("a", b"bayat", 1, 1, retain=True, props={"message_expiry": 1})
    p.pub("a", b"taze", 1, 2)
    await asyncio.sleep(1.1)
    s = await rig.client("s", 5, clean=False, props={"session_expiry": 100})
    assert (await s.recv(K.PUBLISH)).payload == b"taze"
    n = await rig.client("n", 5)
    await n.sub("a")
    await n.silent()


async def test_shared_subscription(rig):
    a, b, p = await rig.client("a", 5), await rig.client("b", 5), await rig.client("p", 5)
    for x in (a, b):
        await x.sub("$share/g/t/#")
    for i in range(4):
        p.pub("t/x", b"%d" % i)
    got = [[(await x.recv(K.PUBLISH)).payload for _ in range(2)] for x in (a, b)]
    assert sorted(sum(got, [])) == [b"0", b"1", b"2", b"3"]
    await a.silent()
    a.send(Packet(K.SUBSCRIBE, pid=1, subs=[SubOpt("$share/g/t", 0, no_local=True)]))
    assert (await a.recv(K.DISCONNECT)).code == 0x82


async def test_session_expiry(rig):
    a = await rig.client("a", 5, props={"session_expiry": 1})
    a.send(Packet(K.DISCONNECT))
    await a.closed()
    assert "a" in rig.b.sessions
    await asyncio.sleep(1.1)
    assert "a" not in rig.b.sessions
    await rig.client("b", clean=False)
    assert rig.b.sessions["b"].expiry == NEVER


async def test_auth(rig):
    rig.b.set_user("ali", "gizli")
    assert "gizli" not in str(rig.b.users) + str(rig.b.info())
    rig.b.cfg.allow_anonymous = False
    for v, kw, code in ((4, {}, 4), (4, {"user": "ali", "password": b"x"}, 4), (5, {"user": "ali"}, 0x86), (5, {"user": "veli", "password": b"gizli"}, 0x86), (4, {"user": "ali", "password": b"gizli"}, 0)):
        c = await rig.client("c", v, **kw)
        assert c.ack.code == code, (v, kw)
        assert code == 0 or await c.closed()
    assert "gizli".encode().hex(" ").upper() not in str(rig.bus.history)


async def test_bad_clients_do_not_hurt_broker(rig):
    ok = await rig.client("saglam")
    await ok.sub("a")
    for junk in (b"GET / HTTP/1.1\r\n\r\n", b"\x10\xff\xff\xff\xff", b"\x00\x00", b"\xc0\x00", bytes.fromhex("10 0C 00 06 4D 51 49 73 64 70 03 02 00 3C")):
        x = await rig.raw().open()
        x.wr.write(junk)
        x.wr.write_eof()
        assert await x.closed()
    x = await rig.client("a5", 5)
    x.wr.write(bytes.fromhex("36 03 00 01 61"))
    assert (await x.recv(K.DISCONNECT)).code == 0x81
    x = await rig.client("a5", 5)
    x.pub("a/+")
    assert (await x.recv(K.DISCONNECT)).code == 0x90
    x = await rig.client("a4")
    x.wr.write(b"\x30\x05\x00")  # yarım paket
    x.drop()
    y = await rig.raw(3).open()  # MQTT 3.1 sürüm numarası
    y.wr.write(bytes.fromhex("10 0D 00 04 4D 51 54 54 03 02 00 3C 00 01 78"))
    y.v = 4
    assert (await y.recv(K.CONNACK)).code == 1
    ok.pub("a", b"hala calisiyor")
    assert (await ok.recv(K.PUBLISH)).payload == b"hala calisiyor"
    assert await ok.sub("a/#/b", "b") == [0x80, 0]


async def test_sys_topics_not_in_hash(rig):
    s = await rig.client("s")
    await s.sub("#")
    await s.silent()
    await s.sub("$SYS/#")
    assert (await s.recv(K.PUBLISH)).topic == "$SYS/broker/version"


async def test_faults(rig):
    s, p = await rig.client("s", clean=False), await rig.client("p")
    await s.sub("a", qos=1)
    rig.b.set_fault({"kind": "lose_ack", "client": "p", "count": 1})
    p.pub("a", b"1", 1, 1)
    await s.recv(K.PUBLISH)
    await p.silent()
    p.pub("a", b"2", 1, 2)
    await p.recv(K.PUBACK)
    m = await s.recv(K.PUBLISH)
    s.send(Packet(K.PUBACK, pid=m.pid))
    rig.b.set_fault({"kind": "delay_ack", "client": "p*", "count": 1, "delay": 0.3})
    p.pub("a", b"3", 1, 3)
    await p.silent(0.2)
    await p.recv(K.PUBACK)
    await s.recv(K.PUBLISH)
    rig.b.set_fault({"kind": "lose_out", "client": "s", "count": 1})
    p.pub("a", b"4", 1, 4)
    await s.silent()
    assert rig.b.traces[-1]["to"][0]["st"] == "onay bekliyor"
    s.drop()
    await until(lambda: not rig.b.sessions["s"].conn)
    s = await rig.client("s", clean=False)
    assert [(await s.recv(K.PUBLISH)).payload for _ in range(3)] == [b"1", b"3", b"4"]
    rig.b.set_fault({"kind": "refuse", "client": "z", "count": 1})
    assert (await rig.client("z")).ack.code == 3 and (await rig.client("z")).ack.code == 0
    rig.b.set_fault({"kind": "cut_before_ack", "client": "p", "count": 1})
    await p.recv(K.PUBACK)
    p.pub("a", b"5", 1, 5)
    await p.closed()
    assert (await s.recv(K.PUBLISH)).payload == b"5"
    with pytest.raises(ValueError):
        rig.b.set_fault({"kind": "yok"})


async def test_kick_and_port_busy(rig):
    a = await rig.client("a", clean=False)
    rig.b.kick("a", "cut")
    await a.closed()
    await until(lambda: not rig.b.sessions["a"].conn)
    rig.b.kick("a", "delete")
    assert "a" not in rig.b.sessions
    with pytest.raises(ValueError):
        rig.b.kick("a", "cut")
    with pytest.raises(RuntimeError, match="dolu"):
        await Broker().start(BrokerCfg(port=rig.b.port))
