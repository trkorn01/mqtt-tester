import asyncio

import pytest
from conftest import until

from mqtttester.client import ClientCfg, MqttClient, Refused
from mqtttester.explorer import Explorer, HealthCfg
from mqtttester.protocol.packet import SubOpt, Will


def cfg(rig, cid="c", **kw):
    return ClientCfg(port=rig.b.port, client_id=cid, **{"keepalive": 5, **kw})


@pytest.mark.parametrize("v", [4, 5])
async def test_publish_subscribe_all_qos(rig, v):
    got = []
    a = MqttClient(cfg(rig, "a", v=v), on_message=got.append)
    await a.connect()
    assert await a.subscribe([SubOpt("t/#", 2)]) == [2]
    for q in (0, 1, 2):
        r = await a.publish(f"t/{q}", b"%d" % q, q)
        assert (r is None) == (q == 0)
    await until(lambda: len(got) == 3)
    assert [m.qos for m in got] == [0, 1, 2] and not a.pubs
    assert await a.unsubscribe(["t/#"]) is not None
    await a.publish("t/x", b"", 1)
    await asyncio.sleep(0.05)
    assert len(got) == 3
    await a.disconnect()
    await until(lambda: "a" not in rig.b.sessions)


async def test_reconnect_resends_with_dup(rig):
    got = []
    s = MqttClient(cfg(rig, "s"), on_message=got.append)
    await s.connect()
    await s.subscribe([SubOpt("a", 2)])
    p = MqttClient(cfg(rig, "p", clean=False, session_expiry=60))
    await p.connect()
    for q, n in ((1, 2), (2, 1)):  # QoS 1 iki kez, QoS 2 bir kez ulaşır
        got.clear()
        rig.b.set_fault({"kind": "cut_before_ack", "client": "p", "count": 1})
        t = asyncio.create_task(p.publish("a", b"m", q))
        await until(lambda: not p.connected and p.why)
        assert not t.done()
        await p.connect()
        assert p.session_present
        await asyncio.wait_for(t, 2)
        await asyncio.sleep(0.1)
        assert len(got) == n, q
    await s.disconnect()
    await p.disconnect()


async def test_keepalive_and_missing_pingresp(rig):
    a = MqttClient(cfg(rig, "a", keepalive=1))
    await a.connect()
    await asyncio.sleep(1.9)
    assert a.connected and a.rtt is not None
    rig.b.set_fault({"kind": "no_ping"})
    await until(lambda: not a.connected, 3)
    assert "PINGREQ" in a.why


async def test_connect_errors(rig):
    with pytest.raises(ConnectionError, match="reddetti|bağlanılamadı"):
        await MqttClient(ClientCfg(port=1, connect_timeout=3)).connect()
    rig.b.cfg.allow_anonymous = False
    with pytest.raises(Refused, match="parola"):
        await MqttClient(cfg(rig)).connect()

    async def dumb(rd, wr):
        wr.write(b"HTTP/1.1 400 Bad\r\n\r\n")
    srv = await asyncio.start_server(dumb, "127.0.0.1", 0)
    with pytest.raises(ConnectionError, match="MQTT"):
        await MqttClient(ClientCfg(port=srv.sockets[0].getsockname()[1], connect_timeout=1)).connect()
    srv.close()

    async def old(rd, wr):  # yalnız 3.1.1 bilen broker'ın 5.0 isteğine yanıtı
        await rd.read(100)
        wr.write(b"\x20\x02\x00\x01")
    srv = await asyncio.start_server(old, "127.0.0.1", 0)
    with pytest.raises(Refused, match="3.1.1 seçin"):
        await MqttClient(ClientCfg(port=srv.sockets[0].getsockname()[1], connect_timeout=2)).connect()
    srv.close()
    with pytest.raises(ValueError):
        ClientCfg(will=Will("a/#"))


async def test_explorer_reconnects_and_records(rig):
    x = Explorer(rig.bus)
    await x.connect(cfg(rig, "ui"), HealthCfg(reconnect_interval=0.1), [{"filter": "#", "qos": 1}])
    r = await x.publish("a/b", '{"x":1}'.encode(), 1, False, {})
    assert r["status"] == "done" and r["rtt_ms"] is not None and [s["text"][:7] for s in r["steps"]] == ["PUBLISH", "PUBACK "]
    await until(lambda: "a/b" in x.topics)
    assert x.topics["a/b"]["value"] == '{"x":1}'
    x.cut()
    assert x.info()["health"]["level"] == "bad"
    await until(lambda: x.state == "ready" and x.subs["#"]["granted"] == 1)
    assert x.st["reconnects"] == 1
    # onay kaybolursa kayıt "bekliyor"da kalır, bağlantı kesilince sonuç bilinmez
    rig.b.set_fault({"kind": "lose_ack", "client": "ui", "count": 1})
    r = await x.publish("a/b", b"2", 1, False, {}, wait=0.1)
    assert r["status"] == "sent"
    await x.disconnect()
    await until(lambda: r["status"] == "error")
    with pytest.raises(ConnectionError):
        await x.publish("a", b"", 0, False, {})
    with pytest.raises(ValueError):
        await x.subscribe({"filter": "a/#/b"})
    with pytest.raises(ConnectionError):
        await x.connect(ClientCfg(port=1), HealthCfg(), [])
    assert x.state == "disconnected" and not x.want


async def test_app_error_does_not_kill_connection(rig):
    n = []

    def bad(m):
        n.append(m)
        raise UnicodeError("uygulama hatası")
    a = MqttClient(cfg(rig, "a"), on_message=bad)
    await a.connect()
    await a.subscribe([SubOpt("a", 1)])
    for _ in range(2):
        await asyncio.wait_for(a.publish("a", b"\xff", 1), 2)
    await until(lambda: len(n) == 2)
    rig.b.set_fault({"kind": "lose_ack", "count": 1})
    t = asyncio.create_task(a.publish("a", b"", 1))
    await asyncio.sleep(0.05)
    await a.disconnect()
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(t, 2)
