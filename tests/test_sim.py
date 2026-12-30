import json

import pytest
from conftest import until

from mqtttester.client import ClientCfg, MqttClient
from mqtttester.experiment import qos_experiment
from mqtttester.protocol.packet import SubOpt
from mqtttester.sim import Sim


@pytest.fixture
async def sim(rig):
    s = Sim(rig.bus, lambda: (rig.b.port,))
    s.set_target({"host": "127.0.0.1", "port": rig.b.port})
    yield s
    await s.close()


async def watcher(rig, flt="tesis/#"):
    got = {}
    c = MqttClient(ClientCfg(port=rig.b.port, client_id="izle"), on_message=lambda m: got.__setitem__(m.topic, m.payload.decode("utf-8", "replace")))
    await c.connect()
    await c.subscribe([SubOpt(flt, 1)])
    return c, got


async def test_devices_publish_and_wills(rig, sim):
    c, got = await watcher(rig)
    await sim.action("*", "start")
    await until(lambda: {"tesis/ges/inv1/olcum", "tesis/bess/olcum", "tesis/sebeke/sayac/olcum", "tesis/ges/hava/olcum", "tesis/sebeke/kesici/konum"} <= set(got))
    assert got["tesis/ges/inv1/durum"] == "online" and got["tesis/sebeke/kesici/konum"] == "KAPALI"
    j = json.loads(got["tesis/ges/inv1/olcum"])
    assert 0 <= j["guc_kw"] <= 500 and 0 <= json.loads(got["tesis/bess/olcum"])["soc_yuzde"] <= 100
    n = rig.b.n["wills"]
    await sim.action("ges-inv1", "stop")
    await until(lambda: got["tesis/ges/inv1/durum"] == "offline")
    assert rig.b.n["wills"] == n
    await sim.action("ges-inv2", "cut")
    await until(lambda: got["tesis/ges/inv2/durum"] == "offline")
    assert rig.b.n["wills"] == n + 1
    await c.disconnect()


async def test_freeze_detected_by_keepalive(rig, sim):
    c, got = await watcher(rig)
    await sim.save({"id": "x", "kind": "ozel", "topic": "tesis/x", "keepalive": 1, "period": 0.2})
    await sim.action("x", "start")
    await until(lambda: got.get("tesis/x/durum") == "online" and "sicaklik" in got.get("tesis/x/olcum", ""))
    await sim.action("x", "freeze")
    await until(lambda: got["tesis/x/durum"] == "offline", 3)
    await sim.action("x", "start")
    await until(lambda: got["tesis/x/durum"] == "online")
    await c.disconnect()


async def test_commands_and_response(rig, sim):
    c, got = await watcher(rig, "#")
    await sim.action("kesici-1", "start")
    await sim.action("bess-1", "start")
    await until(lambda: "tesis/sebeke/kesici/konum" in got and "tesis/bess/olcum" in got)
    await c.publish("tesis/sebeke/kesici/komut", "AC".encode(), 1, props={"response_topic": "cevap/1", "correlation_data": b"9"})
    await until(lambda: got["tesis/sebeke/kesici/konum"] == "ACIK" and json.loads(got.get("cevap/1", "{}")).get("tamam"))
    await c.publish("tesis/sebeke/kesici/komut", b"KAPAT", 1)
    await until(lambda: sim.plant.closed)
    await c.publish("tesis/bess/komut", b'{"guc_kw": -120}', 1)
    await until(lambda: sim.plant.batt_set == -120)
    for bad in (b"x", b"[1]", b'{"guc_kw": true}', b'{"guc_kw": 1e9}', b"\xff"):
        await c.publish("tesis/bess/komut", bad, 1, props={"response_topic": "cevap/2"})
    await until(lambda: "cevap/2" in got)
    assert sim.plant.batt_set == -120 and not json.loads(got["cevap/2"])["tamam"]
    await c.disconnect()


async def test_config_validation_and_dump(rig, sim):
    for bad in ({"id": "", "kind": "ozel", "topic": "a"}, {"id": "a", "kind": "yok", "topic": "a"}, {"id": "a", "kind": "ozel", "topic": "a/#"}, {"id": "a", "kind": "ozel", "topic": "a", "period": 0}, {"id": "bess-1", "kind": "ozel", "topic": "a"}):
        with pytest.raises(ValueError):
            await sim.save(bad)
    d = sim.dump()
    assert "password" not in str(d)
    s2 = Sim(rig.bus)
    s2.load(json.loads(json.dumps(d)))
    assert s2.dump() == d
    with pytest.raises(ValueError):
        s2.load({"devices": 5})


async def test_qos_experiment():
    r = await qos_experiment(12, 60, seed=3)
    q0, q1, q2 = r["results"]
    before = sum(x["line"] == "before" for x in q0["rows"])
    after = sum(x["line"] == "after" for x in q0["rows"])
    assert before and after
    assert (q0["missing"], q0["dups"]) == (before, 0)
    assert (q1["missing"], q1["dups"]) == (0, after)
    assert (q2["missing"], q2["dups"]) == (0, 0)
    with pytest.raises(ValueError):
        await qos_experiment(0)
