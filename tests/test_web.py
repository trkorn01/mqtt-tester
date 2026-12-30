import time

import pytest
from fastapi.testclient import TestClient

from mqtttester.web.app import create_app


@pytest.fixture
def cli(tmp_path):
    with TestClient(create_app(tmp_path), base_url="http://127.0.0.1") as c:
        yield c


def ok(r):
    assert r.status_code == 200, r.text
    return r.json()


def wait(fn, t=4):
    end = time.time() + t
    while time.time() < end:
        if r := fn():
            return r
        time.sleep(0.03)
    raise AssertionError("zaman aşımı")


def test_full_flow(cli, tmp_path):
    port = ok(cli.post("/api/broker/start", json={"port": 0}))["port"]
    ok(cli.post("/api/sim/target", json={"port": port}))
    ok(cli.post("/api/sim/action", json={"id": "*", "act": "start"}))
    ok(cli.post("/api/client/connect", json={"host": "127.0.0.1", "port": port, "client_id": "ui", "password": "cokgizli", "user": "u", "subs": [{"filter": "tesis/#", "qos": 1}], "will": {"topic": "ui/durum", "payload": "off"}}))
    t = wait(lambda: {x["topic"]: x for x in ok(cli.get("/api/client/topics"))} if len(ok(cli.get("/api/client/topics"))) > 8 else None)
    assert t["tesis/sebeke/kesici/konum"]["value"] == "KAPALI"
    r = ok(cli.post("/api/client/publish", json={"topic": "tesis/sebeke/kesici/komut", "payload": "AC", "qos": 2, "label": "Aç"}))
    assert r["status"] == "done" and len(r["steps"]) == 3
    wait(lambda: [x for x in ok(cli.get("/api/client/topics")) if x["value"] == "ACIK"])
    st = ok(cli.get("/api/state"))
    assert st["client"]["state"] == "ready" and any(s["cid"] == "ui" and s["will"] for s in st["broker"]["sessions"])
    assert any(d["to"] and d["to"][0]["st"] == "teslim" for d in ok(cli.get("/api/broker/deliveries")))
    assert any(x["topic"].endswith("konum") for x in ok(cli.get("/api/broker/retained")))
    with cli.websocket_connect("/ws") as ws:
        h = ws.receive_json()
        assert h["kind"] == "history" and any(e.get("type") == "CONNECT" for e in h["events"])
        assert "cokgizli" not in str(h) and "cokgizli".encode().hex(" ").upper() not in str(h)
    assert "cokgizli" not in str(st)
    ok(cli.post("/api/broker/user", json={"name": "ali", "password": "sifre1"}))
    assert "sifre1" not in "".join(p.read_text(encoding="utf-8") for p in tmp_path.glob("*.json"))
    assert cli.get("/api/store/broker").status_code == 404
    ok(cli.post("/api/broker/kick", json={"cid": "ui", "mode": "cut"}))
    wait(lambda: ok(cli.get("/api/state"))["client"]["health"]["level"] == "bad")
    ok(cli.post("/api/client/disconnect"))
    ok(cli.post("/api/sim/action", json={"id": "*", "act": "stop"}))
    ok(cli.post("/api/broker/stop"))


def test_errors_are_400_not_500(cli):
    for path, body in [
        ("/api/client/publish", {"topic": "a"}), ("/api/client/publish", {"topic": "a/#"}), ("/api/client/publish", {"topic": "a", "payload": "zz", "format": "hex"}), ("/api/client/publish", {"topic": "a", "payload": "{", "format": "json"}),
        ("/api/client/subscribe", {"filter": "a/#/b"}), ("/api/client/unsubscribe", {"topic": "yok"}), ("/api/client/cut", {}), ("/api/client/ping", {}), ("/api/client/raw", {"hex": "00"}), ("/api/client/raw", {"hex": "q"}),
        ("/api/client/connect", {"host": "-x"}), ("/api/client/connect", {"host": "127.0.0.1", "v": 3}), ("/api/client/connect", {"host": "127.0.0.1", "port": 1, "connect_timeout": 3}), ("/api/client/connect", {"host": "127.0.0.1", "will": {"topic": "#"}}),
        ("/api/broker/start", {"max_packet": 1}), ("/api/broker/start", {"host": "-n"}), ("/api/broker/kick", {"cid": "x", "mode": "cut"}), ("/api/broker/user", {"name": "", "password": "x"}), ("/api/broker/fault", {"kind": "yok"}),
        ("/api/sim/action", {"id": "yok", "act": "start"}), ("/api/sim/action", {"id": "*", "act": "uç"}), ("/api/sim/save", {"cfg": {}}), ("/api/sim/save", {"cfg": {"id": "a", "kind": "ozel", "topic": "a", "fields": [{}]}}),
        ("/api/sim/import", {}), ("/api/sim/import", {"devices": [1]}), ("/api/sim/target", {"day": 1}), ("/api/decode", {"hex": "zz"}), ("/api/net/ping", {"host": "-n 5"}),
    ]:
        r = cli.post(path, json=body)
        assert r.status_code == 400, (path, body, r.status_code, r.text)


def test_misc(cli, tmp_path):
    m = ok(cli.get("/api/meta"))
    assert m["mqtt"] and len(m["props"]) == 27 and len(m["types"]) == 15
    assert ok(cli.post("/api/decode", json={"hex": "C0 00"}))["summary"].startswith("PINGREQ")
    assert cli.post("/api/log/clear", headers={"origin": "http://kotu.example"}).status_code == 403
    ok(cli.put("/api/store/settings", json={"value": {"a": 1}}))
    assert ok(cli.get("/api/store/settings"))["value"] == {"a": 1}
    e = ok(cli.post("/api/experiment", json={"count": 5, "loss": 50}))
    assert [x["qos"] for x in e["results"]] == [0, 1, 2] and e["results"][2]["missing"] == e["results"][2]["dups"] == 0
    ok(cli.post("/api/sim/save", json={"cfg": {"id": "yeni", "kind": "ozel", "topic": "a/b"}}))
    with TestClient(create_app(tmp_path)) as c2:
        assert any(d["id"] == "yeni" for d in ok(c2.get("/api/state"))["sim"]["devices"])
