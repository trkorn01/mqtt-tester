import asyncio

import pytest

from mqtttester.broker import Broker, BrokerCfg
from mqtttester.events import EventBus
from mqtttester.protocol import packet as K
from mqtttester.protocol.packet import Packet, SubOpt


async def until(fn, timeout=3.0):
    """Koşul doğru olana kadar bekler; olmazsa test düşer."""
    async with asyncio.timeout(timeout):
        while not (r := fn()):
            await asyncio.sleep(0.01)
    return r


class Raw:
    """Elle paket gönderen çıplak istemci: broker'ı kendi istemcimizden bağımsız sınar."""

    def __init__(self, port, v):
        self.port, self.v = port, v

    async def open(self):
        self.rd, self.wr = await asyncio.open_connection("127.0.0.1", self.port)
        return self

    async def connect(self, cid, clean=True, **kw):
        await self.open()
        self.send(Packet(K.CONNECT, v=self.v, cid=cid, clean=clean, **kw))
        return await self.recv(K.CONNACK)

    def send(self, p):
        self.wr.write(K.encode(p, self.v))

    async def recv(self, t=None, timeout=2.0):
        async with asyncio.timeout(timeout):
            p = K.decode(await K.read_packet(self.rd), self.v)
        assert t is None or p.type == t, p
        return p

    async def silent(self, t=0.12):
        try:
            p = await self.recv(timeout=t)
        except TimeoutError:
            return True
        raise AssertionError(f"beklenmeyen paket: {p}")

    async def closed(self):
        async with asyncio.timeout(3):
            try:
                while await self.rd.read(100):
                    pass
            except ConnectionError:
                pass
        return True

    async def sub(self, *f, qos=0, **kw):
        self.send(Packet(K.SUBSCRIBE, pid=1, subs=[x if isinstance(x, SubOpt) else SubOpt(x, qos) for x in f], **kw))
        return (await self.recv(K.SUBACK)).codes

    def pub(self, topic, payload=b"x", qos=0, pid=0, **kw):
        self.send(Packet(K.PUBLISH, topic=topic, payload=payload, qos=qos, pid=pid, **kw))

    def drop(self):
        self.wr.transport.abort()


class Rig:
    def __init__(self):
        self.bus = EventBus()
        self.b = Broker(self.bus)
        self.raws = []

    async def start(self, **kw):
        await self.b.start(BrokerCfg(port=0, **{"sys_interval": 0, **kw}))
        return self

    def raw(self, v=4):
        r = Raw(self.b.port, v)
        self.raws.append(r)
        return r

    async def client(self, cid, v=4, **kw):
        r = self.raw(v)
        r.ack = await r.connect(cid, **kw)
        return r


@pytest.fixture
async def rig():
    r = await Rig().start()
    yield r
    await r.b.stop()
    for x in r.raws:
        if hasattr(x, "wr"):
            x.wr.close()
