"""Ham baytları insan diline çevirir: mesaj kaydı satırı ve bayt bayt çözüm."""
from __future__ import annotations

from . import packet as K
from .packet import MqttError, Packet


def show(b: bytes, limit: int = 400) -> str:
    """Yükü metin olarak, metin değilse hex olarak gösterir."""
    cut = b[:limit]
    try:
        s = cut.decode("utf-8")
    except UnicodeDecodeError as e:
        if len(b) > limit and e.start >= limit - 4:  # sınır bir karakterin ortasına geldi
            s = cut[:e.start].decode("utf-8")
        else:
            return f"hex {cut[:64].hex(' ').upper()}" + ("…" if len(b) > 64 else "")
    if any(ord(c) < 32 and c not in "\r\n\t" for c in s):
        return f"hex {cut[:64].hex(' ').upper()}" + ("…" if len(b) > 64 else "")
    return s + ("…" if len(b) > limit else "")


def props_text(d: dict) -> str:
    out = []
    for k, v in d.items():
        tr = K.PROPS[K.PROP_ID[k]][1].split(" (")[0]
        if k == "user_property":
            out += [f"{a}={b}" for a, b in v]
        elif isinstance(v, bytes):
            out.append(f"{tr}: {show(v, 60)}")
        else:
            out.append(f"{tr}: {v}")
    return ", ".join(out)


def describe(p: Packet, v: int) -> dict:
    """Mesaj kaydı satırı için ortak alanlar."""
    t, value, note, neg = p.type, "", "", False
    if t == K.CONNECT:
        bits = [f"MQTT {K.VERSIONS[p.v]}", "temiz oturum" if p.clean else "oturum kalıcı", f"canlı tutma {p.keepalive} s"]
        if p.user is not None:
            bits.append(f"kullanıcı {p.user}")
        if p.will:
            bits.append(f"vasiyet {p.will.topic} = {show(p.will.payload, 60)} (QoS {p.will.qos}{', saklanır' if p.will.retain else ''})")
        value = " · ".join(bits)
    elif t == K.CONNACK:
        neg = p.code != 0
        value = K.reason_text(p.code, v, t) + (" · eski oturum bulundu" if p.sp else "")
    elif t == K.PUBLISH:
        value = show(p.payload) if p.payload else "(boş)"
    elif t == K.SUBSCRIBE:
        value = ", ".join(f"{s.filter} (QoS {s.qos})" for s in p.subs)
    elif t == K.UNSUBSCRIBE:
        value = ", ".join(p.filters)
    elif t in (K.SUBACK, K.UNSUBACK):
        neg = any(c >= 0x80 for c in p.codes)
        value = ", ".join(K.reason_text(c, v, t) for c in p.codes)
    elif p.code or t == K.DISCONNECT:
        neg = p.code >= 0x80
        value = K.reason_text(p.code, v, t)
    if p.props:
        note = props_text(p.props)
    return {"type": p.name, "tr": K.TR[t], "v": v, "qos": p.qos if t == K.PUBLISH else None, "dup": p.dup, "retain": p.retain, "pid": p.pid or None,
            "topic": p.topic, "value": value, "note": note, "neg": neg}


def mask_password(raw: bytes, p: Packet) -> bytes:
    """CONNECT kaydında parola baytlarını * ile örter (parola her zaman son alandır)."""
    if p.type == K.CONNECT and p.password:
        return raw[:-len(p.password)] + b"*" * len(p.password)
    return raw


def _val(name: str, v, t: int, ver: int) -> str:
    if name == "Paket türü ve bayraklar":
        s = f"{K.NAMES.get(v >> 4, '?')}: {K.TR.get(v >> 4, '')}"
        if v >> 4 == K.PUBLISH:
            s += f" · DUP={v >> 3 & 1} · QoS={v >> 1 & 3} · RETAIN={v & 1}"
        return s
    if name == "Bağlantı bayrakları":
        on = [n for b, n in ((128, "kullanıcı adı"), (64, "parola"), (32, "vasiyet saklanır"), (4, "vasiyet var"), (2, "temiz başlangıç")) if v & b]
        if v & 4:
            on.append(f"vasiyet QoS {v >> 3 & 3}")
        return ", ".join(on) or "hiçbiri"
    if name in ("Neden kodu", "Dönüş kodu") or name.endswith("filtrenin sonucu"):
        return f"0x{v:02X} {K.reason_text(v, ver, t)}"
    if name == "Abonelik seçenekleri":
        s = f"en yüksek QoS {v & 3}"
        if ver >= 5:
            s += f" · kendi yayınım gelmesin={v >> 2 & 1} · saklama bayrağını koru={v >> 3 & 1} · saklananlar={('gönder', 'yeni abonelikse gönder', 'gönderme')[v >> 4 & 3]}"
        return s
    if name.startswith("Özellik 0x"):
        return K.PROPS[v][1]
    if name == "Protokol sürümü":
        return f"{v} (MQTT {K.VERSIONS.get(v, '?')})"
    if name == "Oturum bulundu mu":
        return "evet, eski oturum sürüyor" if v else "hayır, yeni oturum"
    if name == "Kalan uzunluk":
        return f"{v} bayt"
    if name == "Parola":
        return "•" * min(len(v), 12)
    return show(v, 300) if isinstance(v, bytes) else str(v)


def dissect(raw: bytes, v: int = 5) -> dict:
    """Bir ya da art arda birden çok paketi alanlarına ayırır."""
    fields, sums, off, ver = [], [], 0, v if v in K.VERSIONS else 5
    err = ""
    while off < len(raw) and not err and len(sums) < 50:
        # paketin sonunu bul
        n, i, ln = 0, 0, None
        for i in range(4):
            if off + 1 + i >= len(raw):
                break
            b = raw[off + 1 + i]
            n |= (b & 127) << 7 * i
            if not b & 128:
                ln = 2 + i + n
                break
        one = raw[off:off + ln] if ln else raw[off:]
        t = raw[off] >> 4

        def tr(grp, name, o, k, val, base=off, t=t):
            fields.append({"group": grp, "name": name, "off": base + o, "len": k, "hex": raw[base + o:base + o + k].hex(" ").upper(),
                           "value": _val(name, val, t, ver), "depth": 1 if grp == "Özellik" else 0})
        try:
            if t == K.CONNECT:  # sürüm paketin içinde
                try:
                    ver = K.decode(one).v
                except MqttError:
                    pass
            p = K.decode(one, ver, tr)
            d = describe(p, ver)
            sums.append(f"{p.name} · {d['tr']}" + (f" · {p.topic}" if p.topic else "") + (f" · {d['value']}" if d["value"] else ""))
        except MqttError as e:
            err = str(e)
        off += len(one)
    if not raw:
        err = "Boş mesaj"
    return {"summary": " | ".join(sums), "error": err, "fields": fields, "v": ver}
