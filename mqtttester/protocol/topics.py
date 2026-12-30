"""Konu adı ve konu filtresi kuralları."""
from __future__ import annotations


def check_topic(t: str) -> str:
    """Yayın konusu: boş olamaz, joker ve U+0000 içeremez, en çok 65535 bayt."""
    if not t:
        raise ValueError("Konu boş olamaz")
    if "+" in t or "#" in t:
        raise ValueError("Yayın konusunda + ve # kullanılamaz; jokerler yalnız abonelikte geçerlidir")
    return _common(t)


def _common(t: str) -> str:
    if "\0" in t:
        raise ValueError("Konu U+0000 karakteri içeremez")
    if len(t.encode("utf-8")) > 65535:
        raise ValueError("Konu 65535 bayttan uzun olamaz")
    return t


def check_filter(f: str) -> str:
    if not f:
        raise ValueError("Konu filtresi boş olamaz")
    levels = split_share(f)[1].split("/")
    for i, lv in enumerate(levels):
        if "#" in lv and (lv != "#" or i != len(levels) - 1):
            raise ValueError("# yalnız son düzeyde ve tek başına kullanılabilir (ör. tesis/#)")
        if "+" in lv and lv != "+":
            raise ValueError("+ bir düzeyin tamamını kaplamalı (ör. tesis/+/olcum)")
    return _common(f)


def split_share(f: str) -> tuple[str, str]:
    """"$share/grup/filtre" -> (grup, filtre); ortak abonelik değilse ("", f)."""
    if not f.startswith("$share/"):
        return "", f
    parts = f.split("/", 2)
    if len(parts) < 3 or not parts[1] or not parts[2] or "+" in parts[1] or "#" in parts[1]:
        raise ValueError("Ortak abonelik $share/<grup>/<filtre> biçiminde olmalı")
    return parts[1], parts[2]


def matches(flt: str, topic: str) -> bool:
    f, t = flt.split("/"), topic.split("/")
    if topic.startswith("$") and f[0] in ("+", "#"):
        return False  # jokerle başlayan filtre $SYS gibi konuları görmez
    for i, lv in enumerate(f):
        if lv == "#":
            return True  # "a/#" "a"yı da kapsar
        if i >= len(t) or (lv != "+" and lv != t[i]):
            return False
    return len(f) == len(t)
