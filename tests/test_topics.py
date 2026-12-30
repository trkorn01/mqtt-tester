import pytest

from mqtttester.protocol.topics import check_filter, check_topic, matches, split_share


@pytest.mark.parametrize("f,t,ok", [
    ("a/b", "a/b", 1), ("a/b", "a/b/c", 0), ("a/+", "a/b", 1), ("a/+", "a", 0), ("a/+", "a/", 1), ("a/+", "a/b/c", 0), ("a/#", "a", 1), ("a/#", "a/b/c", 1), ("#", "a/b", 1),
    ("+/+", "/x", 1), ("/+", "/x", 1), ("+", "/x", 0), ("#", "$SYS/x", 0), ("+/x", "$SYS/x", 0), ("$SYS/#", "$SYS/x", 1), ("a/+/c", "a/b/c", 1), ("A", "a", 0), ("a//b", "a//b", 1),
])
def test_match(f, t, ok):
    assert matches(f, t) is bool(ok)


def test_validation():
    for f in ("a/#/b", "a#", "a+", "", "a/b+/c", "$share/g", "$share//a", "$share/+/a"):
        with pytest.raises(ValueError):
            check_filter(f)
    for t in ("", "a/+", "#", "a\0"):
        with pytest.raises(ValueError):
            check_topic(t)
    assert split_share("$share/g/a/#") == ("g", "a/#") and check_filter("$share/g/a/#")
