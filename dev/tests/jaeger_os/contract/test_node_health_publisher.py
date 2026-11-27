"""`Node._publish_heartbeat()` populates `details` — JP01 5.0 P4 OPEN-0.

`NodeHealth.details` (Task 3, ``test_node_health_details.py`` beside this
file) landed as a contract field with no publisher: ``_publish_heartbeat``
(``jaeger_os/nodes/base.py``) never called ``self.health()`` and never set
``details``. A naive chassis swap of a vendored ``core/node.py`` onto this
base would therefore publish ``details={}`` for every node, forever,
silently blanking every per-node counter a health/diagnostics surface
shows today (JP01 5.0 P4 delta census, OPEN-0).

This closes that gap: ``self.health()``'s subclass-specific extras ride
the heartbeat, coerced to ``dict[str, str]`` (the wire's actual
requirement — see ``test_node_health_details.py::test_details_values_are_
str``), with the base envelope's own keys (``name``/``state``/``uptime_s``/
``error``) excluded since they already have typed homes on the struct (or,
for ``error``, are already reflected in ``level``).
"""

from __future__ import annotations

import threading
import time

import jaeger_os.nodes.base as base_mod
from jaeger_os.nodes.base import Node
from jaeger_os.transport import InProcBus, codec, topics


def _run(node: Node) -> threading.Thread:
    t = threading.Thread(target=node.run, daemon=True)
    t.start()
    return t


def _wait(seen: list, n: int = 1, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while len(seen) < n and time.monotonic() < deadline:
        time.sleep(0.01)
    return len(seen) >= n


class _Extras(Node):
    """Subclass-specific extras: str, int, bool, None, and a nested dict —
    the exact shapes JP01's CC01 nodes return from ``health()`` today
    (mic counters, queue depths, a nested ``video_stats`` dict)."""

    def health(self):
        base = super().health()
        base.update({
            "queued": 3,
            "playing": True,
            "backend": "pyttsx3",
            "problem": None,
            "video_stats": {"frames": 10, "lost_packets": 2},
        })
        return base


class _Raising(Node):
    def health(self):
        raise RuntimeError("sensor wedged")


def test_details_carries_subclass_extras_as_strings(monkeypatch):
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Extras(bus=bus, name="extras", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen), "no heartbeat observed"
        d = seen[-1].details
        assert d["queued"] == "3"
        assert d["playing"] == "True"
        assert d["backend"] == "pyttsx3"
        assert d["problem"] == "", "None must coerce to empty string, not 'None'"
        assert d["video_stats.frames"] == "10"
        assert d["video_stats.lost_packets"] == "2"
    finally:
        node.stop()
        thread.join(timeout=2)
        bus.close()


def test_details_excludes_base_envelope_keys(monkeypatch):
    """name/state/uptime_s/error already ride as typed NodeHealth fields
    (or, for error, are folded into level) — they must not also appear
    inside details, or every node doubles the same fact two ways."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Extras(bus=bus, name="extras2", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen)
        d = seen[-1].details
        assert set(d) & {"name", "state", "uptime_s", "error"} == set()
    finally:
        node.stop()
        thread.join(timeout=2)
        bus.close()


def test_details_on_health_exception_reports_error(monkeypatch):
    """A health() override that raises must still yield a heartbeat, with
    the failure visible in details["error"] — preserving the fallback
    behavior CC01's own (now-retired) core/node.py._heartbeat() had."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Raising(bus=bus, name="raising", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen)
        assert seen[-1].details == {
            "error": "health() raised: sensor wedged"}
    finally:
        node.stop()
        thread.join(timeout=2)
        bus.close()


def test_details_roundtrip_over_the_wire(monkeypatch):
    """Every coerced value must survive the real codec — msgspec validates
    dict[str, str] at decode time, not construction (see
    test_node_health_details.py::test_details_values_are_str)."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Extras(bus=bus, name="wire", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen)
        msg = seen[-1]
        wire = codec.encode(msg)
        parsed = codec.decode(wire, topics.SYS_NODE_HEALTH)
        assert parsed.details == msg.details
    finally:
        node.stop()
        thread.join(timeout=2)
        bus.close()
