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
str``), with the base envelope's own ``name``/``state``/``uptime_s``
excluded since they already have typed homes on the struct.

``error`` is NOT excluded (review round 1, CRITICAL 1): it has no other
typed home to read it back from — ``detail`` is already claimed by the
link-down message and ``level`` carries only severity, not error text —
so it rides ``details`` like any other extra, coerced the same way
(``None`` -> ``""``, never absent and never silently dropped).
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


class _NonDict(Node):
    """A health() override that forgets to return a dict — e.g. a bare
    ``return`` (implicit None). Review round 1, IMPORTANT 4: this used
    to raise AttributeError INSIDE the coercion loop, which sat outside
    the try — the error escaped past _details_from_health into
    _publish_heartbeat's own try, killing the whole heartbeat instead
    of just this one field."""

    def health(self):
        return None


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
    """name/state/uptime_s already ride as typed NodeHealth fields — they
    must not also appear inside details, or every node doubles the same
    fact two ways. ``error`` is deliberately NOT in this set (review
    round 1, CRITICAL 1): it has no typed home to read it back from
    (``detail`` is claimed by the link-down message, ``level`` is only
    severity), so it rides details as a coerced string instead — present
    as ``""`` here because this healthy node never set one."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Extras(bus=bus, name="extras2", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen)
        d = seen[-1].details
        assert set(d) & {"name", "state", "uptime_s"} == set()
        assert d["error"] == "", "a healthy node's error must be '', not absent or 'None'"
    finally:
        node.stop()
        thread.join(timeout=2)
        bus.close()


def test_details_carries_a_real_error_as_a_string_not_none(monkeypatch):
    """CRITICAL 1 (review round 1): a node with a real, non-None error
    must surface it in details["error"] as readable text — the whole
    reason this field exists is a consumer like
    nodes/blackbox.py's _on_health (JP01 5.0 P4 delta census §6) reading
    (msg.details or {}).get("error") for its dump reason. Before this
    fix "error" was skipped entirely, so a failed node's dump reason
    read "node failed: motor — None"."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _Extras(bus=bus, name="broken", install_signal_handlers=False)
    node._error = RuntimeError("serial gone")
    thread = _run(node)
    try:
        assert _wait(seen)
        assert "serial gone" in seen[-1].details["error"]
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


def test_details_on_non_dict_health_does_not_kill_the_heartbeat(monkeypatch):
    """A health() that returns None (or any non-dict) must still yield a
    heartbeat, with a clear message in details["error"] — not an
    AttributeError that escapes _details_from_health and aborts the
    publish entirely (review round 1, IMPORTANT 4)."""
    monkeypatch.setattr(base_mod, "_HEARTBEAT_PERIOD_S", 0.02)
    bus = InProcBus()
    seen: list = []
    bus.subscribe(topics.SYS_NODE_HEALTH, seen.append)
    node = _NonDict(bus=bus, name="non-dict", install_signal_handlers=False)
    thread = _run(node)
    try:
        assert _wait(seen), "a non-dict health() must not silently kill the heartbeat"
        d = seen[-1].details
        assert "error" in d
        assert "not a dict" in d["error"]
        assert "NoneType" in d["error"]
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
