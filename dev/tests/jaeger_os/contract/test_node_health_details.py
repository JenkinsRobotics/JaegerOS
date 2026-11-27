"""`NodeHealth.details` — promoted from supervisor-local `health()["inside"]`
per JP01 P4 (design §7).

Additive field, no `topic_v` bump: a `/sys/node/health` payload emitted
before this field existed must still decode, with `details` defaulting
to `{}` rather than erroring or dropping the message.
"""

from __future__ import annotations

import msgspec
import pytest

from jaeger_os.contract import topics
from jaeger_os.transport import codec


def test_details_roundtrip():
    """A NodeHealth carrying `details` survives encode/decode unchanged."""
    msg = topics.NodeHealth(
        node="motor0", state="running", details={"queue": "3 deep"})
    wire = codec.encode(msg)
    parsed = codec.decode(wire, topics.SYS_NODE_HEALTH)
    assert isinstance(parsed, topics.NodeHealth)
    assert parsed.details == {"queue": "3 deep"}


def test_old_payload_decodes():
    """A pre-change wire payload — a dict literal of only the fields
    that existed before `details` — still decodes, defaulting
    `details` to `{}`. This is the whole point of adding the field
    without a `topic_v` bump: old senders never break new receivers."""
    old_fields = {
        "topic": topics.SYS_NODE_HEALTH,
        "topic_v": 1,
        "t_emit_ns": 1,
        "seq": 0,
        "node_id": "motor0",
        "correlation_id": None,
        "node": "motor0",
        "state": "running",
        "level": topics.HEALTH_OK,
        "link_connected": False,
        "last_controller_rx_age_s": 0.0,
        "detail": "",
        "uptime_s": 0.0,
        "tick_rate_hz": 0.0,
        "tx_rate_hz": 0.0,
        "msgs_out": 0,
        "tick_errors": 0,
        "memory_mb": 0.0,
    }
    # Health is a text topic — JSON on the wire (see
    # jaeger_os/transport/codec.py), same codec the transport uses.
    wire = msgspec.json.encode(old_fields)
    parsed = codec.decode(wire, topics.SYS_NODE_HEALTH)
    assert isinstance(parsed, topics.NodeHealth)
    assert parsed.details == {}


def test_details_values_are_str():
    """`dict[str, str]` is enforced at decode time — a non-str value
    is a validation error, not a silent coercion."""
    bad = b'{"topic": "/sys/node/health", "details": {"queue": 3}}'
    with pytest.raises(msgspec.ValidationError):
        codec.decode(bad, topics.SYS_NODE_HEALTH)
