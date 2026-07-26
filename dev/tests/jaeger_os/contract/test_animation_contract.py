"""The animation module's inputs and outputs, as contract truth.

An engine module is responsible for declaring every input and output a
host might want to drive or monitor; the framework only provides the
pub/sub. These are the types that let it.
"""

import msgspec
import pytest

from jaeger_os.contract import topics
from jaeger_os.contract.modules import MODULE_KINDS, ModuleSpec
from jaeger_os.core.modules import load_module


# ── FrameBuffer: the one frame truth ─────────────────────────────

def test_frame_buffer_is_in_the_contract():
    fb = topics.FrameBuffer(width=2, height=1, data=b"\x00" * 8)
    assert len(fb.data) == fb.width * fb.height * 4
    assert fb.duration_ms == 0
    assert fb.is_final is False


# ── AnimationFrame: pixels, with pacing ──────────────────────────

def test_animation_frame_roundtrips():
    msg = topics.AnimationFrame(
        data=b"\x01\x02\x03\x04", width=1, height=1,
        duration_ms=40, is_final=True)
    assert msg.topic == "/sense/animation_frame"
    back = msgspec.msgpack.decode(
        msgspec.msgpack.encode(msg), type=topics.AnimationFrame)
    assert back.duration_ms == 40 and back.is_final is True


def test_animation_frame_carries_what_media_frame_cannot():
    """The reason this topic exists. A decoder knows per-frame duration
    (a GIF's delays vary within one file); without carrying it, a
    subscriber has to guess a frame rate."""
    anim = set(topics.AnimationFrame.__struct_fields__)
    media = set(topics.MediaFrame.__struct_fields__)
    assert {"duration_ms", "is_final"} <= anim
    assert not ({"duration_ms", "is_final"} & media)


def test_frame_topics_are_distinct():
    """A renderer must be able to subscribe to the FACE without also
    receiving arbitrary media playback."""
    assert topics.SENSE_ANIMATION_FRAME != topics.SENSE_MEDIA_FRAME


# ── AnimationStats: telemetry, off the pixel path ────────────────

def test_animation_stats_reports_framerate():
    s = topics.AnimationStats(
        adapter="gif", asset_path="idle.gif", width=64, height=64,
        fps_actual=28.5, fps_target=30.0, frames_emitted=100,
        frames_dropped=2, decode_ms=1.4, queue_depth=0)
    assert s.topic == "/sense/animation_stats"
    back = msgspec.msgpack.decode(
        msgspec.msgpack.encode(s), type=topics.AnimationStats)
    assert back.fps_actual == 28.5
    assert back.frames_dropped == 2


def test_stats_is_not_the_frame_topic():
    """Monitoring a face's health must not require subscribing to its
    full pixel stream."""
    assert "data" not in topics.AnimationStats.__struct_fields__
    assert topics.SENSE_ANIMATION_STATS != topics.SENSE_ANIMATION_FRAME


# ── registration ─────────────────────────────────────────────────

@pytest.mark.parametrize("topic,cls", [
    ("/sense/animation_frame", "AnimationFrame"),
    ("/sense/animation_stats", "AnimationStats"),
])
def test_registered_in_the_codec(topic, cls):
    """An unregistered Struct cannot ride the ZMQ bus."""
    assert topic in topics.ALL_TOPICS
    assert topics.class_for_topic(topic) is getattr(topics, cls)


# ── ModuleSpec.kind ──────────────────────────────────────────────

def test_kind_accepts_the_taxonomy_values():
    for kind in MODULE_KINDS:
        spec = msgspec.convert(
            {"module": "m", "slot": "s", "factory": "p:f", "kind": kind},
            ModuleSpec,
        )
        assert spec.kind == kind


def test_kind_defaults_empty_so_older_manifests_still_validate():
    spec = msgspec.convert(
        {"module": "m", "slot": "s", "factory": "p:f"}, ModuleSpec)
    assert spec.kind == ""


def test_bad_kind_names_the_offending_file(tmp_path):
    (tmp_path / "module.yaml").write_text(
        "module: m\nslot: s\nfactory: p:f\nkind: nonsense\n")
    with pytest.raises(ValueError) as exc:
        load_module(tmp_path)
    assert "module.yaml" in str(exc.value)
    assert "nonsense" in str(exc.value)


def test_valid_kind_loads(tmp_path):
    (tmp_path / "module.yaml").write_text(
        "module: m\nslot: s\nfactory: p:f\nkind: processing\n")
    assert load_module(tmp_path).kind == "processing"
