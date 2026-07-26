"""Hierarchical topic paths — subscribe at any level, filter in the transport.

    /sensor/camera/cam0/image_raw
     └cat──┘ └class┘ └inst┘ └─msg─┘

The point is that a consumer wanting one camera never RECEIVES the other
one. A flat namespace makes it receive everything and discard — free
in-process, but 81 MB/s of wasted link at 720p30 across a network.
"""

from __future__ import annotations

import time

import pytest

from jaeger_os.contract.paths import (
    TopicPathError, canonical, for_instance, instance_of, matches, parse,
)
from jaeger_os.transport import InProcBus, topics


# ── the grammar ──────────────────────────────────────────────────

def test_an_instanced_path_parses():
    p = parse("/sensor/camera/cam0/image_raw")
    assert (p.category, p.cls, p.instance, p.message) == (
        "sensor", "camera", "cam0", "image_raw")


def test_a_singleton_path_parses():
    p = parse("/act/speech/say")
    assert p.instance == ""


def test_canonical_strips_the_instance():
    """One contract registration serves every instance."""
    assert canonical("/sensor/camera/cam0/image_raw") == \
        "/sensor/camera/image_raw"
    assert canonical("/act/speech/say") == "/act/speech/say"


def test_for_instance_builds_a_live_path():
    assert for_instance("/sensor/camera/image_raw", "cam1") == \
        "/sensor/camera/cam1/image_raw"


def test_instance_of_reads_it_back():
    assert instance_of("/sensor/camera/cam0/image_raw") == "cam0"
    assert instance_of("/act/speech/say") == ""


@pytest.mark.parametrize("bad,why", [
    ("sensor/camera/image_raw", "leading separator"),
    ("/sensor/camera", "too few segments"),
    ("/sensor/camera/cam0/deep/image_raw", "too many segments"),
    ("/nonsense/camera/image_raw", "unknown category"),
    ("/sensor/cam era/image_raw", "space in class"),
])
def test_a_malformed_path_is_refused(bad, why):
    with pytest.raises(TopicPathError):
        parse(bad)


def test_an_unparseable_path_passes_through_canonical():
    """Legacy flat topics must keep working during migration rather
    than crashing every lookup."""
    assert canonical("/sense/camera_frame") == "/sense/camera_frame"


# ── prefix semantics ─────────────────────────────────────────────

def test_a_prefix_matches_everything_beneath_it():
    topic = "/sensor/camera/cam0/image_raw"
    assert matches("/sensor/", topic)
    assert matches("/sensor/camera/", topic)
    assert matches("/sensor/camera/cam0/", topic)
    assert not matches("/act/", topic)


def test_the_trailing_separator_prevents_over_matching():
    """Without it, /sensor/cam would match /sensor/camera/... and a
    subscriber would silently receive a stream it never asked for."""
    p = parse("/sensor/camera/cam0/image_raw")
    assert p.prefix.endswith("/")
    assert not matches("/sensor/camera/cam0/", "/sensor/camera/cam00/x_y")


# ── type resolution ──────────────────────────────────────────────

@pytest.fixture
def registered():
    """Register a hierarchical topic the way the migration will."""
    canon = "/sensor/camera/image_raw"
    topics.TOPIC_TO_CLASS[canon] = topics.CameraFrame
    yield canon
    topics.TOPIC_TO_CLASS.pop(canon, None)


def test_every_instance_resolves_to_one_registered_class(registered):
    """An instance id is runtime data the contract has never seen."""
    for inst in ("cam0", "cam1", "some-late-added-camera"):
        cls = topics.class_for_topic(f"/sensor/camera/{inst}/image_raw")
        assert cls is topics.CameraFrame


def test_a_genuinely_unknown_topic_still_raises(registered):
    with pytest.raises(KeyError):
        topics.class_for_topic("/sensor/lidar/scan")


# ── the bus honours it, in-process ───────────────────────────────

def _publish(bus, instance, cam_id):
    msg = topics.CameraFrame(
        topic=f"/sensor/camera/{instance}/image_raw", camera_id=cam_id)
    bus.publish(msg)


def test_in_process_prefix_subscription_selects_by_level(registered):
    """The whole point: a subscriber to one camera never sees the other.

    In-process this is cheap either way — but it MUST match ZMQ's
    behaviour, or code that works fused breaks the moment a node moves
    to its own process."""
    bus = InProcBus()
    got = {p: [] for p in ("/sensor/", "/sensor/camera/",
                           "/sensor/camera/cam0/", "/act/")}
    try:
        for prefix in got:
            bus.subscribe(prefix, lambda m, p=prefix: got[p].append(m.camera_id))
        time.sleep(0.15)
        _publish(bus, "cam0", "cam0")
        _publish(bus, "cam1", "cam1")
        deadline = time.monotonic() + 3.0
        while len(got["/sensor/"]) < 2 and time.monotonic() < deadline:
            time.sleep(0.02)

        assert sorted(got["/sensor/"]) == ["cam0", "cam1"]
        assert sorted(got["/sensor/camera/"]) == ["cam0", "cam1"]
        assert got["/sensor/camera/cam0/"] == ["cam0"], "leaked cam1"
        assert got["/act/"] == [], "matched an unrelated category"
    finally:
        bus.close()


def test_exact_subscription_still_works_alongside_prefixes(registered):
    """A system that never uses the hierarchy must be unaffected."""
    bus = InProcBus()
    exact, prefixed = [], []
    try:
        bus.subscribe("/sensor/camera/cam0/image_raw", exact.append)
        bus.subscribe("/sensor/", prefixed.append)
        time.sleep(0.15)
        _publish(bus, "cam0", "cam0")
        deadline = time.monotonic() + 3.0
        while not (exact and prefixed) and time.monotonic() < deadline:
            time.sleep(0.02)
        assert len(exact) == 1 and len(prefixed) == 1
    finally:
        bus.close()


def test_unsubscribing_a_prefix_stops_it(registered):
    bus = InProcBus()
    got = []
    try:
        bus.subscribe("/sensor/", got.append)
        time.sleep(0.15)
        bus.unsubscribe("/sensor/", got.append)
        _publish(bus, "cam0", "cam0")
        time.sleep(0.3)
        assert got == []
    finally:
        bus.close()
