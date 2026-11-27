"""The dev interface — one dev view, the same in every app.

Three things have to hold: it sees what is on the bus without the app
doing anything, it will not write to the bus unless the app said so
(on a robot a message can move a joint), and the local page cannot be
driven by anything but itself.
"""

from __future__ import annotations

import json
import time
import types
import urllib.error
import urllib.request

import pytest

from jaeger_os.app.catalog import BusCatalog
from jaeger_os.app.devui import DevInterface, brief
from jaeger_os.transport import InProcBus, topics


def _app():
    bus = InProcBus()
    return types.SimpleNamespace(
        bus=bus, catalog=BusCatalog(bus).attach(), supervisor=None, config={},
        spec=types.SimpleNamespace(
            name="testapp", id="org.test.app", version="1.0", mode="fused",
            nodes=[], bus=types.SimpleNamespace(backend="inproc")))


def _state():
    return topics.DisplayState(state="idle", progress=1.0, elapsed_ms=0)


def _wait(fn, timeout=2.0):
    end = time.time() + timeout
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.01)
    return False


def test_it_sees_bus_traffic_and_reports_only_what_is_new():
    app = _app()
    dev = DevInterface(app).attach()
    try:
        app.bus.publish(_state())

        def seen():   # attach() also asks nodes to announce; skip that
            return [m for m in dev.snapshot()["messages"]
                    if m["topic"] == _state().topic]

        assert _wait(seen)
        snap = dev.snapshot()
        assert snap["app"]["name"] == "testapp"
        assert seen()[0]["body"]["state"] == "idle"
        assert [t["count"] for t in snap["topics"]
                if t["topic"] == _state().topic] == [1]
        assert dev.snapshot(after=snap["seq"])["messages"] == []
    finally:
        dev.close()
        app.bus.close()


def test_publishing_is_refused_unless_the_app_opted_in():
    app = _app()
    dev = DevInterface(app).attach()
    try:
        with pytest.raises(PermissionError):
            dev.publish(_state().topic, {"state": "idle", "progress": 1.0,
                                         "elapsed_ms": 0})
    finally:
        dev.close()
        app.bus.close()


def test_an_allowed_publish_is_checked_against_the_topic_schema():
    app = _app()
    dev = DevInterface(app, allow_publish=True).attach()
    try:
        with pytest.raises(Exception):
            dev.publish(_state().topic, {"no_such_field": 1})
        dev.publish(_state().topic, {"state": "idle", "progress": 1.0,
                                     "elapsed_ms": 0})
        assert _wait(lambda: any(m["topic"] == _state().topic
                                 for m in dev.snapshot()["messages"]))
    finally:
        dev.close()
        app.bus.close()


def test_payloads_are_shrunk_before_they_reach_the_page():
    assert brief({"pcm": b"\x00" * 9000}) == {"pcm": "<9000 bytes>"}
    assert len(brief("x" * 5000)) < 500
    assert len(brief(list(range(1000)))) == 25


def _get(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.status, r.read()


def test_the_page_is_local_only_and_writes_need_its_token():
    app = _app()
    dev = DevInterface(app, allow_publish=True)
    url = dev.serve()
    try:
        status, page = _get(url)
        assert status == 200 and dev.token.encode() in page
        status, body = _get(url + "api/snapshot")
        assert json.loads(body)["allow_publish"] is True

        # Another site pointing a name of its own at 127.0.0.1.
        with pytest.raises(urllib.error.HTTPError) as exc:
            _get(url + "api/snapshot", {"Host": "evil.example"})
        assert exc.value.code == 403

        payload = json.dumps({"topic": _state().topic, "body": {
            "state": "idle", "progress": 1.0, "elapsed_ms": 0}}).encode()

        def post(token):
            req = urllib.request.Request(
                url + "api/publish", data=payload, method="POST",
                headers={"Content-Type": "application/json",
                         "X-Jaeger-Dev": token})
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status

        with pytest.raises(urllib.error.HTTPError) as exc:
            post("wrong")
        assert exc.value.code == 403
        assert post(dev.token) == 200

        with pytest.raises(urllib.error.HTTPError) as exc:
            _get(url + "../../pyproject.toml")
        assert exc.value.code == 404
    finally:
        dev.close()
        app.bus.close()


def test_a_fast_topic_is_counted_in_full_but_only_sampled_into_the_log():
    """260 video packets a second must not evict the one message you
    opened the dev view to find."""
    app = _app()
    dev = DevInterface(app).attach()
    try:
        for _ in range(50):
            app.bus.publish(_state())
        assert _wait(lambda: any(
            t["topic"] == _state().topic and t["count"] == 50
            for t in dev.snapshot()["topics"]))
        logged = [m for m in dev.snapshot()["messages"]
                  if m["topic"] == _state().topic]
        assert 1 <= len(logged) < 10
    finally:
        dev.close()
        app.bus.close()


def test_enable_adds_the_surface_once():
    from jaeger_os.app import devui

    app = _app()
    app.spec.surfaces = []
    devui.enable(app)
    devui.enable(app)
    assert [s.factory for s in app.spec.surfaces] == [devui.SURFACE_REF]
    assert app.spec.surfaces[0].enabled and app.devui_allow_publish is False
    app.bus.close()


def test_the_bus_itself_says_who_is_listening():
    """Announcements are optional and some nodes never make them; the
    bus always knows how many callbacks are attached to a topic."""
    app = _app()
    dev = DevInterface(app).attach()
    try:
        app.bus.subscribe(_state().topic, lambda m: None)
        app.bus.publish(_state())
        assert _wait(lambda: any(
            t["topic"] == _state().topic and t["listeners"] == 1
            and t["count"] == 1 for t in dev.snapshot()["topics"]))
        # The tap is not a listener of the app's, and is not listed.
        assert "/" not in [t["topic"] for t in dev.snapshot()["topics"]]
    finally:
        dev.close()
        app.bus.close()


class _Operator:
    def __init__(self):
        self.calls = []

    def describe(self):
        return {"mode": "bench", "modes": ["bench"], "capabilities": [],
                "estop": {"engaged": False, "reason": ""}, "log": []}

    def invoke(self, name, args): self.calls.append(("invoke", name, args))
    def set_mode(self, mode): self.calls.append(("mode", mode))
    def estop(self, engaged): self.calls.append(("estop", engaged))


def test_operator_actions_go_to_the_apps_own_adapter_and_nowhere_else():
    """The page draws an app's controls; it must not grow a second way
    to act. With no adapter there is nothing to operate."""
    app = _app()
    plain = DevInterface(app)
    assert plain.snapshot()["operator"] is None
    with pytest.raises(PermissionError):
        plain.operate({"op": "estop", "engaged": True})

    op = _Operator()
    dev = DevInterface(app, operator=op)
    assert dev.snapshot()["operator"]["mode"] == "bench"
    dev.operate({"op": "invoke", "name": "look_at", "args": {"pan": 90}})
    dev.operate({"op": "mode", "mode": "teleop"})
    dev.operate({"op": "estop", "engaged": True})
    assert op.calls == [("invoke", "look_at", {"pan": 90}),
                        ("mode", "teleop"), ("estop", True)]
    with pytest.raises(ValueError):
        dev.operate({"op": "format_disk"})
    # An adapter that breaks shows its error; the page stays up.
    op.describe = lambda: 1 / 0
    assert "ZeroDivisionError" in dev.snapshot()["operator"]["error"]
    app.bus.close()


def test_the_theme_has_one_source():
    from jaeger_os.app import ui

    tokens = ui.theme_tokens()
    assert tokens.startswith(":root") and "--accent:" in tokens


def test_the_bus_itself_says_who_talks_to_whom():
    """No node has to announce: the publisher is whoever called publish,
    the subscriber whoever owns the callback."""
    from jaeger_os.transport import topics as T

    class Talker:
        name = "talker"
        def __init__(self, bus): self.bus = bus
        def go(self): self.bus.publish(T.SpeechCommand(text="hi"))

    class Listener:
        def __init__(self, bus): bus.subscribe(T.SpeechCommand(text="").topic, self.on)
        def on(self, msg): pass

    app = _app()
    dev = DevInterface(app).attach()
    try:
        Listener(app.bus)
        Talker(app.bus).go()
        row = next(r for r in dev.snapshot()["topics"]
                   if r["topic"] == T.SpeechCommand(text="").topic)
        assert row["publishers"] == ["talker"]
        assert row["subscribers"] == ["Listener"]
    finally:
        dev.close()
    assert "publish" not in app.bus.__dict__   # the watch is removed


def test_a_node_can_say_what_it_is_made_of():
    """health()["inside"] reaches the map, so a node that holds several
    parts (a mind with hearing, a model and a voice) shows them on its card."""
    node = types.SimpleNamespace(health=lambda: {"inside": {"voice": "kokoro · mlx"}})
    app = _app()
    app.spec.nodes = [types.SimpleNamespace(
        id="mind", slot="", enabled=True, factory="pkg.mod:make", module="")]
    app.supervisor = types.SimpleNamespace(
        ls=lambda: [{"id": "mind", "state": "running"}],
        diagnose=lambda node_id: {}, node=lambda node_id: node)
    dev = DevInterface(app).attach()
    try:
        row = next(n for n in dev.snapshot()["nodes"] if n["id"] == "mind")
        assert row["inside"] == {"voice": "kokoro · mlx"}
    finally:
        dev.close()
