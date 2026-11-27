"""devui — the dev interface every Jaeger app mounts.

An app has its normal UI and a dev view of itself. This is that dev
view, built ONCE here so it is the same in every app: which node fills
which slot and whether it is healthy, what is moving on the bus, and
(only where the app allows it) a way to put a test message on the bus.

It is a surface like any other, so mounting it is one manifest entry
and no app code:

    [[surface]]
    id = "dev"
    factory = "jaeger_os.app.devui:make_surface"
    enabled = false          # an app turns it on with its own --dev flag

    [config.devui]
    allow_publish = false    # the default, and the right one for a robot

The transport is plain HTTP on 127.0.0.1 rather than a Qt channel, so
the same page works in a Qt window, a Tauri shell, or a browser, and an
app with no GUI toolkit at all still gets it.

Publishing is OFF unless the app's config turns it on. On a physical
robot an arbitrary message on the bus can move a joint; reading is
always safe, writing is a decision each app makes for itself.
"""

from __future__ import annotations

import collections
import json
import pathlib
import secrets
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

import msgspec

from jaeger_os.transport import codec, topics

WEB = pathlib.Path(__file__).parent / "web"
TOKEN_MARK = "__JAEGER_DEV_TOKEN__"
SURFACE_REF = "jaeger_os.app.devui:make_surface"
LOG_HZ = 5     # most messages per second, per topic, kept for the log
_TYPES = {".html": "text/html", ".js": "text/javascript", ".css": "text/css",
          ".svg": "image/svg+xml", ".json": "application/json"}


def brief(value: Any, depth: int = 0) -> Any:
    """Shrink a payload to something a person can read in a log line.

    Bytes become their length and long strings/lists are cut, so a
    camera frame or an audio block never reaches the page."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<{len(value)} bytes>"
    if isinstance(value, str):
        return value if len(value) <= 400 else value[:400] + "…"
    if isinstance(value, dict):
        if depth > 4:
            return "{…}"
        return {str(k): brief(v, depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        if depth > 4:
            return "[…]"
        out = [brief(v, depth + 1) for v in value[:24]]
        if len(value) > 24:
            out.append(f"… {len(value) - 24} more")
        return out
    return value


def _fold(name: str) -> str:
    """"jetson-link", "JetsonLink", "JetsonLinkNode" -> "jetsonlink"."""
    name = name.lower().replace("-", "").replace("_", "")
    return name[:-4] if name.endswith("node") and len(name) > 4 else name


class DevInterface:
    """The state behind the dev page. Usable headless — no GUI needed."""

    def __init__(self, app: Any, *, allow_publish: bool = False,
                 operator: Any = None, ring: int = 400) -> None:
        self.app = app
        self.allow_publish = bool(allow_publish)
        #: The app's own operator controls, if it has any — see
        #: :func:`enable`. None means the page can watch but not operate.
        self.operator = operator
        self.token = secrets.token_urlsafe(16)
        self._lock = threading.Lock()
        self._seq = 0
        self._ring: collections.deque = collections.deque(maxlen=ring)
        # topic -> [count, last_t, window_t0, window_n, hz]
        self._stats: dict[str, list] = {}
        self._server: ThreadingHTTPServer | None = None
        self._attached = False
        self._pubs: dict[str, set] = {}     # topic -> who published it
        self._unwatch = lambda: None
        self._ids: dict[str, str] | None = None   # folded name -> node id

    # ── bus tap ──────────────────────────────────────────────────

    def attach(self) -> "DevInterface":
        if not self._attached and self.app.bus is not None:
            self.app.bus.subscribe("/", self._tap)   # "/" = every topic
            self._attached = True
            self._watch_publishers()
            catalog = getattr(self.app, "catalog", None)
            if catalog is not None:
                catalog.request_announce()   # we may be opened late
        return self

    # ── who talks to whom, observed ──────────────────────────────
    # Nodes that announce themselves are in the catalog; most do not
    # (JP01's predate it). So in dev mode the bus itself is watched:
    # whoever calls publish, and whoever owns each callback. That needs
    # nothing from the node, and it also shows the parts that are not
    # nodes at all — a console tab that publishes commands.

    def _label(self, obj: Any) -> str:
        if obj is self:
            return "dev view"
        try:
            name = getattr(obj, "name", None)
        except Exception:  # noqa: BLE001 — a property that raises
            name = None
        if not (isinstance(name, str) and name):
            name = type(obj).__name__
        return self._node_id(name)

    def _node_id(self, name: str) -> str:
        # A node's own name is often not its manifest id ("jetson-link",
        # "AudioNode", and the "BlackBox" helper inside the blackbox
        # node). Fold those onto the id, or the map shows one node twice.
        if self._ids is None:
            self._ids = {_fold(n.id): n.id for n in self.app.spec.nodes}
        return self._ids.get(_fold(name), name)

    def _watch_publishers(self) -> None:
        bus, inner = self.app.bus, self.app.bus.publish
        seen: dict[str, set] = self._pubs

        def publish(msg: Any) -> None:
            # ponytail: a frame walk per publish (~1 us), dev mode only.
            f = sys._getframe(1)
            for _ in range(6):
                if f is None:
                    break
                owner = f.f_locals.get("self")
                if owner is not None and owner is not bus:
                    seen.setdefault(msg.topic, set()).add(self._label(owner))
                    break
                f = f.f_back
            inner(msg)

        try:
            bus.publish = publish   # instance attribute; the class is untouched
            self._unwatch = lambda: bus.__dict__.pop("publish", None)
        except AttributeError:      # a bus with __slots__: no publisher names
            pass

    def _subscriber_names(self) -> dict[str, set]:
        """topic (or prefix) -> who owns the callbacks. InProcBus only;
        another transport simply yields nothing."""
        bus, out = self.app.bus, {}
        lock = getattr(bus, "_subs_lock", None)
        if lock is None:
            return out
        with lock:
            items = [(t, list(v)) for table in (bus._subscribers, bus._prefix_subs)
                     for t, v in table.items()]
        for topic, subs in items:
            for sub in subs:
                cb = getattr(sub, "callback", None)
                owner = getattr(cb, "__self__", None)
                if owner is self:
                    continue            # this view's own tap
                name = (self._label(owner) if owner is not None else
                        self._node_id(
                            getattr(cb, "__qualname__", "?").split(".")[0]))
                out.setdefault(topic, set()).add(name)
        return out

    def _tap(self, msg: Any) -> None:
        """Runs for EVERY message, so it only counts and stores a
        reference; turning a message into text waits for a reader."""
        topic, now = msg.topic, time.time()
        with self._lock:
            s = self._stats.get(topic)
            if s is None:
                s = self._stats[topic] = [0, now, now, 0, 0.0]
            s[0] += 1
            s[1] = now
            s[3] += 1
            if now - s[2] >= 1.0:
                s[4] = s[3] / (now - s[2])
                s[2], s[3] = now, 0
            # Every message is COUNTED; the log keeps the first LOG_HZ
            # of each topic per second, or a 260-packet/s video stream
            # would push the one e-stop you are looking for out of the
            # ring in a second. A budget, not a minimum gap: a request
            # and its reply 2 ms apart must both be kept.
            if s[3] <= LOG_HZ and not codec.is_binary_topic(topic):
                self._seq += 1
                self._ring.append((self._seq, now, topic, msg))

    # ── what the page reads ──────────────────────────────────────

    def snapshot(self, after: int = 0) -> dict:
        app, spec = self.app, self.app.spec
        now = time.time()
        with self._lock:
            stats = {t: list(s) for t, s in self._stats.items()}
            recent = [r for r in self._ring if r[0] > after]
            seq = self._seq
        catalog = getattr(app, "catalog", None)
        metas = catalog.nodes() if catalog is not None else {}
        graph = catalog.topics() if catalog is not None else {}
        sup = getattr(app, "supervisor", None)
        rows = {r["id"]: r for r in sup.ls()} if sup is not None else {}

        nodes = []
        for n in spec.nodes:
            row, meta = rows.get(n.id, {}), metas.get(n.id)
            error, inside = "", {}
            if sup is not None and n.id in rows:
                try:
                    error = sup.diagnose(n.id).get("last_error", "")
                    # A node may say what it is made of: health()["inside"]
                    # is {part: one line}, shown on its card in the map.
                    inside = dict(sup.node(n.id).health().get("inside") or {})
                except Exception:  # noqa: BLE001 — a dev view never raises
                    pass
            nodes.append({
                "id": n.id, "slot": n.slot, "enabled": n.enabled,
                "source": (n.factory.split(":")[0] or n.module or n.slot),
                "package": getattr(n, "package", ""),
                "state": row.get("state", "disabled" if not n.enabled
                                 else "not built"),
                "uptime_s": row.get("uptime_s"),
                "restarts": row.get("restarts", 0),
                "health_age_s": row.get("health_age_s"),
                "error": error,
                "inside": {str(k): str(v) for k, v in inside.items()},
                "publishes": list(getattr(meta, "publishes", []) or []),
                "subscribes": list(getattr(meta, "subscribes", []) or []),
            })

        # What the BUS knows, as opposed to what nodes announce: how many
        # callbacks are attached to each topic, and how many messages a
        # slow one has dropped. Works for any node, announced or not.
        bus_stats = getattr(app.bus, "stats", None)
        bus_stats = bus_stats() if callable(bus_stats) else {}
        prefixes = {t: v for t, v in bus_stats.items()
                    if t.endswith("/") and t != "/"}   # "/" is this tap

        subs_seen = self._subscriber_names()
        pubs_seen = {t: set(v) for t, v in list(self._pubs.items())}

        names = sorted((set(stats) | set(graph) | set(bus_stats))
                       - set(prefixes) - {"/"})
        topic_rows = []
        for t in names:
            s, g, b = stats.get(t), graph.get(t, {}), bus_stats.get(t, {})
            silent = s is None or now - s[1] > 2.0
            topic_rows.append({
                "topic": t, "count": s[0] if s else 0,
                "hz": 0.0 if silent else round(s[4], 1),
                "age_s": None if s is None else round(now - s[1], 1),
                "binary": codec.is_binary_topic(t),
                "listeners": b.get("subscribers", 0) + sum(
                    v["subscribers"] for p, v in prefixes.items()
                    if t.startswith(p)),
                "dropped": b.get("dropped", 0),
                "publishers": sorted(set(g.get("publishers", []))
                                     | pubs_seen.get(t, set())),
                "subscribers": sorted(
                    set(g.get("subscribers", [])).union(*(
                        v for p, v in subs_seen.items()
                        if p == t or (p.endswith("/") and t.startswith(p))))),
            })

        messages = []
        for n, t, topic, msg in recent:
            try:
                body = brief(msgspec.to_builtins(
                    msg, builtin_types=(bytes, bytearray, memoryview)))
            except Exception as exc:  # noqa: BLE001
                body = {"unreadable": str(exc)}
            messages.append({"seq": n, "t": t, "topic": topic, "body": body})

        return {
            "app": {"name": spec.name, "id": spec.id, "version": spec.version,
                    "bus": spec.bus.backend, "mode": spec.mode},
            "allow_publish": self.allow_publish,
            # False when no node has announced what it talks to (an app
            # whose nodes predate the bus catalog). The page then shows
            # "unknown" rather than claiming a topic has no publisher.
            "graph_known": bool(metas or pubs_seen or subs_seen),
            "operator": self._describe_operator(),
            "nodes": nodes, "topics": topic_rows,
            "messages": messages, "seq": seq, "now": now,
        }

    def _describe_operator(self) -> dict | None:
        if self.operator is None:
            return None
        try:
            return self.operator.describe()
        except Exception as exc:  # noqa: BLE001 — a dev view never raises
            return {"error": f"{type(exc).__name__}: {exc}"}

    # ── what the page may do ─────────────────────────────────────

    def operate(self, req: dict) -> None:
        """One operator action, handed to the app's own adapter — which
        publishes exactly what the app's native controls publish, so it
        passes the same gates and gains no authority of its own."""
        if self.operator is None:
            raise PermissionError("this app exposes no operator controls here")
        op = req.get("op")
        if op == "estop":
            self.operator.estop(bool(req.get("engaged", True)))
        elif op == "mode":
            self.operator.set_mode(str(req["mode"]))
        elif op == "invoke":
            self.operator.invoke(str(req["name"]), dict(req.get("args") or {}))
        else:
            raise ValueError(f"unknown operator action {op!r}")

    def publish(self, topic: str, body: dict) -> None:
        """Put one message on the bus, validated against the topic's
        own schema. Refused unless the app opted in."""
        if not self.allow_publish:
            raise PermissionError(
                "publishing is off for this app ([config.devui] allow_publish)")
        if codec.is_binary_topic(topic):
            raise ValueError(f"{topic} carries binary payloads")
        cls = topics.class_for_topic(topic)
        self.app.bus.publish(msgspec.convert(dict(body), type=cls))

    # ── serving ──────────────────────────────────────────────────

    def serve(self) -> str:
        """Start the local page. Returns its URL."""
        self.attach()
        if self._server is None:
            dev = self

            class Handler(_Handler):
                owner = dev

            self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            threading.Thread(target=self._server.serve_forever,
                             name="devui-http", daemon=True).start()
        return f"http://127.0.0.1:{self._server.server_port}/"

    def close(self) -> None:
        if self._attached:
            try:
                self.app.bus.unsubscribe("/", self._tap)
            except Exception:  # noqa: BLE001
                pass
            self._attached = False
            self._unwatch()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


class _Handler(BaseHTTPRequestHandler):
    owner: DevInterface

    def log_message(self, *args: Any) -> None:  # quiet: this is polled
        pass

    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, obj: Any) -> None:
        self._send(code, json.dumps(obj, default=str).encode(),
                   "application/json")

    def _local(self) -> bool:
        # The Host check is what stops another site reaching this port
        # by pointing a hostname of its own at 127.0.0.1.
        port = self.server.server_port
        return self.headers.get("Host", "") in (
            f"127.0.0.1:{port}", f"localhost:{port}")

    def do_GET(self) -> None:  # noqa: N802
        if not self._local():
            return self._json(403, {"error": "local only"})
        url = urlparse(self.path)
        if url.path == "/api/snapshot":
            try:
                after = int(parse_qs(url.query).get("after", ["0"])[0])
            except ValueError:
                after = 0
            return self._json(200, self.owner.snapshot(after))
        rel = url.path.lstrip("/") or "index.html"
        path = (WEB / rel).resolve()
        if not path.is_relative_to(WEB.resolve()) or not path.is_file():
            return self._json(404, {"error": "not found"})
        data = path.read_bytes()
        if path.name == "index.html":
            data = data.replace(TOKEN_MARK.encode(),
                                self.owner.token.encode())
        self._send(200, data, _TYPES.get(path.suffix,
                                         "application/octet-stream"))

    def do_POST(self) -> None:  # noqa: N802
        # The token is in the page we served, so only that page has it.
        if not self._local() or not secrets.compare_digest(
                self.headers.get("X-Jaeger-Dev", ""), self.owner.token):
            return self._json(403, {"error": "forbidden"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            req = json.loads(self.rfile.read(size) or b"{}")
            if self.path == "/api/publish":
                self.owner.publish(req["topic"], req.get("body") or {})
            elif self.path == "/api/operator":
                self.owner.operate(req)
            elif self.path == "/api/announce":
                self.owner.app.catalog.request_announce()
            else:
                return self._json(404, {"error": "not found"})
        except PermissionError as exc:
            return self._json(403, {"error": str(exc)})
        except Exception as exc:  # noqa: BLE001 — report it to the page
            return self._json(400, {"error": f"{type(exc).__name__}: {exc}"})
        self._json(200, {"ok": True})


class _Surface:
    def __init__(self, dev: DevInterface, window: Any) -> None:
        self.dev, self.window, self.url = dev, window, dev.serve()

    def close(self) -> None:
        if self.window is not None:
            try:
                self.window.close()
            except Exception:  # noqa: BLE001
                pass
            self.window = None
        self.dev.close()


def enable(app: Any, *, allow_publish: bool = False,
           operator: Any = None) -> None:
    """Turn the dev interface on for this run. Call before ``run()``.

    This is the whole of what an app writes to get a ``--dev`` flag:

        if args.dev:
            devui.enable(app)

    ``allow_publish`` is the app's own default; ``[config.devui]
    allow_publish`` in its manifest still decides if it is set.

    ``operator`` adds an Operate panel: the app's OWN controls (mode,
    e-stop, its declared capabilities), drawn by the shared page. It is a
    factory ``fn(app) -> adapter``, called once the bus exists, and the
    adapter is duck-typed:

        describe() -> {"mode", "modes", "estop": {"engaged", "reason"},
                       "capabilities": [{"name", "summary", "available",
                                         "params": [{"name", "type", "min",
                                                     "max", "choices",
                                                     "default"}]}],
                       "log": [str]}
        invoke(name, args)   set_mode(mode)   estop(engaged)
    """
    from jaeger_os.app.manifest import SurfaceSpec

    app.devui_allow_publish = bool(allow_publish)
    app.devui_operator = operator
    if not any(s.factory == SURFACE_REF for s in app.spec.surfaces):
        app.spec.surfaces.append(SurfaceSpec(id="dev", factory=SURFACE_REF))
    for s in app.spec.surfaces:
        if s.factory == SURFACE_REF:
            s.enabled = True


def make_surface(ctx: Any, spec: Any) -> _Surface:
    """Surface factory: serve the dev page and show it.

    In a Qt app it opens as a window of the app. Anywhere else it opens
    in the browser, so a headless app still has a dev view."""
    cfg = (getattr(ctx, "config", None) or {}).get("devui") or {}
    make_operator = getattr(ctx, "devui_operator", None)
    dev = DevInterface(
        ctx, operator=make_operator(ctx) if make_operator else None,
        allow_publish=cfg.get(
            "allow_publish", getattr(ctx, "devui_allow_publish", False)))
    url, window = dev.serve(), None
    try:
        from PySide6.QtWidgets import QApplication

        from jaeger_os.app.ui import open_window
        if QApplication.instance() is not None:
            window = open_window(url, f"{ctx.spec.name} — Dev",
                                 log_prefix="devui")
            window.show()
    except ImportError:
        window = None
    if window is None and cfg.get("open_browser", True):
        import webbrowser
        webbrowser.open(url)
    print(f"[devui] {ctx.spec.name} dev interface: {url}", flush=True)
    return _Surface(dev, window)


__all__ = ["DevInterface", "enable", "make_surface", "brief"]
