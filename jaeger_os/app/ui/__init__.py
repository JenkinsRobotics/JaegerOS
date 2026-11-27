"""ui — the shared pieces of a Jaeger app's web UI.

  * ``theme.css``    the colour tokens, one copy for every app
  * ``open_window``  a web page as a window of a Qt app

The page is the app's own, served from 127.0.0.1, so the window is
locked to that origin: a link or a redirect cannot turn an operator
console into a browser pointed somewhere else.
"""

from __future__ import annotations

import pathlib
from typing import Any
from urllib.parse import urlparse

THEME = pathlib.Path(__file__).parent / "theme.css"


def theme_tokens() -> str:
    """The ``:root { … }`` rule, for an app that tests its copy against it."""
    text = THEME.read_text()
    return text[text.index(":root"):].strip()


def open_window(url: str, title: str, *, size: tuple[int, int] = (1180, 760),
                min_size: tuple[int, int] | None = None,
                log_prefix: str = "ui",
                channel: dict[str, Any] | None = None) -> Any:
    """Build a window of the running Qt app showing ``url``. Call
    ``.show()`` on the result.

    ``channel`` maps names to QObjects the page can call (a QWebChannel).
    It is registered BEFORE the page loads, which is the only order in
    which the page reliably finds it.

    Raises ImportError where Qt WebEngine is missing, so a caller can
    fall back to the system browser."""
    from PySide6.QtCore import QUrl
    from PySide6.QtWebEngineCore import QWebEnginePage
    from PySide6.QtWebEngineWidgets import QWebEngineView

    origin = urlparse(url)

    class Page(QWebEnginePage):
        def javaScriptConsoleMessage(self, level, message, line, source):
            print(f"[{log_prefix}] {source}:{line}: {message}", flush=True)

        def acceptNavigationRequest(self, target, kind, main):
            return target.scheme() == "about" or (
                target.scheme() == origin.scheme
                and target.host() == origin.hostname
                and target.port() == origin.port)

    view = QWebEngineView()
    page = Page(view)
    view.setPage(page)
    if channel:
        from PySide6.QtWebChannel import QWebChannel
        view.channel = QWebChannel(page)      # kept alive with the view
        for name, obj in channel.items():
            view.channel.registerObject(name, obj)
        page.setWebChannel(view.channel)
    view.setWindowTitle(title)
    view.resize(*size)
    if min_size:
        view.setMinimumSize(*min_size)
    view.setUrl(QUrl(url))
    return view


__all__ = ["THEME", "theme_tokens", "open_window"]
