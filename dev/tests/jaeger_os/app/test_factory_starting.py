"""Slow factories must not look dead to the supervisor watchdog."""
import threading
from jaeger_os.app.supervisor import ThreadHandle
from jaeger_os.app.manifest import NodeSpec
from jaeger_os.nodes.base import NodeState

class FakeNode:
    state=NodeState.RUNNING
    def __init__(self):self.done=threading.Event()
    def run(self):self.done.wait(2)
    def stop(self):self.state=NodeState.STOPPED;self.done.set()

def test_slow_factory_is_alive_and_constructed_once():
    entered=threading.Event();release=threading.Event();calls=[]
    def factory():
        calls.append(1);entered.set();release.wait(2);return FakeNode()
    handle=ThreadHandle(NodeSpec(id='slow'),factory)
    first=threading.Thread(target=handle.start);first.start();assert entered.wait(1)
    assert handle.alive() and handle.state()=='starting'
    second=threading.Thread(target=handle.start);second.start()
    release.set();first.join(2);second.join(2)
    assert calls==[1] and handle.alive()
    handle.stop();assert not handle.alive()

def test_factory_failure_does_not_stay_alive():
    def factory():raise RuntimeError('load failed')
    handle=ThreadHandle(NodeSpec(id='broken'),factory)
    import pytest
    with pytest.raises(RuntimeError):handle.start()
    assert not handle.alive()
