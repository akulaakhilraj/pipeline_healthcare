import copy
from types import SimpleNamespace

import pytest

from pipeline_doctor.demo import build_demo
from pipeline_doctor.doctor import Doctor


@pytest.fixture(scope="session")
def demo_dir(tmp_path_factory):
    return build_demo(tmp_path_factory.mktemp("demo"))


@pytest.fixture(scope="session")
def doctor(demo_dir):
    return Doctor.open(demo_dir)


def text(t):
    return SimpleNamespace(type="text", text=t)


def tool_use(id_, name, input_):
    return SimpleNamespace(type="tool_use", id=id_, name=name, input=input_)


class ScriptedClaude:
    """Plays back a fixed list of responses and keeps what it was sent, like a recorded conversation."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.sent = []
        self.messages = self

    def create(self, **kwargs):
        self.sent.append(copy.deepcopy(kwargs))
        content = self.responses.pop(0)
        stop = "tool_use" if any(b.type == "tool_use" for b in content) else "end_turn"
        return SimpleNamespace(content=content, stop_reason=stop)
