
import json
from collections import deque
from pathlib import Path


class Lineage:
    def __init__(self, nodes: dict[str, dict]):
        self.nodes = nodes
        self.by_name = {n["name"]: key for key, n in nodes.items()}
        self.children: dict[str, list[str]] = {k: [] for k in nodes}
        for key, node in nodes.items():
            for dep in node["depends_on"]:
                self.children.setdefault(dep, []).append(key)

    @classmethod
    def from_file(cls, path: Path) -> "Lineage":
        return cls(json.loads(Path(path).read_text())["nodes"])

    def key(self, name: str) -> str:
        if name in self.nodes:
            return name
        if name not in self.by_name:
            raise KeyError(f"{name!r} is not in the manifest")
        return self.by_name[name]

    def _walk(self, start: str, edges) -> list[str]:
        seen, order, queue = {start}, [], deque([start])
        while queue:
            for nxt in edges(queue.popleft()):
                if nxt not in seen:
                    seen.add(nxt)
                    order.append(nxt)
                    queue.append(nxt)
        return order

    def upstream(self, name: str) -> list[str]:
        return [self.nodes[k]["name"] for k in self._walk(self.key(name), lambda k: self.nodes[k]["depends_on"])]

    def downstream(self, name: str) -> list[str]:
        return [self.nodes[k]["name"] for k in self._walk(self.key(name), lambda k: self.children.get(k, []))]

    def sources_of(self, name: str) -> list[str]:
        return [n for n in self.upstream(name) if self.nodes[self.key(n)]["resource_type"] == "source"]

    def source_for_task(self, task_id: str) -> str | None:
        for node in self.nodes.values():
            if node["resource_type"] == "source" and node.get("task_id") == task_id:
                return node["name"]
        return None

    def kind(self, name: str) -> str:
        return self.nodes[self.key(name)]["resource_type"]
