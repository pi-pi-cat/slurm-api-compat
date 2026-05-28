from collections import defaultdict


class MetricsRegistry:
    def __init__(self) -> None:
        self._counters: defaultdict[str, int] = defaultdict(int)

    def increment(self, name: str, amount: int = 1) -> None:
        self._counters[name] += amount

    def get(self, name: str) -> int:
        return self._counters[name]

    def render_text(self) -> str:
        lines = [
            f"{name} {value}"
            for name, value in sorted(self._counters.items())
        ]
        return "\n".join(lines) + ("\n" if lines else "")
