from dataclasses import dataclass, field
import time


@dataclass
class Runtime:
    started: float = field(default_factory=time.time)
    last_cycle: float = 0.0
    last_error: str = ""
    last_error_ts: float = 0.0
    blocked: str = ""
    snap: dict = field(default_factory=dict)   # asset -> краткая строка состояния
    skip: dict = field(default_factory=dict)   # asset -> причина последнего пропуска
    signal_ms: dict = field(default_factory=dict)  # asset -> last local event-to-decision latency
