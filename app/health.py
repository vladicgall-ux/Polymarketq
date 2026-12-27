"""Low-overhead process and cgroup observations. Never inspect credentials or trading data."""
import asyncio
import logging
import os
from pathlib import Path
import time

log = logging.getLogger(__name__)


def _read(path):
    try:
        return path.read_text(encoding="ascii", errors="replace")
    except OSError:
        return ""


def _fields(path):
    result = {}
    for line in _read(path).splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1].isdigit():
            result[parts[0].rstrip(":")] = int(parts[1])
    return result


def _mib(raw):
    return f"{int(raw)/1048576:.1f}" if raw.isdigit() else "?"


def memory_summary(proc=Path("/proc/self"), cgroup=Path("/sys/fs/cgroup")):
    status = _fields(proc / "status")
    parts = []
    for field, label in (("VmRSS", "RSS"), ("VmHWM", "peak")):
        if field in status:
            parts.append(f"{label}={status[field]/1024:.1f}MiB")
    current = _read(cgroup / "memory.current").strip()
    if current.isdigit():
        limit = _read(cgroup / "memory.max").strip()
        maximum = "max" if limit == "max" else _mib(limit)+"MiB"
        parts.append(f"cgroup={_mib(current)}MiB/{maximum}")
        events = _fields(cgroup / "memory.events")
        for key in ("oom", "oom_kill"):
            if key in events:
                parts.append(f"{key}={events[key]}")
    return " ".join(parts) or "RAM unavailable"


class Health:
    def __init__(self):
        self.started = time.monotonic()
        self.latest = ""

    async def run(self):
        peak_lag = 0.
        last_log = self.started - 60
        while True:
            now = time.monotonic()
            if now - last_log >= 60 or (peak_lag >= 1 and now - last_log >= 10):
                memory = await asyncio.to_thread(memory_summary)
                self.latest = (f"pid={os.getpid()} uptime={int(now-self.started)}s {memory} "
                               f"loop_max={peak_lag*1000:.0f}ms tasks={len(asyncio.all_tasks())}")
                log.info("process %s", self.latest)
                peak_lag = 0.
                last_log = now
            deadline = time.monotonic()+1
            await asyncio.sleep(1)
            peak_lag = max(peak_lag, time.monotonic()-deadline)


def worker_finished(task):
    if task.cancelled():
        return
    name = task.get_coro().__qualname__
    error = task.exception()
    if error is not None:
        log.error("Background task failed: %s", name, exc_info=error)
    else:
        log.warning("Background task returned: %s", name)


async def supervise_critical(ui_run, critical_tasks):
    """Stop the process if a core PAPER worker exits; optional workers are separate.

    The host can restart the container rather than serving an apparently healthy
    Telegram interface after the engine or settlement/report outbox has died.
    """
    ui_task = asyncio.create_task(ui_run, name="telegram-ui")
    try:
        done, _ = await asyncio.wait((ui_task, *critical_tasks), return_when=asyncio.FIRST_COMPLETED)
        failed = next((task for task in critical_tasks if task in done), None)
        if failed is not None:
            # Worker cancellation or a clean return is equally unexpected.
            raise RuntimeError(f"Critical PAPER worker stopped: {failed.get_name()}")
        await ui_task
    finally:
        if not ui_task.done():
            ui_task.cancel()
        await asyncio.gather(ui_task, return_exceptions=True)
