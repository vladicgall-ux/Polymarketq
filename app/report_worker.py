"""One bounded read-only PAPER report subprocess, with independent Python GIL.

The main loop retains live data, bot credentials and the single report lock.
Only the existing historical report collector executes here. No bot startup.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import sys

log = logging.getLogger(__name__)
TIMEOUT = 100
MAX_OUTPUT = 2 * 1024 * 1024


async def collect_isolated(path, now):
    root = Path(__file__).resolve().parents[1]
    # The report code uses the supplied database and cutoff. Do not copy tokens,
    # API credentials, proxies or other runtime configuration to the child.
    env = {k: os.environ[k] for k in ('PATH','LANG','LC_ALL','TZ','DAY_UTC_OFFSET_HOURS') if k in os.environ}
    env['PYTHON_DOTENV_DISABLED'] = '1'
    proc = await asyncio.create_subprocess_exec(
        sys.executable, '-B', '-m', 'app.report_worker', str(Path(path).resolve()), str(int(now)),
        cwd=str(root), env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out, err = await asyncio.wait_for(proc.communicate(),TIMEOUT)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        if proc.returncode is None:
            proc.kill()
        await proc.wait()
        raise
    if proc.returncode or len(out)>MAX_OUTPUT:
        raise RuntimeError(f'PAPER report worker failed (exit={proc.returncode})')
    if err:
        # Never pass subprocess output into a Telegram response.
        log.warning('PAPER report worker emitted diagnostics (%d bytes)',len(err))
    decoded=json.loads(out)
    if not isinstance(decoded,list) or not decoded or not all(isinstance(s,list) and len(s)==2 and all(isinstance(v,str) for v in s) for s in decoded):
        raise ValueError('invalid report sections')
    return [tuple(s) for s in decoded]


def main():
    if len(sys.argv)!=3:raise SystemExit(2)
    # Linux scheduling priority: the collector should yield CPU to live feeds.
    if hasattr(os,'nice'):
        try:os.nice(10)
        except OSError:pass
    from .reportall import collect
    data=collect(Path(sys.argv[1]),int(sys.argv[2]))
    sys.stdout.write(json.dumps(data,ensure_ascii=False,separators=(',',':')))


if __name__=='__main__':main()
