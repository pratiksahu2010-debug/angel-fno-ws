from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

from aiohttp import web

from .web import build_app
from .config import Config
from .service import Service


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    svc = await asyncio.to_thread(Service, cfg)
    runner = web.AppRunner(build_app(svc), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", cfg.port).start()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    worker = asyncio.create_task(svc.run())
    waiter = asyncio.create_task(stop.wait())
    done, _ = await asyncio.wait({worker, waiter}, return_when=asyncio.FIRST_COMPLETED)
    worker.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await worker
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
