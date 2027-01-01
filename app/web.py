"""/ping (empty 204) and /health (errors only). Free Render sleeps without inbound traffic."""
from __future__ import annotations

import asyncio

import aiohttp
from aiohttp import web


def build_app(svc) -> web.Application:
    async def ping(_):
        return web.Response(status=204)

    async def health(_):  # always 200 so Render does not restart-loop on a broker outage
        errors = svc.errors()
        return web.json_response({"errors": errors} if errors else {"ok": True})

    async def self_ping(_):
        async def loop():
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as http:
                while True:
                    await asyncio.sleep(600)
                    try:
                        async with http.get(svc.cfg.render_external_url.rstrip("/") + "/ping"):
                            pass
                    except (aiohttp.ClientError, asyncio.TimeoutError):
                        pass

        task = asyncio.create_task(loop()) if svc.cfg.render_external_url else None
        yield
        if task:
            task.cancel()

    app = web.Application()
    app.cleanup_ctx.append(self_ping)
    app.add_routes([web.get("/ping", ping), web.get("/health", health), web.get("/", ping)])
    return app
