import pytest
from aiohttp.test_utils import TestClient, TestServer

from app.web import build_app


class StubService:
    class Config:
        render_external_url = ""

    cfg = Config()

    def __init__(self, errors):
        self._errors = errors

    def errors(self):
        return self._errors


@pytest.mark.asyncio
async def test_health_is_compact_and_identifies_component():
    client = TestClient(TestServer(build_app(StubService([
        "unresolved symbols: ICICIPRULI: no unexpired NFO future in instrument master"
    ]))))
    await client.start_server()
    try:
        response = await client.get("/health")
        body = await response.json()
        assert response.status == 200
        assert body == {
            "ok": False,
            "status": "degraded",
            "errors": [{
                "component": "instrument_mapping",
                "code": "UNRESOLVED_SYMBOLS",
                "detail": "unresolved symbols: ICICIPRULI: no unexpired NFO future in instrument master",
            }],
        }
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_health_healthy_and_ping_unchanged():
    client = TestClient(TestServer(build_app(StubService([]))))
    await client.start_server()
    try:
        response = await client.get("/health")
        assert await response.json() == {"ok": True, "status": "healthy", "errors": []}
        ping = await client.get("/ping")
        assert ping.status == 204
        assert await ping.read() == b""
    finally:
        await client.close()

 
@pytest.mark.asyncio
async def test_symbols_endpoint_reports_each_underlying():
    class SymbolService(StubService):
        def symbol_status(self):
            return {
                "configured": 2,
                "mapped": 2,
                "warmed": 2,
                "evaluated": 1,
                "counts_by_status": {"evaluated": 1, "waiting_for_tick": 1},
                "symbols": [
                    {"symbol": "RELIANCE", "status": "evaluated"},
                    {"symbol": "SBIN", "status": "waiting_for_tick"},
                ],
            }

    client = TestClient(TestServer(build_app(SymbolService([]))))
    await client.start_server()
    try:
        response = await client.get("/symbols")
        body = await response.json()
        assert response.status == 200
        assert body["configured"] == 2
        assert body["evaluated"] == 1
        assert [item["symbol"] for item in body["symbols"]] == ["RELIANCE", "SBIN"]
        assert body["symbols"][1]["status"] == "waiting_for_tick"
    finally:
        await client.close()
