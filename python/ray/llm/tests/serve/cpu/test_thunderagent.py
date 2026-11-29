"""Ray-pool construction must preserve scheduler identity and fail closed on missing KV."""
import asyncio
from unittest.mock import AsyncMock

import pytest

from ray.serve.llm.thunderagent import controller_app, build_controller


def test_reject_duplicate_model_slot():
    pytest.importorskip("ThunderAgent")
    with pytest.raises(ValueError, match="Distinct model endpoints"):
        controller_app(["http://head/slot-0"] * 2, 1, 1)


def test_model_metrics_required_before_ingress_is_ready():
    asyncio.run(check_startup())


async def check_startup():
    pytest.importorskip("ThunderAgent")
    endpoints = ["http://head/slot-0", "http://head/slot-1"]
    app = controller_app(endpoints, 1, 1)
    router = app.state.upstream_router
    assert list(router.backends) == endpoints
    router.start = AsyncMock()
    router.stop = AsyncMock()
    try:
        with pytest.raises(RuntimeError, match="Missing vLLM cache capacity"):
            async with app.router.lifespan_context(app):
                pytest.fail("Traffic accepted without a measured cache")
        router.stop.assert_awaited_once()
    finally:
        await router.client.aclose()


@pytest.mark.parametrize("endpoint", ["http://head", "ftp://head/model", "http://head/model?slot=2"])
def test_controller_rejects_invalid_model_endpoint(endpoint):
    with pytest.raises(ValueError, match="model route prefix"):
        build_controller({"backends": [endpoint]})
