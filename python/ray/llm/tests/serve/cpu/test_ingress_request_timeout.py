import asyncio

import pytest

from ray.llm._internal.serve.core.ingress.ingress import (
    OpenAIHTTPException,
    router_request_timeout,
)


def test_ingress_request_deadlines():
    async def check():
        async with router_request_timeout(-1):
            await asyncio.sleep(0.01)

        with pytest.raises(OpenAIHTTPException) as error:
            async with router_request_timeout(0.001):
                await asyncio.sleep(0.05)
        assert error.value.status_code == 408

    asyncio.run(check())
