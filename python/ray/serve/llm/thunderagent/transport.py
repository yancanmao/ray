"""Explicit transport diagnostic shared by upstream and thin adapter.

No request retries or upstream source changes. Default keeps upstream client.
"""
import os

async def configure_transport(router, mode=None):
    if mode is None:
        mode = os.environ.get('EXPERIMENT_ROUTER_TRANSPORT', 'upstream-default')
    if mode not in ('upstream-default', 'no-keepalive'):
        raise ValueError('Unknown router transport: ' + mode)
    import httpx
    if mode == 'upstream-default':
        router.client.timeout = httpx.Timeout(None)
    else:
        await router.client.aclose()
        router.client = httpx.AsyncClient(timeout=None,
            limits=httpx.Limits(max_connections=None, max_keepalive_connections=0))
    return {'mode': mode, 'timeout_seconds': -1, 'request_retries': 0,
            'max_connections': None,
            'max_keepalive_connections': 0 if mode == 'no-keepalive' else None}
