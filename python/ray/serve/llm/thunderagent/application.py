"""Thin lifecycle binding to pinned upstream; no scheduling policy replacement.

Install the pinned official package or put its checkout on PYTHONPATH.
The legacy controller remains a separate implementation until CLI cutover is
explicitly tested. This module does not claim hardware equivalence.
"""
import hashlib
import inspect
import json
from contextlib import asynccontextmanager
from pathlib import Path

PIN = '7ddc8610270e56d3b109eed8796b3a4360fc67c9'

def create_application(backend, *, scheduler_interval=5.0, metrics_interval=5.0, scheduling_enabled=True, transport_mode=None):
    from fastapi import FastAPI, Request
    from fastapi.responses import JSONResponse
    from ThunderAgent import Config, MultiBackendRouter, register_routes, set_config
    from .source_hashes import SOURCE_HASHES
    import ThunderAgent
    source_root = Path(ThunderAgent.__file__).parent
    loaded = []
    for relative, expected in SOURCE_HASHES.items():
        path = source_root / relative
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != expected:
            raise RuntimeError(f'Pinned upstream source mismatch: {relative}')
        loaded.append({'file':str(path),'sha256':actual})
    backends = [backend] if isinstance(backend, str) else list(backend)
    if not backends or len(set(backends)) != len(backends):
        raise ValueError('Distinct model endpoints required')
    config = Config(backends=backends, router_mode='tr' if scheduling_enabled else 'default', backend_type='vllm',
                    metrics_enabled=True, metrics_interval=metrics_interval,
                    scheduler_interval=scheduler_interval, acting_token_weight=1.0)
    set_config(config)
    router = MultiBackendRouter(config.backends, scheduling_enabled=scheduling_enabled,
                                scheduler_interval=scheduler_interval, backend_type='vllm',
                                acting_token_weight=1.0, use_acting_token_decay=False)
    from .resume_timeout import install_resume_timeout
    resume_timeout = install_resume_timeout(router, -1)
    identity = {'resume_timeout_adaptation': resume_timeout,'implementation':'pinned-official-thin-adapter','upstream_commit':PIN,
                'router_class':type(router).__module__+'.'+type(router).__qualname__,
                'router_file':inspect.getfile(type(router)), 'backends':list(router.backends),
                'scheduler_interval_seconds':scheduler_interval,'metrics_interval_seconds':metrics_interval,
                'scheduling_enabled':scheduling_enabled,'acting_token_weight':1.0,'use_acting_token_decay':False,'loaded_sources':loaded}
    @asynccontextmanager
    async def lifespan(app):
        from .transport import configure_transport
        transport = await configure_transport(router, transport_mode)
        import json
        print(json.dumps({'effective_router_transport': transport}), flush=True)
        identity['transport']=transport
        await router.start()
        try:
            assert list(router.backends)==backends
            print(json.dumps({'runtime_identity':identity}),flush=True)
            yield
        finally:
            await router.stop()
    app=FastAPI(lifespan=lifespan)
    register_routes(app,router,config)
    # Wrap only the HTTP boundary. Identified programs use the exact upstream
    # endpoint; ordinary requests create no Program/Event/queue entries.
    completion_route = next(route for route in app.routes
                            if getattr(route, 'path', None) == '/v1/chat/completions')
    official_completion = completion_route.endpoint
    app.routes.remove(completion_route)
    @app.post('/v1/chat/completions')
    async def completion(request: Request):
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({'detail':'Invalid JSON'}, status_code=400)
        if not isinstance(payload, dict):
            return JSONResponse({'detail':'JSON object required'}, status_code=400)
        extra = payload.get('extra_body')
        identified = ('program_id' in payload or
                      isinstance(extra, dict) and 'program_id' in extra or
                      bool(request.headers.get('x-session-id')))
        if identified:
            return await official_completion(request)
        # Preserve upstream weight-sync gate even for the ordinary bypass.
        await router._weight_sync_event.wait()
        return await router.proxy_request(router.select_backend_for_new_program_default(), payload)
    identity['ordinary_request_policy'] = 'untracked upstream forwarding; no Program entries'
    app.state.upstream_router=router
    from .diagnostics import register_scheduler_diagnostics
    register_scheduler_diagnostics(app, router)
    app.state.runtime_identity=identity
    @app.get('/migration-identity')
    async def migration_identity():
        return identity
    return app

