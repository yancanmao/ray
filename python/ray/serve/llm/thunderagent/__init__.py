"""Ray Serve LLM model and ThunderAgent application builders for a fixed replica pool."""
from contextlib import asynccontextmanager
from urllib.parse import urlsplit


def build_model(args):
    """One addressable Ray LLMServer per Serve application and KV cache."""
    from ray import serve
    from ray.serve.llm import LLMConfig, build_llm_deployment
    from ray.serve.llm.deployment import LLMServer

    config = LLMConfig.model_validate(args)
    options = config.deployment_config
    if options.get("autoscaling_config") or options.get("num_replicas") != 1:
        raise ValueError("Each ThunderAgent model endpoint requires one fixed replica")
    if config.log_engine_metrics or config.engine_kwargs.get("disable_log_stats"):
        raise ValueError("Enable vLLM Prometheus metrics on the model replica")

    return build_llm_deployment(config, deployment_cls=serve.ingress()(LLMServer))


def controller_app(endpoints, scheduler_interval, metrics_interval):
    from .application import create_application

    app = create_application(endpoints, scheduler_interval=scheduler_interval,
                             metrics_interval=metrics_interval)
    router = app.state.upstream_router
    start = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with start(application):
            for endpoint, backend in router.backends.items():
                if not backend.cache_config or backend.cache_config.total_tokens_capacity <= 0:
                    raise RuntimeError(f"Missing vLLM cache capacity at {endpoint}/metrics")
            yield

    app.router.lifespan_context = lifespan
    # The pinned models handler uses /models. Ray LLMServer serves /v1/models.
    models = next(r for r in app.routes if getattr(r, "path", "") == "/v1/models")
    app.routes.remove(models)

    @app.get("/v1/models")
    async def list_models():
        return await router.proxy_get(endpoints[0], "/v1/models")

    return app


def build_controller(args):
    from ray import serve

    endpoints = args["backends"]
    if not isinstance(endpoints, list) or not endpoints:
        raise ValueError("Supply the fixed model application URLs")
    for endpoint in endpoints:
        url = urlsplit(endpoint)
        if (url.scheme not in ("http", "https") or not url.hostname or not url.path.strip("/")
                or url.username or url.password or url.query or url.fragment or endpoint.endswith("/")):
            raise ValueError("Expected a Serve origin and a model route prefix")

    actor_options = {}
    if node_ip := args.get("controller_node_ip"):
        actor_options["resources"] = {f"node:{node_ip}": 0.001}

    @serve.deployment(name="ThunderAgent", num_replicas=1, ray_actor_options=actor_options,
                      max_ongoing_requests=args.get("max_ongoing_requests", 256))
    @serve.ingress()
    class Controller:
        def __serve_build_asgi_app__(self):
            return controller_app(endpoints, args.get("scheduler_interval", 1.0),
                                  args.get("metrics_interval", 1.0))

    return Controller.bind()
