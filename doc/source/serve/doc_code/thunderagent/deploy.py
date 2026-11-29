"""Deploy on an existing, dedicated Ray cluster. Run on the head with two free GPUs."""
import argparse

import ray
from ray import serve

from ray.serve.llm.thunderagent import build_controller, build_model


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-source", required=True)
    parser.add_argument("--model-id", required=True)
    parser.add_argument("--replicas", type=int, default=2)
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--controller-on-head", action="store_true",
                        help="Place the CPU controller on the head-only HTTP ingress node")
    parser.add_argument("--scheduler-interval", type=float, default=1.0,
                        help="Seconds between upstream scheduling checks")
    parser.add_argument("--max-model-len", type=int, default=8192)
    parser.add_argument("--num-gpu-blocks-override", type=int)
    parser.add_argument("--batch-invariant", action="store_true",
                        help="Enable vLLM batch-invariant generation in model replicas")
    args = parser.parse_args()
    if args.replicas < 1:
        parser.error("--replicas must be positive")
    if not 0 < args.scheduler_interval < float("inf"):
        parser.error("--scheduler-interval must be positive and finite")
    ray.init(address="auto")
    head = ray.util.get_node_ip_address()
    serve.start(proxy_location="HeadOnly", http_options={
        # Ray 2.60 direct ingress passes this value to asyncio.wait.
        # None implements the project's -1 (unlimited) business deadline.
        "host": "0.0.0.0", "port": args.port, "request_timeout_s": None,
    })
    engine = {"max_model_len": args.max_model_len, "enforce_eager": True,
              "enable_prefix_caching": True, "disable_log_stats": False,
              "distributed_executor_backend": "ray"}
    if args.num_gpu_blocks_override is not None:
        engine["num_gpu_blocks_override"] = args.num_gpu_blocks_override
    endpoints = []
    for index in range(args.replicas):
        prefix = f"/thunder-model-{index}"
        model = build_model({
            "model_loading_config": {"model_id": args.model_id, "model_source": args.model_source},
            "engine_kwargs": engine, "log_engine_metrics": False,
            "runtime_env": {"env_vars": {"VLLM_BATCH_INVARIANT": "1"}} if args.batch_invariant else {},
            "deployment_config": {"num_replicas": 1},
        })
        serve.run(model, name=f"thunder-model-{index}", route_prefix=prefix)
        endpoints.append(f"http://{head}:{args.port}{prefix}")
    controller_args = {"backends": endpoints, "scheduler_interval": args.scheduler_interval}
    if args.controller_on_head:
        controller_args["controller_node_ip"] = head
    controller = build_controller(controller_args)
    serve.run(controller, name="thunderagent", route_prefix="/")


if __name__ == "__main__":
    main()
