# ThunderAgent in Ray Serve LLM

The request path is 客户端 → 限流层 → 模型. Ray Serve hosts one CPU deployment with the pinned ThunderAgent scheduler and one single-replica LLMServer application per GPU. Each model route serves both the native vLLM metrics and OpenAI generation traffic. A scheduling decision therefore names the KV cache that will actually serve the request. The controller uses the model route over the cluster-local Serve HTTP proxy. Use a private experiment cluster with these routes reachable from the controller.

Install this Ray fork and the optional ThunderAgent dependency on all nodes: `pip install git+https://github.com/ThunderAgent-org/ThunderAgent.git@7ddc8610270e56d3b109eed8796b3a4360fc67c9`. Use a Ray Serve LLM 2.60 environment with CUDA, vLLM, model weights and two GPUs. For the paired benchmark configuration, source
`doc/source/serve/doc_code/thunderagent/haproxy-env.sh` in the environment that starts each
dedicated Ray node. On the head, source it again before launching the driver:

```sh
. doc/source/serve/doc_code/thunderagent/haproxy-env.sh
python doc/source/serve/doc_code/thunderagent/deploy.py --model-source /models/Qwen2.5-0.5B-Instruct \
  --model-id qwen --replicas 2 --batch-invariant --controller-on-head \
  --scheduler-interval 0.5 --max-model-len 1024 --num-gpu-blocks-override 96
python doc/source/serve/doc_code/thunderagent/verify.py --origin http://127.0.0.1:8000 --model-id qwen
```

The 96-block setting makes a queue observable in a small functional test. The verification client uses the public chat API, checks streaming and usage, observes a queued program, releases capacity, sends a second turn using the first generated answer and releases all its programs. Run it against a fresh experiment deployment. Omit the block override when deploying with normal model capacity.

Use a distinct `program_id` or `X-Session-ID` for each multi-turn client. After the last response, POST `{"program_id":"..."}` to `/programs/release`. Ordinary chat requests bypass program tracking. `/scheduler-diagnostics` shows queue and capacity per backend. Admission state lives in one controller replica. Restarting it loses in-memory program state. The example uses fixed membership and assumes each logical model slot keeps the same capacity throughout the run.

Ray 2.60 also supports HAProxy direct ingress. For this mode install the matching
Ray Serve HAProxy dependency on every node, then source
`doc/source/serve/doc_code/thunderagent/haproxy-env.sh` before starting each Ray node and the
deployment driver. The example disables HAProxy timeouts and retries. At the
Serve API boundary it passes `request_timeout_s=None` for an unlimited request
deadline. A literal `-1` at that boundary caused direct ingress to return HTTP
408 immediately on Ray 2.60.0.

For comparisons that require identical generated text across different batches,
pass `--batch-invariant` to the deployment and start the standalone reference
with `VLLM_BATCH_INVARIANT=1`. The flag sets the vLLM environment in each Ray
model deployment, including its GPU workers. Measure performance with the same
setting on both sides. The dual-A6000 test used 128 concurrent three-turn
programs, 64 concurrent mini-swe-agent tasks and a controlled pause/resume case.
[9455 paired benchmark results](https://github.com/vLLM-HUST/vllm-hust-benchmark/pull/799)

The 9455 closed-loop acceptance placed the CPU controller on the head-only HTTP
ingress node using `--controller-on-head`, with a 0.5-second upstream scheduler
interval and a 1-second metrics interval. Each model replica owned a 32,768-token
cache (2,048 blocks); the benchmark used 8,192 as the maximum model length.
For an identical-history comparison, initialize both tool environments with the
same Git revision and file timestamps. File timestamps are visible to agent
commands such as `ls -la`.

The [SWE-bench Verified benefit benchmark](https://github.com/vLLM-HUST/vllm-hust-benchmark/pull/800)
compares this integration with direct Ray model slots and native vLLM. It includes
held-out patch grading, high-concurrency paired runs with identical agent actions,
engine KV and prefix-cache metrics, and a separate cohort of 28 distinct issues.

Development of the configuration-selected adapter is tracked separately in
[the program placement interface and acceptance stages](program_placement/DESIGN.md).
