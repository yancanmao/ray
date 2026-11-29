"""Exercise the dedicated two-replica, 96-block functional test deployment."""
import argparse
import asyncio
import json

import httpx


async def verify(origin, model):
    async with httpx.AsyncClient(base_url=origin, timeout=None, trust_env=False) as client:
        async def get(path):
            response = await client.get(path)
            response.raise_for_status()
            return response.json()

        async def release(program):
            response = await client.post("/programs/release", json={"program_id": program})
            response.raise_for_status()
            assert response.json()["released"]

        async def chat(program, messages):
            body = dict(model=model, messages=messages, max_tokens=6, temperature=0,
                        stream=True, program_id=program)
            chunks, usage, done = [], None, False
            async with client.stream("POST", "/v1/chat/completions", json=body) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    if line == "data: [DONE]":
                        done = True
                        break
                    event = json.loads(line[6:])
                    if event.get("usage"):
                        usage = event["usage"]
                    for choice in event["choices"]:
                        chunks.append(choice["delta"].get("content") or "")
            assert done and usage and usage["completion_tokens"] > 0 and any(chunks)
            return dict(text="".join(chunks), usage=usage)

        identity = await get("/migration-identity")
        assert identity["transport"]["timeout_seconds"] == -1
        assert identity["resume_timeout_adaptation"]["timeout_seconds"] == -1
        assert model in [item["id"] for item in (await get("/v1/models"))["data"]]
        assert not await get("/programs"), "Requires an unused experiment deployment"
        invalid = await client.post("/v1/chat/completions", json=[])
        assert invalid.status_code == 400
        ordinary = await client.post("/v1/chat/completions", json={
            "model": model, "messages": [{"role": "user", "content": "Name a color."}],
            "max_tokens": 6, "temperature": 0,
        })
        ordinary.raise_for_status()
        assert ordinary.json()["usage"]["completion_tokens"] and not await get("/programs")
        messages = [{"role": "user", "content": " blue" * 840 + " Name the color."}]
        held = []
        result = {"upstream_commit": identity["upstream_commit"], "responses": {},
                  "ordinary_usage": ordinary.json()["usage"], "invalid_status": invalid.status_code,
                  "transport": identity["transport"], "resume_timeout": identity["resume_timeout_adaptation"]}
        for n in range(20):
            program = f"accept-{n}"
            task = asyncio.create_task(chat(program, messages))
            while not task.done():
                status = await get("/scheduler-diagnostics")
                if any(row["program_id"] == program for row in status["waiting"]):
                    result["queued"] = status
                    break
                await asyncio.sleep(0.05)
            if "queued" in result:
                break
            result["responses"][program] = await task
            held.append(program)
        assert held and "queued" in result
        programs = await get("/programs")
        assert len({programs[p]["backend"] for p in held}) == 2
        result["before_release"] = programs
        for p in held:
            await release(p)
        result["responses"][program] = first = await task
        placed = (await get("/programs"))[program]
        followup = [*messages, {"role": "assistant", "content": first["text"]},
                    {"role": "user", "content": "Repeat that briefly."}]
        result["followup"] = await chat(program, followup)
        continued = (await get("/programs"))[program]
        assert continued["step_count"] == 2 and placed["backend"] == continued["backend"]
        result["resumed"], result["continued"] = placed, continued
        await release(program)
        result["final"] = await get("/scheduler-diagnostics")
        assert not result["final"]["waiting"] and not await get("/programs")
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--origin", required=True)
    parser.add_argument("--model-id", required=True)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(verify(args.origin, args.model_id)), indent=2))
