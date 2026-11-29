"""Run with the example wheel installed on the driver and Serve workers."""
import time
from uuid import uuid4

import pytest
import ray
from ray import serve
from ray.serve.exceptions import RequestCancelledError


@ray.remote(num_cpus=0)
class Witness:
    def __init__(self):
        self.records = {}
        self.blocked = True

    def select_replica(self, request):
        if len(request.candidates) != 2:
            return None
        target = request.candidates[int(request.program_id == "right")]
        if request.program_id == "blocked" and self.blocked:
            target = "departed-replica"
        self.records.setdefault(request.program_id, {})[request.request_id] = target
        return target

    def snapshot(self):
        return self.records

    def unblock(self):
        self.blocked = False


@serve.deployment(num_replicas=2, ray_actor_options={"num_cpus": 0})
class EchoReplica:
    def __call__(self):
        return serve.get_replica_context().replica_id.to_full_id_str()


@ray.remote(num_cpus=0)
class FreshCaller:
    def query(self):
        handle = serve.get_deployment_handle("EchoReplica", app_name="placement")
        return handle.options(session_id="native").remote().result(timeout_s=20)


def test_live_placement():
    # Administrative deadlines bound this test even if a regression deadlocks it.
    ray.init(address="local", num_cpus=2, include_dashboard=False)
    try:
        serve.start(proxy_location="Disabled")
        name = "placement-" + uuid4().hex
        ns = "rtc-placement-test"
        config = {
            "request_router_class": "rtc_serve_placement.ProgramPlacementRouter",
            "request_router_kwargs": {"actor_name": name, "actor_namespace": ns},
        }
        app = EchoReplica.options(request_router_config=config).bind()
        handle = serve.run(app, name="placement", route_prefix=None)
        left = handle.options(session_id="left")
        right = handle.options(session_id="right")
        first = left.remote()
        # The provider is absent. No replica may execute the identified request.
        with pytest.raises(TimeoutError):
            first.result(timeout_s=0.3)
        witness = Witness.options(name=name, namespace=ns).remote()
        requests = [first, right.remote(), left.remote(), right.remote()]
        actual = [r.result(timeout_s=45) for r in requests]
        records = ray.get(witness.snapshot.remote())
        assert actual[0] != actual[1]
        for key, values in (("left", actual[::2]), ("right", actual[1::2])):
            assert len(records[key]) == 2
            assert set(records[key].values()) == set(values) == {values[0]}

        blocked = handle.options(session_id="blocked").remote()
        deadline = time.monotonic() + 20
        while "blocked" not in ray.get(witness.snapshot.remote()):
            assert time.monotonic() < deadline
            time.sleep(0.05)
        with pytest.raises(TimeoutError):
            blocked.result(timeout_s=0.3)
        blocked.cancel()
        with pytest.raises(RequestCancelledError):
            blocked.result(timeout_s=5)
        ray.get(witness.unblock.remote())
        assert handle.options(session_id="blocked").remote().result(timeout_s=20) in actual
        assert handle.remote().result(timeout_s=20) in actual
        print("actual replica IDs:", actual)
        original_records = ray.get(witness.snapshot.remote())
        serve.run(EchoReplica.bind(), name="placement", route_prefix=None)
        caller = FreshCaller.remote()
        assert ray.get(caller.query.remote(), timeout=30)
        assert ray.get(witness.snapshot.remote()) == original_records
    finally:
        serve.shutdown()
        ray.shutdown()
