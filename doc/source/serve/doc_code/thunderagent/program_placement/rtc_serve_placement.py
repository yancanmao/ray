"""Optional Ray Serve request router for externally decided program placement."""

import asyncio
import random
from dataclasses import dataclass
from typing import Optional, Protocol

import ray
from ray.exceptions import RayActorError
from ray.serve.request_router import PendingRequest, RequestRouter, RunningReplica


@dataclass(frozen=True)
class PlacementRequest:
    """A snapshot for one routing attempt. Replica IDs include app and deployment."""

    request_id: str
    program_id: str
    multiplexed_model_id: str
    candidates: tuple[str, ...]


class PlacementPolicy(Protocol):
    def select_replica(self, request: PlacementRequest) -> Optional[str]:
        """Return an eligible full replica ID, or None to defer to a later attempt.

        A routing attempt is speculative. Implementations must tolerate repeated
        calls and must not charge capacity or mark a request as executing here.
        """
        ...


class ProgramPlacementRouter(RequestRouter):
    """One stateless adapter per router. The named actor owns shared policy state."""

    def initialize_state(self, *, actor_name: str, actor_namespace: str):
        if not actor_name or not actor_namespace:
            raise ValueError("Supply both actor_name and actor_namespace")
        self.actor_name = actor_name
        self.actor_namespace = actor_namespace
        self.policy = None

    async def choose_replicas(
        self,
        candidate_replicas: list[RunningReplica],
        pending_request: Optional[PendingRequest] = None,
    ) -> list[list[RunningReplica]]:
        if pending_request is not None:
            # Serve 2.60 skips its retry sleep until the router opts into backoff.
            pending_request.routing_context.should_backoff = True
        if not candidate_replicas:
            return []
        if pending_request is None or not pending_request.metadata.session_id:
            # Let Serve probe the queue lengths of two ordinary candidates.
            return [random.sample(candidate_replicas, min(2, len(candidate_replicas)))]

        replicas = {r.replica_id.to_full_id_str(): r for r in candidate_replicas}
        metadata = pending_request.metadata
        request = PlacementRequest(
            metadata.internal_request_id,
            metadata.session_id,
            metadata.multiplexed_model_id,
            tuple(sorted(replicas)),
        )
        if self.policy is None:
            try:
                self.policy = await asyncio.to_thread(
                    ray.get_actor, self.actor_name, namespace=self.actor_namespace
                )
            except ValueError:
                return []
        try:
            target = await self.policy.select_replica.remote(request)
        except RayActorError:
            self.policy = None
            return []
        # A stale decision can never fall through to some other replica.
        return [[replicas[target]]] if target in replicas else []
