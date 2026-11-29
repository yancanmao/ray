"""Explicit timeout parameter adaptation, preserving pinned resume semantics."""
import math
from types import MethodType


def install_resume_timeout(router, seconds):
    from ThunderAgent import MultiBackendRouter
    seconds = float(seconds)
    if not math.isfinite(seconds) or (seconds <= 0 and seconds != -1):
        raise ValueError('Resume timeout must be -1 (disabled) or finite and positive')
    original = router._wait_for_resume
    if original.__func__ is not MultiBackendRouter._wait_for_resume:
        raise ValueError('Expected unmodified pinned upstream wait method')

    async def wait_with_timeout(self, program_id, state, timeout=None):
        # Delegate every queue/claim/force-resume branch to the upstream method.
        effective = None if seconds == -1 else seconds if timeout is None else timeout
        return await original(program_id, state, timeout=effective)

    router._wait_for_resume = MethodType(wait_with_timeout, router)
    return {'variant': 'upstream-resume-timeout-parameter-only',
            'timeout_seconds': seconds, 'ordering_changed': False,
            'timeout_action': ('disabled; no timeout-driven forced resume' if seconds == -1
                               else 'pinned upstream forced resume; unchanged')}
