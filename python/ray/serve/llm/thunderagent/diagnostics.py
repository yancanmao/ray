"""Read-only scheduler observations; never change ordering, capacity or events."""

def register_scheduler_diagnostics(app, router):
    @app.get('/scheduler-diagnostics')
    async def scheduler_diagnostics():
        import time
        async with router.pause_resume_lock:
            waiting = []
            for program_id, info in router.global_waiting_queue.items():
                state = router.programs.get(program_id)
                waiting.append({
                    'program_id': program_id,
                    'queue_tokens': info.total_tokens,
                    'program_tokens': None if state is None else state.total_tokens,
                    'status': None if state is None else state.status.value,
                    'state': None if state is None else state.state.value,
                    'waiting_event_set': None if state is None or state.waiting_event is None else state.waiting_event.is_set(),
                })
            return {'observed_at': time.time(), 'waiting': waiting,
                    'backends': {url: {
                        'healthy': backend.healthy,
                        'remaining_capacity': backend.remaining_capacity(),
                        'active_program_tokens': backend.active_program_tokens,
                        'shared_tokens': backend.shared_tokens,
                        'future_paused_tokens': backend.future_paused_tokens,
                        'capacity': None if backend.cache_config is None else backend.cache_config.total_tokens_capacity,
                    } for url, backend in router.backends.items()}}
