# Public architecture excerpt: selected functions from app/agents/gita/runner.py (not the full service file).


class BoundedLiveRequestQueue(LiveRequestQueue):
    """LiveRequestQueue enforcing client realtime backpressure without blocking internals."""

    def __init__(self, max_queued_chunks: int) -> None:
        if max_queued_chunks < 1:
            raise ValueError("max_queued_chunks must be positive")
        super().__init__()
        self._max_queued_chunks = max_queued_chunks
        self._queued_chunks = 0
        self._space_available = asyncio.Event()
        self._space_available.set()

    def _refresh_space(self) -> None:
        if self._closed or self._queued_chunks < self._max_queued_chunks:
            self._space_available.set()
        else:
            self._space_available.clear()

    async def send_realtime_bounded(self, blob: types.Blob) -> None:
        """Queue client realtime media with bounded backpressure."""
        while not self._closed and self._queued_chunks >= self._max_queued_chunks:
            self._space_available.clear()
            await self._space_available.wait()
        if self._closed:
            return
        self._queued_chunks += 1
        self._refresh_space()
        self.send_realtime(blob)

    def send_content(self, content: types.Content, partial: bool = False) -> None:
        """Deliver internal ADK tool responses or text turns without media queuing waits."""
        if self._closed:
            return
        super().send_content(content, partial=partial)

    def send_activity_start(self) -> None:
        if not self._closed:
            super().send_activity_start()

    def send_activity_end(self) -> None:
        if not self._closed:
            super().send_activity_end()

    def send_audio_stream_end(self) -> None:
        if not self._closed:
            super().send_audio_stream_end()

    def close(self) -> None:
        if self._closed:
            return
        super().close()
        self._space_available.set()

    async def get(self) -> LiveRequest:
        item = await super().get()
        if getattr(item, "blob", None) is not None and self._queued_chunks > 0:
            self._queued_chunks -= 1
            self._refresh_space()
        return item


@asynccontextmanager
async def _guarded_connect(
    inner: Callable[[LlmRequest], AbstractAsyncContextManager[BaseLlmConnection]],
    llm_request: LlmRequest,
    active: ContextVar[VoiceTurn],
    fallback_model: str | None = None,
) -> AsyncIterator[BaseLlmConnection]:
    is_g4 = _prepare_live_request(llm_request, fallback_model)
    turn = active.get(None)
    if turn is not None:
        resumption = (
            llm_request.live_connect_config.session_resumption
            if llm_request.live_connect_config
            else None
        )
        has_handle = bool(resumption and resumption.handle)
        if turn.connect_count >= 2 or (turn.connect_count >= 1 and not has_handle):
            turn.provider_reset = True
            yield _ExhaustedLiveConnection()
            return
        turn.connect_count += 1
    async with inner(llm_request) as connection:
        wrapped = _SanitizedLiveConnection(connection, compat_gemini4=is_g4, turn=turn)
        if turn:
            turn.refresh = wrapped.refresh_context
        try:
            await wrapped.refresh_context()
            yield wrapped
        finally:
            if turn:
                turn.refresh = None
