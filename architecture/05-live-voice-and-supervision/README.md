# Plan 05: Live Voice and Supervision

_Previous chapter: [Plan 04 - AI Chat Harness and Local MCP](../04-ai-chat-harness-and-mcp/README.md)_

Plan 05 documents the real-time **Gemini Live (Gemini 4 Live + Google ADK)** voice companion behind **[gita.kuldeep1a.com](https://gita.kuldeep1a.com)** across `POST /api/v1/gita/voice/sessions` and `WS /api/v1/gita/voice/ws`.

Unlike stateless reads or request/response text chat, a live speech-to-speech stream sends audio continuously in both directions. Without hard controls, bad audio can play before a turn finishes and idle sockets can drain daily budgets. Gita solves this in four stages: two-step HTTP admission, bounded WebSocket streaming, a 480 ms First Audio Gate, and same-socket ADK session recycling.

![Live voice and supervision architecture](./assets/realtime-voice-and-supervisor.png)

---

## 1. Two-Step Admission & One-Time Handshake

Voice sessions never pass tokens in WebSocket query strings. Opening a session takes two separate steps: an HTTP `POST` request to check quotas and issue credentials, followed by a query-free WebSocket upgrade.

![Ticket and cookie WebSocket handshake flow](./assets/ticket-cookie-ws-handshake.png)

- **Cheap burst check before Firestore:** Rapid retries hit an in-memory burst cap first (2 starts per 600 s per IP) before touching the database.
- **Rolling 24-hour quota:** An atomic 5-second Firestore transaction checks both the per-IP cap (2) and global cap (20) on `public_admissions/voice` using HMAC-hashed IPs. Any timeout or outage fails closed with HTTP 503.
- **Two hashed secrets:** Admission issues a 30-second JSON `ticket` and a path-scoped `HttpOnly` cookie (`gita_voice_ticket`). Only their SHA-256 hashes stay in server RAM.
- **Query-free WebSocket redemption:** Before accepting the upgrade, middleware blocks any query string (HTTP 400) and checks the `Origin` header (HTTP 403). After upgrade, the client has 5 seconds to send the `start` frame; `redeem()` verifies both hashes in constant time and consumes the ticket once with `pop()`. Any mismatch or replay closes with WebSocket 4404.

![Single-use ticket and cookie redemption](./assets/redeem-ticket-cookie.png)

<details>
<summary><b>Full function: Rolling 24-hour admission check (<code>app/core/daily_quota.py</code> · <code>next_admissions()</code>)</b></summary>

```python
def next_admissions(
    rows: Sequence[Mapping[str, Any]],
    peer: str,
    now: datetime,
    caps: tuple[int, int],
) -> list[dict[str, Any]]:
    active = [row for row in rows if row["at"] > now - WINDOW]

    if len(active) >= caps[1] or sum(
        row["peer"] == peer for row in active
    ) >= caps[0]:
        raise ServiceError(429, "daily_limit_reached", "Daily limit reached")

    return [*active, {"peer": peer, "at": now}]
```

</details>

---

## 2. Concurrent Streaming, Backpressure & Navigation Ack

Once the server sends `ready`, three concurrent `asyncio` tasks manage the live session until any one exits:

![Concurrent streaming, backpressure and navigate_ack](./assets/three-task-backpressure-ack.png)

- **Upstream (Browser -> Gemini):** Validates 16 kHz mono PCM frames (up to 16,384 even bytes, 64,000 B/s rate cap) and JSON controls, dropping mic audio while the assistant is speaking.
- **Downstream / Supervisor (Gemini -> Browser):** Runs the ADK live stream, enforces the First Audio Gate, forwards 24 kHz audio and transcripts, and recycles rejected sessions.
- **Watchdog (Safety timers):** Closes sessions after 60 s idle or 180 s total duration (warning up to 15 s early).

Two design rules keep streaming reliable under load:

- **Bounded audio queue with tool bypass:** `BoundedLiveRequestQueue` pauses inbound mic audio via `asyncio.Event` once 32 chunks queue, preventing RAM growth. Internal ADK tool responses pass through `send_content()` directly so they never deadlock behind a full audio buffer.
- **Confirmed screen navigation:** When the assistant opens a verse on screen, the backend sends a `navigate` event with a unique `nav_id` and waits up to 4.0 s for a matching `navigate_ack`. Timeouts return `navigation_unconfirmed` instead of assuming the page changed.

<details>
<summary><b>Full class: Bounded audio queue (<code>app/agents/gita/runner.py</code> · <code>BoundedLiveRequestQueue</code>)</b></summary>

```python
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
```

_Standalone file: [`code/adk_live_guards.py`](./code/adk_live_guards.py)_

</details>

---

## 3. Shared ADK Runner & Live Configuration

Gita separates container-wide wiring from per-user conversation state:

- **One shared Runner at startup:** Built once during FastAPI lifespan with `auto_create_session=False`, shared scripture lookup tools, dynamic instructions, and the live model guard.
- **Fresh ADK session per socket:** Each authenticated WebSocket creates an isolated in-memory ADK session seeded only with the current verse coordinate and language - never raw scripture text or untrusted history.
- **Per-session `RunConfig`:** Passed to `runner.run_live()` with `AUDIO` output (`en-IN` / `hi-IN`), input/output transcription enabled, context compression (24,576 -> 12,288 tokens), `save_live_blob=False`, and session resumption enabled. Because ADK's `max_llm_calls` applies only to `run_async()`, live session duration, turns, and tool calls are capped in application code.

---

## 4. First Audio Gate, Supervision & Same-Socket Recovery

Prompt rules alone cannot stop a live voice model from speaking out of scope or in the wrong language. Gita enforces checks before playback and recovers cleanly without dropping the user's connection.

![First Audio Gate and same-socket ADK recycling](./assets/first-audio-gate-and-recycle.png)

- **Real-time transcript & tool supervision:** A connection wrapper inspects rolling transcripts before ADK acts - enforcing scope rules, language detection with 2-turn hysteresis for Hinglish/English switching, and hard tool caps (4 attempts per turn, 12 per session).
- **480 ms First Audio Gate:** Incoming 24 kHz PCM16 audio is buffered up to 480 ms (23,040 bytes) until non-empty output transcription clears policy checks. If audio exceeds 480 ms or finishes without verified text, the turn is suppressed and the buffer is discarded unplayed.
- **Same-socket ADK recycling:** When a turn is rejected, `suppress()` sends a localized replacement transcript (`replace=True`) and stops the turn. The supervisor deletes the tainted ADK session, seeds a clean session with the current reader state (up to 8 refreshes), and resumes on the **same open WebSocket**.
- **Bounded upstream reconnects:** Separate from policy recycling, network drops to Gemini Live allow at most 1 resumption attempt, and only when a valid resumption handle exists.

> **Full streaming bridge (`downstream()` First Audio Gate & `upstream()` PCM loop):** Read the complete functions in [`code/voice_stream_bridge.py`](./code/voice_stream_bridge.py).

<details>
<summary><b>Full function: Same-socket ADK recycling (<code>app/api/voice.py</code> · <code>supervise()</code>)</b></summary>

```python
async def supervise() -> None:
    nonlocal \
        queue, \
        session, \
        adk_session_id, \
        run_config, \
        completed_turns, \
        outcome, \
        close_reason
    assert turn is not None and voice is not None and ticket_entry is not None
    while not stop_event.is_set():
        await downstream()
        if (
            stop_event.is_set()
            or error_frame_sent
            or closed_frame_sent
            or turn.suppressed_turn_id != turn.turn_id
        ):
            return
        completed_turns += 1
        blocked = turn.turn_id
        if turn.refreshes >= 8 or completed_turns >= settings.voice_max_turns:
            await sender.send_json(
                {"type": "turn_complete", "turn_id": blocked}
            )
            close_reason = outcome = (
                "max_turns"
                if completed_turns >= settings.voice_max_turns
                else "provider_reset"
            )
            await send_closed(close_reason)
            return
        # A new ADK session and queue prevent replay of rejected audio or tool events.
        await voice.sessions.delete_session(
            app_name=APP_VOICE, user_id=user_id, session_id=adk_session_id
        )
        turn.refreshes += 1
        turn.connect_count = 0
        turn.provider_reset = False
        turn.begin_new_turn()
        turn.context_dirty = False
        adk_session_id = f"voice-{uuid4().hex}"
        session = await seed_voice_session(
            voice.sessions,
            user_id,
            adk_session_id,
            turn.references.reader_reference,
            [],
            state=turn,
        )
        queue = BoundedLiveRequestQueue(settings.voice_max_queued_chunks)
        run_config = build_live_run_config(
            settings, turn.language, ticket_entry.voice_preset
        )
        turn.assistant_speaking = False
        await sender.send_json({"type": "turn_complete", "turn_id": blocked})
```

</details>

<details>
<summary><b>Full function: Bounded upstream reconnect (<code>app/agents/gita/runner.py</code> · <code>_guarded_connect()</code>)</b></summary>

```python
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
```

_Standalone file: [`code/adk_live_guards.py`](./code/adk_live_guards.py)_

</details>

---

## 5. Active Guardrails & Close-Code Contract

### Guardrails

| Layer             | Limit                                         | Purpose                                |
| :---------------- | :-------------------------------------------- | :------------------------------------- |
| Burst Admission   | 2 starts / 600 s per IP (RAM)                 | Cheap burst filter before Firestore    |
| Rolling 24h Quota | 2 / IP, 20 global (5 s txn)                   | Atomic daily cap; fails closed (503)   |
| Handshake         | 30 s ticket TTL / 5 s start frame             | Short auth window; no query strings    |
| Concurrency       | 16 pending / 3 active sessions                | Protects single-instance RAM           |
| Upstream Audio    | <= 16,384 even B / 64,000 B/s / 32 chunks     | PCM validation + backpressure          |
| Navigation Ack    | 4.0 s deadline                                | Confirms UI route change               |
| First Audio Gate  | <= 480 ms (23,040 B @ 24 kHz PCM16)           | Blocks unverified playback             |
| Watchdog          | 60 s idle / 180 s max (<= 15 s warn)          | Hard billing cap                       |
| Turns & Tools     | 20 completed (40 total) / 4 turn (12 session) | Bounds drift and tool loops            |
| Recovery          | <= 8 refreshes / <= 1 upstream reconnect      | Prevents contamination and retry loops |

### Close Codes & Errors

| Stage | Condition | Code | Behavior |
| :-- | :-- | :-- | :-- |
| HTTP Admission | Burst or 24h quota exceeded | HTTP 429 | Rejected before issuing credentials |
| HTTP Admission | Model unavailable or Firestore timeout (> 5 s) | HTTP 503 | Fail-closed; no untracked sessions |
| Pre-Accept WS | Non-empty query string / bad Origin | HTTP 400 / 403 | Denied before `accept()`; query scrubbed |
| Post-Accept Auth | Missing, expired, replayed, or mismatched creds | WS 4404 | Same sanitized close; zero oracle |
| Post-Accept Auth | Concurrent sessions at cap (3) / start timeout (5 s) | WS 4503 / 4408 | Capacity rejection or handshake timeout |
| Streaming | Malformed/oversized PCM or control frame / upload rate cap | WS 4400 / 4429 | Error frame + controlled close |
| Provider | Quota exhausted / invalid model response / upstream unavailable | WS 4429 / 4502 / 4503 | Sanitized error frame + close |
| Supervision | Policy failure or > 480 ms unverified audio | Socket stays open | `replace=True` transcript + ADK recycle |

---

## 6. Trade-Offs, Scaling & Verification

- **Rolling 24h admission vs. refunds:** Unlike Plans 03-04 (`settle()` refunds), live voice duration is unpredictable once open, so voice charges one non-refundable admission up front paired with hard watchdog timers.
- **Single-instance memory (`max-instances = 1`):** Ticket hashes and ADK sessions live in RAM. Scaling beyond one instance in a future `v3` architecture requires moving ticket state to Redis/Firestore with sticky WebSocket routing or a dedicated realtime gateway.
- **Verification boundary:** All limits, admission transactions, SHA-256 redemption, backpressure, 480 ms onset buffering, same-socket recycling, and single-resumption enforcement are **source-verified**. Live p95 onset hold latency, real suppression rates, and multi-region audio jitter remain **unmeasured** until sustained production traffic is collected.

---

## 7. References

- [ADK Runtime Config (`adk.dev/runtime/runconfig/`)](https://adk.dev/runtime/runconfig/)
- [ADK Live Agent Configuration (`adk.dev/live/configuration/`)](https://adk.dev/live/configuration/)
- [ADK Custom Server for Live Agents (`adk.dev/live/custom-server/`)](https://adk.dev/live/custom-server/)
- [ADK Live and Voice Agents (`adk.dev/live/`)](https://adk.dev/live/)

---

**Related Engineering Docs:** [Medium `ARC-051`](https://kuldeep1a.medium.com/putting-a-public-browser-websocket-in-front-of-a-paid-voice-llm-without-getting-burned-1e905e7eb7ec) · [Medium `ARC-052`](https://kuldeep1a.medium.com/supervising-gemini-live-with-google-adk-the-480-ms-first-audio-gate-and-same-socket-session-aa977fa457be) · [Substack Edge-Case Deep Dive](https://kuldeep1a.substack.com/p/six-subtle-failure-modes-behind-a)

_Documented by Kuldeep Dhangar_ · [LinkedIn](https://www.linkedin.com/in/Kuldeep1A) · [Live Site](https://gita.kuldeep1a.com)
