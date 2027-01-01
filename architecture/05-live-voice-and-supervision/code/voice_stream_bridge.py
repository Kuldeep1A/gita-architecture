# Public architecture excerpt: selected streaming tasks nested inside voice_websocket() in app/api/voice.py (not the full service file).


async def upstream() -> None:
    nonlocal close_code, close_reason, last_activity, outcome
    assert queue is not None and turn is not None
    audio_tokens = float(settings.voice_max_audio_bytes_per_second)
    last_refill = voice.clock()
    ctrl_count = 0
    ctrl_window = last_refill

    async def fail_upstream(ws_code: int, err_code: str, msg: str) -> None:
        nonlocal close_code, close_reason, error_frame_sent, outcome
        assert queue is not None
        error_frame_sent = True
        outcome = err_code
        await sender.send_error(err_code, msg, request_id)
        close_code = ws_code
        close_reason = err_code
        queue.close()

    try:
        while not stop_event.is_set():
            msg = await websocket.receive()
            msg_type = msg.get("type")
            if msg_type == "websocket.disconnect":
                if outcome == "completed":
                    outcome = "client_disconnect"
                queue.close()
                return

            raw_bytes = msg.get("bytes")
            if raw_bytes is not None:
                if turn.assistant_speaking:
                    continue
                if (
                    len(raw_bytes) == 0
                    or len(raw_bytes) > settings.voice_max_audio_frame_bytes
                    or len(raw_bytes) % 2 != 0
                ):
                    await fail_upstream(
                        4400, "invalid_audio_frame", "Invalid PCM audio frame"
                    )
                    return
                now = voice.clock()
                elapsed = max(0.0, now - last_refill)
                audio_tokens = min(
                    float(settings.voice_max_audio_bytes_per_second),
                    audio_tokens + elapsed * settings.voice_max_audio_bytes_per_second,
                )
                last_refill = now
                if audio_tokens < len(raw_bytes):
                    await fail_upstream(
                        4429,
                        "audio_rate_exceeded",
                        "Audio upload rate limit exceeded",
                    )
                    return
                audio_tokens -= len(raw_bytes)
                last_activity = now
                await queue.send_realtime_bounded(
                    types.Blob(data=raw_bytes, mime_type="audio/pcm;rate=16000")
                )
                continue

            raw_text = msg.get("text")
            if raw_text is not None:
                now = voice.clock()
                if now - ctrl_window >= 1.0:
                    ctrl_window = now
                    ctrl_count = 0
                ctrl_count += 1
                if ctrl_count > settings.voice_max_control_frames_per_second:
                    await fail_upstream(
                        4429,
                        "rate_limited",
                        "Control frame rate limit exceeded",
                    )
                    return
                if len(raw_text.encode("utf-8")) > settings.voice_max_text_frame_bytes:
                    await fail_upstream(
                        4400,
                        "invalid_message",
                        "Control frame is too large",
                    )
                    return
                try:
                    ctrl = _CONTROL.validate_json(raw_text)
                    if isinstance(ctrl, _LanguageUpdate):
                        await turn.change_language(ctrl.language, "ui")
                        await turn.sync_context()
                        continue
                    if isinstance(ctrl, (_ContextUpdate, _NavigationAck)):
                        if ctrl.reference:
                            ctrl.reference.documents()
                        if isinstance(ctrl, _ContextUpdate):
                            if ctrl.reader_mode and (
                                ctrl.reader_mode == "on_reader"
                            ) != (ctrl.reference is not None):
                                raise ValueError
                            turn.update_reader(ctrl.reference)
                            await turn.sync_context()
                        else:
                            turn.acknowledge(
                                ctrl.turn_id,
                                ctrl.reference,
                                ctrl.ok,
                                ctrl.nav_id,
                            )
                        continue
                except (ValidationError, ValueError, KeyError):
                    await fail_upstream(
                        4400, "invalid_message", "Malformed control message"
                    )
                    return

                if ctrl.type in ("activity_start", "activity_end"):
                    if settings.voice_vad_mode != "manual":
                        await sender.send_error(
                            "invalid_control",
                            "Manual activity control is disabled",
                            request_id,
                        )
                        continue
                    last_activity = now
                    if ctrl.type == "activity_start":
                        if turn.assistant_speaking:
                            turn.begin_new_turn()
                        queue.send_activity_start()
                    else:
                        queue.send_activity_end()
                elif ctrl.type == "end_of_turn":
                    last_activity = now
                    queue.send_audio_stream_end()
                elif ctrl.type == "close":
                    outcome = "client_close"
                    close_code = 1000
                    close_reason = "client_close"
                    queue.close()
                    return
    except WebSocketDisconnect:
        if outcome == "completed":
            outcome = "client_disconnect"
        queue.close()

    finally:
        turn.cancel_navigation()


async def downstream() -> None:
    nonlocal \
        last_sources_version, \
        completed_turns, \
        total_turns, \
        last_activity, \
        outcome, \
        close_code, \
        close_reason, \
        error_frame_sent
    assert (
        voice is not None
        and voice.runner is not None
        and queue is not None
        and turn is not None
        and ticket_entry is not None
    )
    in_model_turn = False
    interrupted_sent = False
    # 480 ms at 24 kHz, mono signed 16-bit. Never release unverified onset audio.
    onset = bytearray()
    validated = False
    max_onset_bytes = 24000 * 2 * 480 // 1000

    async def begin_model_output() -> bool:
        nonlocal in_model_turn, total_turns, outcome, close_code, close_reason
        assert queue is not None
        turn.assistant_speaking = True
        if not in_model_turn:
            if total_turns >= settings.voice_max_total_turns:
                outcome = "max_turns"
                close_code = 1000
                close_reason = "max_turns"
                await send_closed("max_turns")
                queue.close()
                return False
            in_model_turn = True
            total_turns += 1
        return True

    events = voice.runner.run_live(
        user_id=user_id,
        session_id=session.id,
        live_request_queue=queue,
        run_config=run_config,
    )
    try:
        async with aclosing(events):
            async for event in events:
                if stop_event.is_set():
                    break
                if event.error_code:
                    err_code, err_msg, ws_code = _map_provider_error(event.error_code)
                    outcome = err_code
                    close_code = ws_code
                    close_reason = err_code
                    error_frame_sent = True
                    await sender.send_error(err_code, err_msg, request_id)
                    queue.close()
                    return

                event_turn = turn.turn_id
                audio = [
                    part.inline_data.data
                    for part in (event.content.parts or [] if event.content else [])
                    if part.inline_data
                    and part.inline_data.data
                    and (part.inline_data.mime_type or "").startswith("audio/pcm")
                ]
                if (
                    not event.interrupted
                    and not validated
                    and not (
                        event.output_transcription
                        and (event.output_transcription.text or "").strip()
                    )
                ) and (
                    len(onset) + sum(map(len, audio)) > max_onset_bytes
                    or (event.turn_complete and (onset or audio))
                ):
                    turn.suppress(
                        "कृपया अपना प्रश्न फिर से कहें।"
                        if turn.language == "hi"
                        else "Could you please repeat your question?"
                    )
                if turn.suppressed_turn_id == event_turn:
                    if not await begin_model_output():
                        return
                    last_sources_version = turn.sources_version
                    last_activity = voice.clock()
                    await sender.send_json(
                        {
                            "type": "output_transcript",
                            "turn_id": event_turn,
                            "text": turn.refusal,
                            "finished": True,
                            "replace": True,
                        }
                    )
                    queue.close()
                    return
                if event.interrupted:
                    onset.clear()
                    validated = False
                    turn.pending_navigation.clear()
                    last_sources_version = turn.sources_version
                while turn.pending_navigation and turn.turn_id == event_turn:
                    reference = turn.pending_navigation.pop(0)
                    await sender.send_json(
                        {
                            "type": "navigate",
                            "turn_id": event_turn,
                            "reference": reference.model_dump(exclude_none=True),
                        }
                    )

                if (
                    turn.turn_id == event_turn
                    and turn.sources_version > last_sources_version
                ):
                    last_sources_version = turn.sources_version
                    last_activity = voice.clock()
                    await sender.send_json(
                        {
                            "type": "sources",
                            "turn_id": event_turn,
                            "sources": _public_sources(
                                turn.references.reader_reference, turn.sources
                            ),
                        }
                    )

                if event.input_transcription and event.input_transcription.text:
                    interrupted_sent = False
                    last_activity = voice.clock()
                    await sender.send_json(
                        {
                            "type": "input_transcript",
                            "turn_id": event_turn,
                            "text": event.input_transcription.text,
                            "finished": bool(event.input_transcription.finished),
                        }
                    )

                if event.interrupted:
                    turn.assistant_speaking = False
                    if in_model_turn or not interrupted_sent:
                        in_model_turn = False
                        interrupted_sent = True
                        turn.begin_new_turn()
                        await turn.sync_context()
                        last_activity = voice.clock()
                        await sender.send_json(
                            {"type": "interrupted", "turn_id": event_turn}
                        )
                    continue

                if event.output_transcription and event.output_transcription.text:
                    if not await begin_model_output():
                        return
                    interrupted_sent = False
                    last_activity = voice.clock()
                    await sender.send_json(
                        {
                            "type": "output_transcript",
                            "turn_id": event_turn,
                            "text": event.output_transcription.text,
                            "finished": bool(event.output_transcription.finished),
                        }
                    )

                    if event.output_transcription.text.strip():
                        validated = True
                        if onset:
                            await sender.send_bytes(bytes(onset))
                            onset.clear()
                for chunk in audio:
                    if not await begin_model_output():
                        return
                    interrupted_sent = False
                    last_activity = voice.clock()
                    if validated:
                        await sender.send_bytes(chunk)
                    else:
                        onset.extend(chunk)

                if event.turn_complete:
                    validated = False
                    turn.assistant_speaking = False
                    await turn.sync_context()
                if event.turn_complete:
                    if in_model_turn:
                        completed_turns += 1
                        in_model_turn = False
                    interrupted_sent = False
                    last_activity = voice.clock()
                    await sender.send_json(
                        {"type": "turn_complete", "turn_id": event_turn}
                    )
                    if turn.turn_id == event_turn:
                        turn.begin_new_turn()
                    if completed_turns >= settings.voice_max_turns:
                        outcome = "max_turns"
                        close_code = 1000
                        close_reason = "max_turns"
                        await send_closed("max_turns")
                        queue.close()
                        return
    except (
        APIError,
        WebSocketException,
        OSError,
        TimeoutError,
        RuntimeError,
        ValueError,
    ) as exc:
        err_code, err_msg, ws_code = _map_provider_error(exc)
        outcome = err_code
        close_code = ws_code
        close_reason = err_code
        if not error_frame_sent:
            error_frame_sent = True
            await sender.send_error(err_code, err_msg, request_id)
        queue.close()
        return

    if turn.provider_reset and not error_frame_sent and not closed_frame_sent:
        outcome = "provider_reset"
        close_code = 1000
        close_reason = "provider_reset"
        await send_closed("provider_reset")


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
            await sender.send_json({"type": "turn_complete", "turn_id": blocked})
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
