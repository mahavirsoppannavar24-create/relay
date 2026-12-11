# Voice session semantics: turn-taking, interruption, spoken truth, tool commits

This document states what the voice engine (`relay.realtime.session`) guarantees during a
live call, and what it does not. Each statement refers to the mechanism that provides it.
The architecture around the engine is described in [architecture.md](architecture.md).

## Contents

- [Execution model](#execution-model)
- [Turn states](#turn-states)
- [Endpointing: when the caller's turn ends](#endpointing-when-the-callers-turn-ends)
- [Barge-in: when caller speech interrupts](#barge-in-when-caller-speech-interrupts)
- [Interruption: the cancellation order](#interruption-the-cancellation-order)
- [Pacing and backpressure](#pacing-and-backpressure)
- [Spoken truth: what the caller heard](#spoken-truth-what-the-caller-heard)
- [Conversation history](#conversation-history)
- [Tool calls and commit semantics](#tool-calls-and-commit-semantics)
- [Speculative generation](#speculative-generation)
- [Safety inside a call](#safety-inside-a-call)
- [Failures inside a call](#failures-inside-a-call)
- [Latency instrumentation](#latency-instrumentation)
- [Guarantees](#guarantees)
- [Non-guarantees and known weaknesses](#non-guarantees-and-known-weaknesses)
- [Default parameters](#default-parameters)

## Execution model

Each call is one `VoiceSession.run()`, which owns one `TaskGroup`. When `run` returns, none
of the tasks it started is still running.

```
VoiceSession.run()                  one TaskGroup; returns after every task finished
 |- observer_pump     bounded queue -> SessionObserver.on_event, sequential
 |- commit_group      session-scoped TaskGroup for side-effecting tool calls
 |- synthesizer       the call's single TTS connection (reopened once)
 |- recognizer        STT stream + bounded inbound-audio buffer (reopened once)
 |- pacer             20 ms cadence, outbound queue -> transport
 |- transport_reader  carrier events -> recognizer | mark ledger | controller inbox
 '- controller        the only mutator of turn state; runs one response scope at a time,
                      plus at most one speculative response
```

The **controller** is an actor. Every input reaches it as a message in its inbox: stream
start and stop, recognition events, recognizer reopen or loss, DTMF, mark echoes, first frame
sent, audio queued, response done. Time-based conditions are deadlines evaluated after each
message and when the earliest pending deadline passes. These include silence timers,
barge-in debounce, speculation stability, playback confirmation, maximum call length and
hangup confirmation. There are no timer tasks. On a virtual-time event loop, a call is
therefore a deterministic function of its inputs, and the engine's test suite relies on this.
The suite uses scripted carrier, recognizer, synthesizer and model doubles; the carrier
double models a playback buffer and records the ground truth of what was played.

A **response** is one task with its own `TaskGroup`. It contains the model reader (one per
tool round), the clause chunker feeding the current synthesis utterance, one TTS reader per
utterance, and read-only tool calls. Responses never change turn state. They report progress
to the controller as inbox messages.

The **mark ledger** is the one structure that several tasks write: TTS readers place marks,
the pacer records sends, the transport reader records echoes, and the controller records
`clear`. Every ledger operation is synchronous, so no interleaving of tasks can split an
update.

## Turn states

```mermaid
stateDiagram-v2
    [*] --> LISTENING: stream started (greeting response activated if configured)
    LISTENING --> THINKING: user turn committed (endpoint or DTMF answer)
    THINKING --> SPEAKING: first audio frame of the response queued
    THINKING --> INTERRUPTED: barge-in confirmed before audio
    SPEAKING --> INTERRUPTED: barge-in confirmed
    SPEAKING --> LISTENING: response done and played out (or playback unconfirmed after timeout)
    INTERRUPTED --> LISTENING: cancel, clear, reconcile complete
    LISTENING --> ENDED: stream stopped
    THINKING --> ENDED: stream stopped
    SPEAKING --> ENDED: stream stopped
    INTERRUPTED --> ENDED: stream stopped
```

- `THINKING`: a response is running and none of its audio has been queued.
- `SPEAKING`: audio of the active response has been queued. It may still be playing at the
  carrier after the response task has finished.
- `INTERRUPTED`: between barge-in confirmation and reconciliation of the interrupted
  response.
- `ENDED`: terminal. Reached on carrier `stop`, transport loss, or when the carrier fails to
  confirm a hangup within 5 s.

A response becomes "played out" when the final mark of each of its utterances has been
echoed. If the response has finished but its final marks do not come back by the estimated
drain time of the pacer plus `reconcile_timeout_ms`, the controller logs
`playback.unconfirmed` and finishes the response anyway, so a lost echo cannot stall the call.

## Endpointing: when the caller's turn ends

The turn accumulator folds recognizer events into the text of the caller's current turn.
Three recognizer behaviours make this harder than it looks:

- `TranscriptUpdate.turn_text` is cumulative for the provider's turn, which resets only at
  the provider's `EndOfTurn`. When the engine commits on silence, the provider keeps
  extending the same cumulative text. The committed prefix is therefore remembered and
  stripped from later updates, so the same words are never committed twice.
- A provider end-of-turn may be followed, within `provider_grace_ms`, by a trailing final
  segment. The segments are joined, not replaced.
- After a recognizer reconnect, cumulative text starts from scratch.

`decide(accumulator, now, config)` is a pure function. It returns either a commit reason or
the next time the decision could change. A turn with text is committed at the first of:

| Reason | Condition | Modes |
|---|---|---|
| `provider` | Provider end-of-turn received, `provider_grace_ms` elapsed, and the live text is final. If it is not final, the provider signal is withdrawn | `provider`, `hybrid` |
| `silence_complete` | `min_silence_ms` since the last transcript activity, and the text is final and ends in `.`, `?` or `!` | `silence`, `hybrid` |
| `silence_max` | `max_silence_ms` since the last transcript activity, with any non-empty text | `silence`, `hybrid` |
| `dtmf` | A DTMF digit while `LISTENING` and the last heard assistant utterance ended with `?`. The digit is appended to the turn text | all |

On commit, the engine calls `recognizer.finalize()`, emits `UserTurnCommitted(reason)`, runs
the safety evaluation, and starts a response or adopts the speculative one. DTMF received at
any other time is ignored.

## Barge-in: when caller speech interrupts

Caller speech while the agent is `THINKING` or `SPEAKING` creates a barge-in candidate. The
candidate interrupts only when all of the following hold:

1. it has lasted `min_speech_ms` since speech onset;
2. its interim transcript has at least `min_words` words that are not backchannels ("uh
   huh", "okay", "right", ...);
3. it is not echo of the agent's own audio. The share of the caller's words that also occur
   in the text currently playing (multiset intersection over the caller's word count) must be
   below `echo_similarity`.

The active response must also be interruptible at that moment. Guidance, fallback and closing
utterances are not interruptible, and a response that begins with safety guidance becomes
interruptible only after the guidance has played out.

Outcomes for speech that ends without confirming:

- **Backchannel or echo:** discarded. It is never committed as a user turn. Ignored
  backchannels are counted in `relay.voice.backchannels_ignored`.
- **Real speech below the thresholds, or spoken over an uninterruptible utterance:** kept in
  the accumulator and endpointed normally once the agent stops speaking. It is never lost.

Speech that stays quiet for `max_silence_ms` ends the candidate even if the provider never
signalled end-of-turn, so old speech cannot interrupt later audio.

## Interruption: the cancellation order

A confirmed barge-in, a recognizer loss, maximum call duration and carrier stop all go
through the same ordered path (`Controller._cut_active`):

```mermaid
sequenceDiagram
    autonumber
    participant Ctl as Controller
    participant Resp as Response scope
    participant TTS as Synthesis stream(s)
    participant Pac as Pacer
    participant Car as Carrier
    participant Led as Mark ledger

    Ctl->>Ctl: state = INTERRUPTED
    Ctl->>Resp: gate() - cancel model reader, no further text reaches TTS
    Ctl->>TTS: cancel() each utterance not fully played
    Ctl->>Pac: flush(floor) - drop queued frames and marks, kill utterances below floor
    alt any frame of the response was sent and transport is open
        Ctl->>Led: note_clear_sent(utterances, at=now)
        Ctl->>Car: clear
    end
    Ctl->>Resp: cancel task, await it (read-only tools cancelled with it)
    Ctl->>Led: wait for outstanding echoes, at most reconcile_timeout_ms
    Ctl->>Ctl: reconcile, emit AssistantTurnCommitted(interrupted=True)
    Ctl->>Ctl: state = LISTENING (caller's speech already in the accumulator)
```

Properties of this sequence:

- **The model is stopped first.** Once gated, no further model text reaches TTS, even while
  the rest of the sequence runs.
- **The flush is synchronous.** `Pacer.flush` drops every queued frame and mark and marks
  every utterance below the floor as dead within one call, so a TTS reader that is still
  being cancelled cannot slip a frame in after `clear`. No audio of the interrupted response
  is sent after `clear`.
- **Every task has an owner.** The response task is cancelled and awaited before
  reconciliation, and nothing it started survives it.
- **Side-effecting tools are not in the response scope.** They live in the commit group and
  are unaffected (see below).
- `relay.voice.barge_in_to_clear` records the time from confirmation to `clear`, and
  `relay.voice.reconcile_wait` records the echo-drain wait.

If the barge-in happens in `THINKING` before any frame was sent, no `clear` is needed. The
response is cancelled and the caller's speech, which is still in the accumulator, becomes
part of the next committed turn.

## Pacing and backpressure

- Frames are sent on absolute deadlines. The estimated carrier playout position is
  `base + n * frame_ms`, and a frame may be sent once it would be at most `lead_ms` ahead of
  that position. Deadlines are recomputed from `base` each time, never accumulated from
  sleeps, so scheduling jitter does not make the cadence drift. After an underrun, `base`
  resets to now.
- Before the first frame of an utterance is sent, `prefill_ms` of it must be queued (or the
  utterance must be complete). This forms a small jitter buffer.
- The pacer's queue is bounded in audio time (`max_buffer_ms`). TTS readers block in
  `put_frame`, which carries backpressure to the synthesis socket. The pacer itself waits on
  nothing but its own queue and the transport.
- Utterances are sequenced: utterance `k+1` queues frames only after utterance `k` has
  queued its last frame, so the pacer's FIFO order is the playback order.
- The observer pump (persistence) has a bounded queue. When it is full, bookkeeping
  (controller, tools) slows, and pacing does not. An observer failure is logged and the call
  continues.

Bounding the lead bounds how much audio `clear` has to flush and how stale a playback mark
can be. Both matter for the reconciliation bound below.

## Spoken truth: what the caller heard

**Marks.** For each utterance, marks named `u<seq>.<k>` are placed right after the 20 ms
frame that completes a TTS text checkpoint, at most once per `min_interval_ms` of audio,
plus a final mark after the last frame. Checkpoints come from the synthesizer's alignment
(ElevenLabs character alignment, Cartesia word timestamps) and sit at word ends. The ledger
maps each mark to `(audio_offset_ms, text_offset)`.

**Carrier semantics.** Twilio and Telnyx echo a mark when playback reaches it, and echo
every pending mark immediately when `clear` empties the buffer. The echo does not say which
of the two happened.

**Rule.**

```
heard(utterance) = text_offset of the last mark whose echo was received
                   before `clear` was sent for that utterance;
                   with no clear, the last echoed mark (the final mark = full text).
```

An echo received before `clear` was sent was generated before the carrier received `clear`,
so it reports audio that really played. Echoes after that are ambiguous. They are counted, so
the ledger knows when the carrier has drained, but they do not extend the heard prefix.

**Across a response.** A response may have several rounds (text, tool call, more text). Its
heard text is the concatenation of fully played rounds, plus the word-aligned heard prefix of
the first round that did not finish playing. Nothing after that round counts as heard.

**Call drop mid-utterance.** No `clear` is sent. Heard is the last mark echoed before the
stream stopped.

**Bound.** Heard text never exceeds what played. It can fall short by at most:

- the speech in one mark spacing (`min_interval_ms` plus the longest word, because marks sit
  at word ends);
- one frame (a mark follows the frame that completes its checkpoint);
- one carrier round trip (an echo in flight when `clear` is sent does not count).

`word_aligned_prefix` cuts any offset back to a word boundary, which guards history against
an adapter whose alignment lands mid-word. A property-based test checks the "never
over-reports" direction over randomized latencies, interrupt times and mark intervals.

## Conversation history

The session keeps its own copy of the dialogue history. It satisfies `validate_history` at
all times: roles alternate, every `tool_use` has a matching `tool_result`, and results lead
the following user message.

- An assistant turn contains what the caller **heard**, not what was generated.
  `AssistantTurnCommitted` carries both `generated_text` and `heard_text`. The conversation
  event log stores both. Context assembly for later turns, on any channel, uses only
  `heard_text`.
- Consecutive user turns merge into one message. This happens when a response was cancelled
  before it said anything. Consecutive assistant speech also merges, for example guidance
  followed by the model's reply.
- Speech that cannot be anchored after a user message is kept as a note in the system
  prompt, so the model knows what it already said. The usual case is a greeting on a
  conversation with no history, since histories must start with a user message.
- After safety guidance, the system prompt tells the model the exact guidance text the caller
  heard and instructs it not to repeat or contradict it.

## Tool calls and commit semantics

Each tool declares its effect. The agent's voice tools are:

| Tool | Effect | Timeout |
|---|---|---|
| `lookup_open_requests`, `get_request_status` | read-only | 5 s |
| `identify_unit`, `add_issue_details`, `choose_appointment_slot`, `request_human_callback` | side-effecting | 8 s |
| `report_issue` | side-effecting | 15 s |

**Read-only tools** run inside the response scope with their own timeout. Barge-in cancels
them along with the response. A cancelled read-only call is removed from history (its
`tool_use` is dropped) and reported as `ToolFinished(cancelled=True)`.

**Side-effecting tools** run in the session-scoped commit group. The response awaits them
through `asyncio.shield`, so cancelling the response never cancels the tool.

- Idempotency key: `derive_key("tool.<name>", conversation_id, canonical(arguments))`.
  Within a call, the commit group runs each key once, and a later identical request shares
  that execution. Across processes, the executor deduplicates on the key. For example,
  `report_issue` uses `uuid5(key)` as the request id, so a retried report maps onto the same
  workflow and the gateway reports `started=False`.
- When the sentence announcing the call was interrupted, the `tool_use` / `tool_result`
  pair still enters history. Its result may still be running; history stores a pending slot
  that is resolved before the next model request is built.
- Executor infrastructure failures and timeouts become error results for the model, and they
  never end the session. A side-effecting timeout is reported to the model as an unknown
  outcome, because the call may have taken effect.
- On hangup, the commit group drains for `tool_drain_timeout_s` and then cancels what is
  left. Cancelled calls are reported as `ToolFinished(cancelled=True)`.

`max_tool_rounds` bounds tool round trips per response. A tool request beyond the limit gets
an error result ("tool-call limit reached") and is not executed. An unknown tool name gets an
error result.

## Speculative generation

While `LISTENING`, if the interim transcript has been unchanged for `stable_ms`, the engine
starts a speculative model request with the history plus that text. It does this only when
no response is active, no speculation is running, the normalised text has not been tried
before, and history has no unresolved tool results.

- A speculative response synthesises nothing and executes no tools. If the model requests a
  tool, the speculation stops and can no longer be adopted.
- Its events are buffered until adoption. At commit, it is adopted only if the normalised
  committed text (case-folded, no punctuation or spaces) equals the speculated text and no
  safety guidance has to be spoken. Otherwise it is cancelled.
- A transcript change that diverges from the speculated text cancels it immediately.
- `TurnLatency.speculative_hit` and the `relay.speculative_hit` metric attribute record
  adoption.

The cost of a miss is one cancelled model request. A miss can never produce audio or side
effects.

## Safety inside a call

Every committed user turn is evaluated by the policy's deterministic rules (see
[architecture.md](architecture.md#safety-handling)) before any model call. On an emergency,
the engine emits `SafetyTriggered`, and the host escalates without involving the model. If
the matching guidance has not yet been spoken in this call, the next response first speaks
the policy guidance verbatim as an uninterruptible utterance, then continues the dialogue to
collect details. Guidance for a given key is spoken at most once per call. A speculative
response is never adopted for a turn that triggers guidance.

## Failures inside a call

| Failure | Behaviour |
|---|---|
| Recognizer stream fails | Reopened once. Up to one second of inbound audio is buffered and replayed into the new stream, so the transport reader (which also carries mark echoes) is never blocked |
| Recognizer fails again | The active response is cut. The policy-worded fallback line is spoken (uninterruptible) and the call is hung up. `provider_failure` is reported, and the host sends the follow-up SMS |
| Synthesis connection fails | Reopened once; utterance-level failures return the controller to `LISTENING` |
| Synthesis fails again | No audio is possible, so the call is hung up with `provider_failure` |
| Model fails before anything reached the caller | One retry within the turn if the error is retryable |
| Model fails after text reached TTS | Clauses already sent are still voiced and the unfinished clause is dropped. The fallback line is then spoken and the call ends with `provider_failure` |
| Transport fails or closes without `stop` | Treated as stop with `transport_lost`. The host sends the dropped-call follow-up |
| Maximum call duration reached | The active response is cut, the closing line is spoken (uninterruptible), and the call is hung up. The report says `ended_by: max_duration`, and the host sends the follow-up text the closing line promises |
| Hangup not confirmed by the carrier | The session ends 5 s after the hangup request |
| Observer (persistence) fails | Logged. The call continues. Event ids are derived from turn ids, so a replayed event is a no-op |

The fallback, closing and greeting texts come from the host (policy and organisation
wording) and are never generated.

## Latency instrumentation

Per dialogue turn the engine emits `TurnLatency` and records histograms (milliseconds):

| Metric | Interval |
|---|---|
| `relay.voice.endpoint_to_first_token` | User turn committed to first model text delta |
| `relay.voice.endpoint_to_first_audio` | User turn committed to first audio frame of the model's utterance handed to the transport |
| `relay.voice.first_token_to_first_audio` | First token to first audio frame |
| `relay.voice.barge_in_to_clear` | Barge-in confirmation to `clear` handed to the transport |
| `relay.voice.reconcile_wait` | Wait for outstanding mark echoes after `clear` |

Spans: `voice.session`, `voice.turn`, `voice.llm`, `voice.tts`, `voice.tool`,
`voice.interrupt`. Counters: `relay.voice.turns` (by endpoint reason), `relay.voice.barge_ins`,
`relay.voice.backchannels_ignored`, `relay.voice.inbound_frames_dropped`,
`relay.provider.errors`. Gauge: `relay.voice.active_sessions`.

`bench/pipeline_bench.py` runs the real engine on the real event loop against simulated
providers with configurable latency distributions. It reports engine overhead, meaning
endpoint-to-first-audio minus the simulated provider delays. Its output is labelled as
simulation and is not production latency. Results, where recorded, are in
[verification.md](verification.md).

## Guarantees

Under the stated mechanisms, and assuming the carrier follows its documented mark and
`clear` semantics:

1. **Single writer.** Turn state is changed only by the controller task. All other tasks
   communicate with it through its inbox.
2. **No leaked work.** When `VoiceSession.run` returns, no task it started is running. When
   a response is cancelled, its model stream, synthesis streams and read-only tool calls are
   cancelled and awaited before reconciliation.
3. **Interruption order.** On interruption, the model is gated before synthesis is
   cancelled, synthesis is cancelled before the pacer is flushed, and the pacer is flushed
   before `clear` is sent. No frame of the interrupted response is sent after `clear`.
4. **Heard text never over-reports.** For every assistant utterance, `heard_text` is a
   word-aligned prefix of what was generated, and it does not extend past audio the carrier
   reported as played before `clear`. The shortfall is bounded as described in
   [Spoken truth](#spoken-truth-what-the-caller-heard).
5. **History holds heard text only.** Model context in this call, and context assembled
   later on any channel, contains assistant text the caller heard, never generated text the
   caller did not hear.
6. **Side effects survive interruption.** A side-effecting tool call that has started is
   not cancelled by barge-in or by the end of its response. Its `tool_use` / `tool_result`
   pair enters history. It executes at most once per idempotency key within the call, and
   across retries as far as the executor deduplicates on the key. At hangup it is given
   `tool_drain_timeout_s` to finish.
7. **Backchannels and echo are never turns.** Speech classified as backchannel or echo
   during agent speech is discarded and is never committed as user input.
8. **Caller speech is not lost to non-interruptible audio.** Speech over uninterruptible
   audio, or below the barge-in thresholds, is retained and endpointed after the agent
   finishes.
9. **Safety does not depend on the model.** Hazard detection, escalation and guidance text
   are deterministic and policy-driven. Guidance is spoken verbatim and cannot be
   interrupted.
10. **Speculation has no observable effect on a miss.** A speculative response produces no
    audio and no tool execution unless it is adopted.

## Non-guarantees and known weaknesses

- **Under-reporting.** Heard text may miss up to roughly one mark interval plus one round
  trip of speech, typically one or two words, when an interruption lands between marks.
- **Echo heuristic.** Echo detection is token overlap with the text currently playing. A
  caller who interrupts by repeating the agent's own words is treated as echo until they say
  something new.
- **Tools cancelled at hangup.** A side-effecting tool still running after
  `tool_drain_timeout_s` at hangup is cancelled. Its effect may or may not have happened. The
  idempotency key makes a later retry safe, but nothing retries it automatically.
- **Key scope.** Tool idempotency keys are per conversation and per exact arguments. Two
  identical calls with identical arguments in one conversation are one effect, even when
  they are minutes apart.
- **Carrier conformance.** The rule depends on carriers echoing marks only for audio that
  played or was flushed, in send order. A carrier that echoed early would make heard text
  over-report.
- **Single replica.** A call's state lives in one process. If that process dies, the call
  ends, conversation events persisted so far survive, and the reaper sends the follow-up SMS.
  There is no call migration.
- **DTMF** is used only as an answer to a question the caller just heard (the last heard
  assistant utterance ends with `?`). There are no menu semantics.
- **Tuning** values are code defaults (`VoiceSessionConfig`) and are not exposed as
  environment configuration.

## Default parameters

From `relay.realtime.contracts.VoiceSessionConfig`:

| Group | Parameter | Default |
|---|---|---|
| Endpointing | `mode` | `hybrid` |
| | `min_silence_ms` / `max_silence_ms` | 450 / 1100 |
| | `provider_grace_ms` | 120 |
| Barge-in | `min_speech_ms` | 280 |
| | `min_words` (non-backchannel) | 2 |
| | `echo_similarity` | 0.8 |
| Pacing | `frame_ms` / `lead_ms` / `prefill_ms` | 20 / 160 / 60 |
| | `max_buffer_ms` | 4000 |
| Marks | `min_interval_ms` | 240 |
| | `reconcile_timeout_ms` | 1500 |
| Chunking | `first_chunk_min_chars` / `min_chunk_chars` / `max_chunk_chars` | 18 / 40 / 220 |
| Speculation | `enabled` / `stable_ms` | true / 250 |
| Limits | `max_call_s` | 1800 |
| | `max_tool_rounds` | 4 |
| | `llm_max_tokens` | 400 |
| | `tool_drain_timeout_s` | 10 |

The clause chunker cuts model text into contiguous slices at clause punctuation followed by
whitespace (so "3.50" or "e.g." mid-token never splits). The first chunk is cut after
`first_chunk_min_chars`, later chunks after `min_chunk_chars`, and a chunk is forced at
whitespace beyond `max_chunk_chars`. The concatenation of the chunks is exactly the
generated text, which keeps TTS text offsets aligned with the generated text for
reconciliation.
