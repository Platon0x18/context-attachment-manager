# Codex CLI loopback checks

Run with Node 26 and Codex CLI 0.179.0 on PATH. Each suite creates a temporary home, a CAM profile with replay protection, and an HTTP fixture on loopback. The child processes receive no login or API credentials. All prompts, images, calls and provider responses are synthetic. The CLI builds the requests and performs the actual retries, compaction and steering.

From the repository root run each suite separately. Pass scenario names after the script name to select individual cases.

```sh
node spike/scripts/cam-cli/direct.mjs
node spike/scripts/cam-cli/steer.mjs
node spike/scripts/cam-cli/visual.mjs
node spike/scripts/cam-cli/power.mjs
```

The direct suite includes intentional failures. A pass requires the expected CLI exit and provider request count. The steering suite includes direct controls and requests using the native OpenAI wire format against a local URL. The compaction cases verify the window header, tool results and receipt of the queued message. The visual suite checks image counts and identity at the receiver. The macOS power check verifies that parallel users share an idle-sleep assertion and release it when finished.

The runtime guard is enabled by the profile's `codex-stop-replay` flag. On macOS it prevents idle system sleep for up to 30 minutes per active guarded request, without changing display or power settings. A lost upstream response can still have an unknown outcome. Automatic replays without evidence of progress stay blocked.

The `steer-native-series` case queues 13 user messages during a single turn with three completed local tool calls. It covers an interrupted draft, a heartbeat before the first response event, a partial event, steering before headers and a batch of three messages. The direct control must receive the same sequence. A native continuation requires the previous input prefix, the same turn and window, and evidence of new user input. This check assumes a trusted local client.

## Indexed image histories

For large histories CAM streams the upload and looks up existing image bytes in the local index. With the default settings only base64 payloads matched to stored originals count towards up to 768 MiB of additional input. The decoded input stays bounded at 1 GiB. Unmatched bytes and the final serialized body each have a 256 MiB limit. The cumulative check also applies during an unfinished image, before a match is available. An explicit `CAM_MAX_BODY_MIB` disables the additional allowance. No automatic request splitting occurs.

These optional tests create large synthetic images in a temporary profile. The HTTP cases check that pinned and new images arrive unchanged, or that an oversized pinned set stays local. The CLI case checks the three most recently recalled images at the receiver.

```sh
node spike/src/large-codex-request.ts --indexed --zstd
node spike/src/large-codex-request.ts --indexed
node spike/src/large-codex-request.ts --keep-all --zstd
node spike/scripts/cam-cli/visual.mjs window-indexed
```

## Cancelling and steering

For an explicit stop, the interrupt cases wait for an interrupted turn, check that no extra request arrived, then start a different turn on the same thread. For an in-flight correction the turn stays the same. The command cases use short local timers to let Codex generate its own running and exited command status. They cover one completed command, overlapping commands, a draft tool call, a completed reasoning item and the next tool result. The clock cases deliberately wait for the CLI to emit a time reminder.

A new native user message may be followed by one command status and one time reminder. CAM checks the original input, previously completed output items, message IDs, timestamps, turn, window and provenance. A status message alone cannot authorize another attempt. A refused follow-up records a fixed reason in `steerDeclined`. This check never writes message text or command arguments to the diagnostic field.

With replay protection enabled, an optional empty file named `codex-dedicated-http1` in the CAM data directory selects a fresh HTTP/1.1 connection per built-in Codex responses POST on engine start. Remove it and restart the engine to restore adaptive selection. The option avoids shared HTTP/2 streams and adds connection setup time. A connection failure once the last part of the request has been handed to the socket can still have an uncertain outcome.

## Idle Responses streams

Run `node spike/scripts/cam-cli/idle.mjs` for a direct timeout control and a guarded 95-second silence. The direct control checks that Codex actually retries with only a completed reasoning item after losing a draft. The guarded case checks one tool execution on the original response followed by a single tool result POST. Run `node spike/scripts/cam-cli/idle.mjs full` for a 310-second gap with a 300-second CLI idle deadline.

On guarded native Codex streams CAM may send a local SSE ping at a complete event boundary while waiting. A comment alone does not reset the CLI 0.179.0 idle timer. CAM requires an identified live response, a stream with no content encoding or fixed length and an SSE or absent content type. It sends at most ten pings between upstream events. The first ping normally arrives after 30–60 seconds of silence. Pings do not execute a tool, enter the provider event parser, count as model output or authorize another request. Client cancellation still closes the upstream request. A dead connection or a longer stall can still have an unknown outcome.

## Interrupted uploads

Run `node spike/scripts/cam-cli/idle.mjs upload-reset upload-late upload-exhausted upload-accepted` to interrupt large synthetic tool results. The receiver checks that the same images arrive intact, that exactly one tool runs and that each complete request arrives at most once. The late reset comes after the setup budget has expired.

For guarded HTTP/1.1 Responses POSTs with a known Content-Length, CAM feeds large bodies to the client request in 64 KiB writes. A transient disconnect allows one fresh upload only while part of the body is still held back, no response bytes have arrived and the client is still connected. If both uploads stop short, the outcome is undelivered. The trace records `incompleteUploads` and the number of bytes held back at the last such failure in `withheldBytes`. Once CAM hands off the final bytes, an unacknowledged request keeps the existing replay protection. The absence of a local write completion time alone cannot authorize another upload.

## Steering while the previous response is still in flight

The steering suite includes four races with delayed cancellation. A loopback relay holds the old connection open until the real Codex client submits its next POST. The fixture then finishes a reasoning or commentary item before CAM sees the close. The relay forwards the client body unchanged. These cases run with Codex CLI 0.179.0 and the 0.179.0-alpha.5.1 executable bundled with Desktop. Put the desired binary first on PATH.

CAM can record `user-before-output` when a verified native user message was created during the open stream and strictly before all missing trailing reasoning or commentary items arrived. The guard checks both the user ID timestamp and the creation time, the turn and window, the immutable request prefix and every retained item. A changed output, a tool result or an automatic reconnect without user input cannot use this path. The guard stores up to four output timestamps alongside the existing fingerprints.

## Plain text on the HTTP route

A guarded Codex chat can use the shared endpoint before it has any attachments. For ordinary buffered text in the initial native window, CAM records `textPass: true` and forwards the original request bytes. This path skips selection, image indexing, feature instructions and re-encoding. Transport checks for interrupted requests, duplicate delivery and live streams still run. The routing setting applies to the whole profile.

CAM checks every POST independently. Image uploads, images returned by tools, hosted image results, compaction, forks, transfers and unrecognized items use the regular path. A large streaming request may require the index even when its opening items are text. A compacted window can contain pinned images absent from the visible input. The HTTP test verifies unchanged plain and Zstandard bodies, the first tool image, and recovery of a pinned original after compaction.

## Collaboration and profile isolation

Run `node spike/scripts/cam-cli/steer.mjs steer-native-after-agents-bare-reason-custom steer-native-after-agents-mailbox-partial steer-native-after-agents-paired-bare-reason-custom steer-native-after-agents-late-kept-comment`.
The real client calls a local test tool and steers a live stream. Only these fixtures use a relay to substitute synthetic collaboration items in the recorded wire format. The paired case checks two queued messages with text and opaque content in each. No agent is launched. Each accepted POST must reach the responder exactly once. The unit and HTTP suites cover altered prefixes, wrong senders, expired messages, ambiguous or missing delivery records, and concurrent duplicate submissions.

Run `node spike/scripts/cam-cli/profile.mjs` to check direct and profiled requests in separate Codex CLI processes with disposable data. The test runs against loopback endpoints and uses dummy credentials. `node spike/scripts/cam-cli/visual.mjs generate-profile` checks the last three verified generations plus the reference without a thread selection file.

The optional POSIX launcher `./cam-gen` checks engine readiness and runs `codex -p cam`. For Codex CLI 0.179 use a separate `cam.config.toml` in the Codex home with the following contents for the standard port.

```toml
openai_base_url = "http://localhost:17891/__cam/generate/backend-api/codex"

[features]
respect_system_proxy = true

[plugins."codex-attachment-manager@codex-attachment-manager"]
enabled = true
```

This profile sends the complete request through the local engine. It does not change the base configuration. Direct operation outside that profile requires a direct endpoint in the base configuration. The local route selects a default window of three when automatic selection and the usual verification checks allow it. Explicit thread settings take precedence. Ordinary routes retain their existing behavior. Starting this profile does not select a provider for Desktop chats.
