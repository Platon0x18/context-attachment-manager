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
