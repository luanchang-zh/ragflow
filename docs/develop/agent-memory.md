# Memory capture and read-only recall

Memory records conversations captured automatically by a host
hook (Codex, DeepSeek Harness/DSH, WorkBuddy), stores each batch of sanitized
turns as one Raw record, and lets an agent recall Raw, Fact and Observation records
through HTTP, the read-only Memory MCP tool group, or the CLI.

The desktop app contains a complete in-process RAGFlow (SQLite metadata,
embedded document engine, cache, queue and object storage). It does not need a
cloud login, a remote server URL or a deployed API key.

There is intentionally **no** `memory_add` tool, no CLI `add` command, no
free-form agent write endpoint, no transcript backfill, no historical scan,
and no Wiki integration or Knowledge page pipeline. Ordinary
`/api/v1/messages` writes and their defaults are unchanged. Knowledge page
read/write/search tools are not mounted because their backend does not exist
yet; only the three existing abilities below are exposed.

## Desktop local mode and trusted bindings

The desktop target selection is stored in one trusted local file shared by the
Hook spool, the CLI and Desktop management (0600):

```
<UserConfigDir>/ragflow/agent-memory/config.json
```

```json
{
  "version": 1,
  "default_host": "codex",
  "identity": "local-owner",
  "local_instance_id": "instance-...",
  "hosts": {
    "codex": {"memory_id": "mem-1", "mode": "read_capture", "agent_id": "codex", "user_id": "local-owner"},
    "dsh": {"memory_id": "mem-1", "mode": "read_only"},
    "workbuddy": {"memory_id": "mem-2", "mode": "disabled"}
  }
}
```

`server_url`, `mcp_endpoint` and `api_key` are not required in desktop local
mode. They remain optional fields for existing standalone/explicit remote
configs. `local_instance_id` is the stable identity of the desktop data
directory; dynamic ports and credentials are never stored as persistent
identity.

| Mode | MCP/CLI recall | Automatic capture |
| --- | --- | --- |
| `read_capture` | by read permission | queue + upload when write permission exists |
| `read_only` | by read permission | off, pending delivery is rejected |
| `disabled` | off | off, pending delivery is rejected |

No directory binding exists. A missing target never falls back to another
memory. MCP recall tools expose no `memory_id`, target host or server URL; the
target comes from the trusted session. CLI reads use the filesystem path
`memories/<memory_id>` and the CLI's normal API server authentication, not
Hook bindings, local discovery credentials or the spool. The server enforces
memory access permissions; unauthorized or missing targets fail explicitly.

### Dynamic local instance discovery

A running desktop API process writes a 0600 discovery record:

```
<UserConfigDir>/ragflow/agent-memory/desktop-instance.json
```

```json
{
  "version": 1,
  "instance_id": "instance-...",
  "pid": 12345,
  "endpoint": "http://127.0.0.1:49300",
  "mcp_endpoint": "http://127.0.0.1:49301/mcp/memory",
  "control_token": "<per-process desktop control credential>",
  "started_at": "2026-12-25T09:00:00Z"
}
```

Desktop publishes discovery data at startup and removes its own entry on
graceful shutdown. `install-hook` uses the running local instance to verify
identity and target permissions, and the Desktop spool consumer uses the
running Desktop API listener and checks the captured instance ID before
sending. Local batches stay bound to the same instance across restarts. CLI
filesystem reads do not read this discovery file.

The desktop control credential protects management/configuration routes; Agent
MCP session credentials never authorize those routes. Loopback alone and the
desktop build's implicit local-owner auth are not sufficient for management:
`X-RAGFlow-Desktop-Token` must match the running process's control credential.

### Desktop in-process Memory MCP endpoint

The desktop API process also starts a loopback-only MCP listener at
`http://127.0.0.1:<dynamic-port>/mcp/memory` (returned by discovery and
`GET /api/v1/system/agent-memory/mcp`). It serves the three read-only tools
directly from the in-process `MemoryService`/`MemoryConnector`. It does not
forward to a remote URL, does not call `/api/v1/mcp/memory` over HTTP, and does
not require an upstream API key.

An Agent would connect with a per-session local credential
(`Authorization: Bearer <local-session-token>`); the credential is unrelated to
deployment API keys. The target memory comes from the trusted session's active
ReAct round snapshot; the client cannot select a target with
`X-RAGFlow-Memory`, tool arguments or another header.

The session/round lifecycle HTTP management routes are not exposed. There is
**no trusted Desktop wiring that creates or issues a local MCP session**, so
Desktop MCP cannot establish a session or a bound round and the loopback
endpoint rejects requests without a session token (HTTP 401). There is no
default session, default memory, fallback, auto-issuance or replacement route.
The internal `desktopmemory` manager/session/round code and its unit tests are
internal implementation only and are not exposed through the desktop HTTP
router.

Remaining trusted desktop settings routes (desktop build only, existing desktop
auth middleware plus loopback plus `X-RAGFlow-Desktop-Token`; responses never
return the control credential or stored API keys):

| Route | Purpose |
| --- | --- |
| `GET/PUT /api/v1/system/agent-memory` | Read/update host bindings, modes and default host |
| `GET/PUT /api/v1/system/agent-memory/mcp` | Read local MCP endpoint/three enabled tools or set `enabled_tools` subset |

The desktop-internal lifecycle is not exposed as Agent MCP tools. Host-side
automatic registration of the endpoint/session and launch-time round callbacks
for Codex/DSH/WorkBuddy are not supported; the endpoint/session token must be
delivered through a trusted launch channel.

Behavior and failure boundaries:

- HTTP protocol: `initialize` (2025-11-25 and earlier supported versions),
  `notifications/initialized` (HTTP 202, empty body), `tools/list` and
  `tools/call`; request bodies are capped at 1 MiB.
- A valid session with no active round can initialize/list the three tools;
  `tools/call` returns `isError=true` with `SCOPE_UNAVAILABLE`.
- Active rounds are immutable snapshots. A target switch during an active round
  keeps that ReAct on the old memory; a second active round returns
  `ROUND_ACTIVE`; after ending the round, the next round snapshots the new
  memory. Concurrent sessions keep independent snapshots.
- Every request reloads the trusted config. A missing/disabled host target
  blocks the active session (`SCOPE_UNAVAILABLE`), deleted/expired sessions
  return 401, and `MemoryService` permission/visibility checks fail closed with
  no fallback to another memory. ReadOnly permits read only; Disabled stops
  both MCP and CLI reads.
- Status/errors/logs never include the control credential, session token or API
  key. MCP `tools/list` contains only the three tools enabled in config; no old
  `memory_search`/`memory_get` or page tools are registered.

The ordinary standalone `POST /api/v1/mcp/memory` remains available on server
deployments with existing auth + `X-RAGFlow-Memory` and exposes the same three
tools. Ordinary `POST /api/v1/mcp` is unchanged.

## Capture API

`POST /api/v1/memories/:memory_id/raw` accepts only a capture batch:

- Headers: existing authentication; on desktop local mode the existing desktop
  owner middleware applies. The endpoint sits behind `ToggleMemory()`.
- Body limit: 1 MiB. Unknown fields and trailing JSON are rejected.
- Fields: `idempotency_key`, `host`, `user_id`, `agent_id`, `session_id`,
  `messages[]`.
- Each turn has `user_input`, `agent_response`, `conversation_at`, optional
  sanitized `progress[]`, `execution[]`, `attachments[]`, `execution_omitted`, `turn_status`.
- Success returns `{id, type:"raw", origin:"hook", status:"saved",
  deduplicated}`.

Each request carries 1–100 turns. The server checks write permission and
the authenticated user, redacts the turns again and resolves the embedding
dimension from model metadata. An offline embedding endpoint does not prevent
capture if the dimension is known.

| Storage | Fields | Purpose |
| --- | --- | --- |
| Raw document | `memory_id`, `message_id`, `origin`, `host`, `content`, `raw_input_json` | Keep the transcript, structured turns, timestamps and vector dimension together. Infinity maps origin and host to keyword columns. |
| Raw document | `capture_key`, `payload_hash` | Scope the key by tenant, Memory and principal, then compare sanitized payloads on retry. |
| Raw document | `status`, `forget_at` | Apply existing disable, restore and forget rules. |
| Existing `memory_task` | `kind`, `source_id`, `input`, `state` | Reference the Raw ID and carry attribution without copying the dialogue into SQL. |

After confirming that the document is readable, the server schedules a
`vectorize` job and, when Facts is enabled, an independent `extract` job.
Each uses the existing task retry mechanism and checks source visibility.
A vector failure leaves Raw readable and does not block extraction.
Migration 31 reserves the database version without creating tables or
changing existing data.

Deduplication is best effort. A matching key and payload reuse the visible
Raw ID and repair missing jobs. A conflicting payload is rejected. Lookup
errors are retryable. Concurrent requests, index refresh delays and replay
after physical deletion can still create duplicates.

## How a captured turn becomes Facts input

Capture determines what can be read back. Facts preparation selects a
subset of that stored evidence for extraction. Both stages use deterministic
rules and require no additional model call.

1. **Identify the speaker and pair events.** DSH accepts user messages with
   a user source or no source. It skips tagged runtime and skill injections
   and keeps public assistant text. Hook adapters associate tool calls and
   results by call ID when available. A missing result has unknown status.
2. **Sanitize before storage.** The CLI and the capture service apply
   `RedactTurn`. Known credentials, passwords in connection strings,
   authorization headers, signed URLs and inline data are masked or removed.
   Pattern matching cannot identify every sensitive value. Attachments keep
   metadata only. The product's own recall calls lose their returned evidence
   to prevent feedback. Tool input, output and diff are each bounded to 512
   Unicode code points. The CLI keeps the last 200 execution items per turn.
3. **Select evidence for Facts.** Skip self-recall and routine successful
   reads. Require explicit success for file changes. Retain build and test
   outcomes. Match retries before shortening fields. A failure opens a group
   keyed by the operation and its target. Keep a representative failure and
   the last attempt with a repeat count. Independent edits stay separate.
4. **Bound evidence and split windows.** Output and error each get 320 code
   points, diff 360, input, query and summary 240 each, command 300 and task
   220. Keep up to six progress entries of 220 each. Above the 12,000-point
   execution budget, drop lower-priority items first, oldest first on ties,
   protecting the last item. User questions and final answers are outside
   this budget. Fit complete turns into 3,000-point windows where possible.
   Split long turns at event boundaries, then split oversized events.
   Continuations can include up to 400 points of read-only task context
   outside the source span.

For example, two timeouts followed by a successful calendar lookup remain
three attempts in Raw. Facts can see one timeout and the final result with
`repeat_count=3`. A successful lookup reporting no availability provides
no evidence of a reservation.

See `internal/memory/redact.go`, `internal/memory/execution.go`
and `internal/service/memory_hook_facts.go` for the corresponding rules.

## Read-only recall

Retrieval and detail use the ordinary Memory HTTP response format.
The CLI and MCP adapt records to their own output formats.

- `POST /api/v1/memories/{memory_id}/retrieve` returns ordinary message rows
  in `data`. Use top-level `types` to select records. The optional
  `similarity_threshold` and `keywords_similarity_weight` are top-level
  parameters. Filters such as `host` and `session_id` narrow results within
  the authorized memory.
- `GET /api/v1/messages/{memory_id}:{message_id}/content` reads one message.
  Use the returned `message_id` after the literal colon. Source visibility
  applies to readback.

For conclusions, send the following retrieval body.

```json
{"query":"Saturday availability","types":["memory_facts","observation"],"limit":5}
```

For recent original messages, use an empty query and the Raw type.

```json
{"query":"","types":["raw"],"host":"codex","limit":5}
```

The CLI and MCP present search previews in `results`. Their record IDs are
strings. Read a record by ID to see the full stored content.

### Ranking and source links

The CLI sends Raw searches to the standard retrieval endpoint, which can
combine keyword and vector results. MCP searches Raw messages by keyword
without requiring an embedding model. Both support browsing recent messages
with an empty query. The same query can return different rankings.

When a search explicitly includes Observations, the service resolves their
`sources` for the returned page. Detail reads use the same resolver. Each
entry keeps the Fact ID and omits the Raw ID value if that source was
withdrawn. The CLI consumes these links directly.

A request for exactly `memory_facts` and `observation` reports a disabled
Facts pipeline with application code 409. Adding `raw` keeps mixed retrieval
available. Browsing counts visible rows toward the offset and continues
scanning until the page fills or results run out. Ranked searches filter
withdrawn Raw rows before reranking and paging the existing candidate pool.
The service checks Raw visibility in batches of up to 500 source keys.

### MCP tools (three)

`POST /api/v1/mcp/memory` (standalone) and the desktop local endpoint expose
exactly these three fixed-scope read-only tools; old `memory_search`/`memory_get`
are not registered:

- `memory_search_facts`: Facts and Observations; args `query`, `limit`,
  `preview_chars`, `host`, `agent_id`, `session_id`, `user_id`. Facts disabled
  returns `PIPELINE_DISABLED`.
- `memory_search_messages`: Raw messages; same args; empty query browses
  recent messages.
- `memory_read_record`: required `id`; reads complete Raw/Fact/Observation.

Unknown fields (including `scope`, `memory_id`, `server_url`, `fact_options`,
credentials) are rejected. Tool failures use `isError=true` and
`structuredContent.error`. Page tools `memory_search_pages`, `memory_read_page`,
`memory_write_page`, `memory_patch_page` are not mounted (no Knowledge page
backend yet).

### CLI (filesystem reads)

```bash
ragflow-cli ls [memories]
ragflow-cli ls memories/<memory_id>
ragflow-cli ls memories/<memory_id>/facts [-n N]
ragflow-cli ls memories/<memory_id>/sessions
ragflow-cli ls memories/<memory_id>/sessions/messages [-n N]
ragflow-cli search <query> memories/<memory_id> [-n N]
ragflow-cli search <query> memories/<memory_id>/facts [-n N]
ragflow-cli search <query> memories/<memory_id>/sessions/messages [-n N]
ragflow-cli cat memories/<memory_id>/facts/<record_id>
ragflow-cli cat memories/<memory_id>/sessions/messages/<record_id>
```

The desktop build uses `ragflow-desktop-cli`. These commands use the same CLI
API server selection and authentication as other filesystem paths and accept
`-o/--output json|plain|table`; they reject legacy Memory-only flags such as
`--filter-host`, `--agent-id`, `--session-id`, `--user-id` and
`--preview-chars`. `ls memories` lists access-checked spaces visible to the
credential. Each space exposes `facts` and `sessions/messages`; listing or
searching a space checks `/memories/{id}/config` first, and unauthorized spaces
fail without leaking content. Space search omits `types` so the server default
applies; `facts` selects `memory_facts` and `observation`; `sessions/messages`
selects `raw`. Searching the intermediate `sessions` directory is rejected;
use `sessions/messages`. Cross-memory search (`search ... memories`)
is rejected; omitting the path keeps the existing datasets search default.
Search results use the existing filesystem output formats and include a content
preview, record path and score (`-o json` returns them as an array);
`cat` returns complete content and rejects directories, nonexistent records,
and mismatched record ID, memory ID or message type. Record paths preserve
large integer IDs. Errors from the server are reported directly; there is no
fallback to another memory, local Desktop credentials or the Hook spool.

## Local turn spool and Desktop delivery

The spool format is stored in the private state directory under `spool/v2/`.

```bash
ragflow-cli install-hook codex|dsh|workbuddy <memory_id>
ragflow-cli uninstall-hook codex|dsh|workbuddy
ragflow-cli capture-memory codex|dsh|workbuddy [--config PATH] < event.json  # internal host protocol
```

`capture-memory` is an internal hook entry point and writes only to the local
spool; it is not listed as a public command. The CLI captures locally even
when Desktop is closed. A prompt snapshot
pins the destination and expires after 24 hours. A valid completion or
interruption publishes one sanitized turn file. A completion without a turn
ID must match a single open snapshot. Ambiguous or incomplete turns are
skipped. The default spool capacity is 256 MiB. A full spool can lose new turns.

Desktop scans on startup and every five seconds. It groups turns by instance,
identity, Memory, host, agent, user and session. The default triggers are five
turns, 32,000 Unicode code points, five idle minutes or a session end.
Seven short turns normally produce one five-turn Raw and a two-turn tail
that waits for a trigger. Switching Memory leaves existing turns bound to
the captured target.

The consumer splits batches to fit the encoded request limit. For an oversized
single turn it drops progress, then older execution items. If the complete
question and answer still cannot fit, it skips the turn. It saves the ordered
members, trimming decisions and key in a manifest before posting to the local
Raw API. Retries use that same request even after batching settings change.

- `pending` batches retry on transient errors or a lost receipt.
- `confirmed` batches only need local cleanup.
- `rejected` batches require intervention. Check identity, instance, mode and
  permissions before retrying the batch from Desktop. Discarding removes local files.
- Turns expire seven days after completion. Pending and rejected batches
  expire seven days after their oldest member completed.

## Host integrations and packaging

`ragflow-cli install-hook <host> <memory_id>` installs only the named host's
Hook or DSH plugin. It prefers a running local Desktop instance and verifies
identity/target through its local API with the desktop control credential;
otherwise it uses `RAGFLOW_HOST` / `RAGFLOW_API_KEY` (or the trusted config's
server URL / API key) with normal API verification. The target must be
readable/writable for capture (write, manage, or owner permission). Verification
fails closed before any host Hook, plugin or config binding is written. The
command writes the trusted config (including `local_instance_id` when local)
and keeps credentials out of host configuration files. `uninstall-hook <host>`
removes only that host's managed Hook or staged DSH plugin, preserves
third-party hooks and other host registrations, and does not require a memory
ID. Existing installations must reinstall their Hooks because registration now
uses the hidden `capture-memory` entry point; the previous Memory subcommands
and their options are removed.

- **Codex**: native command hooks merged into `$CODEX_HOME/hooks.json` for
  SessionStart, UserPromptSubmit, Stop, Interrupt, SessionEnd, PreCompact and
  PostCompact. At completion the CLI can recover current-turn evidence from
  a trusted Codex session file.
- **DSH**: the Cordis plugin assembles public messages, tool results and
  child-session evidence in memory and hands the completed turn to the CLI.
  Setup stages the plugin and writes a Cordis insert patch. The user mounts
  the patch in the DSH profile.

- **WorkBuddy**: hooks merged into `$WORKBUDDY_HOME/settings.json`; uses
  `generation_id` when present and never substitutes `messageId`/`traceId`.
  Protocol references: <https://www.workbuddy.ai/docs/zh/cli/hooks> and
  <https://www.workbuddy.ai/docs/cli/hooks>. Documented input fields include
  `session_id`, optional `generation_id`, `cwd`, `hook_event_name`,
  `tool_name/tool_input/tool_response`, `prompt`, `last_assistant_message`,
  Claude-style `hooks`, and ignored `transcript_path`. Desktop hosts can emit
  a different event subset (especially PreCompact/PostCompact/SessionEnd/
  SubagentStart/SubagentStop), `agent_id`/`agent_type`/`interrupt` fields, and
  `hookSpecificOutput` reminder support; missing `generation_id` degrades to
  prompt matching and skipping ambiguous completions. Only evidence included
  in a completion can be captured.

Desktop packaging (`desktop/stage-sidecar.sh` and platform Tauri resource
configs) stages both `ragflow-desktop` and `ragflow-desktop-cli` beside the
bundled resources plus the DSH plugin source; setup resolves the bundled CLI and
plugin from the executable's resource tree so Hooks can invoke the CLI without
asking the user for a separate binary path. The desktop app does not
automatically register the desktop MCP endpoint/session with Codex, DSH, or
WorkBuddy.

## Testing and boundaries

- Unit tests: `internal/memory` (protocol/redaction/adapters),
  `internal/desktopmemory` (local MCP protocol, three tools, unbound/ReadOnly/
  Disabled, session isolation, concurrent round snapshots, enabled-tool filter),
  `internal/mcp` (standalone three tools/auto target), `internal/cli` and
  `internal/cli/filesystem` (Memory filesystem ls/search/cat paths and types,
  cat validation, Hook install/uninstall, local capture/spool/queue),
  `internal/handler`, `internal/service`, engine packages.
- Desktop build: `bash build.sh --desktop`.
- DSH plugin sample test: `node plugins/dsh-ragflow-memory/test.mjs`.
- `TestMemoryCaptureAcrossEngines` is an integration-tier test covering the
  capture write path, Raw read/search, vector backfill, withdrawal, and
  extraction task checks against MySQL plus Elasticsearch, OpenSearch, and
  Infinity; it requires the service environment variables documented in the
  test file.
- Out of scope: real Codex/DSH/WorkBuddy host processes, host-side automatic MCP
  registration/round callbacks, real model/embedding providers, and Knowledge
  page APIs/tools.
