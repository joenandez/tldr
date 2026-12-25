# Agent messaging wire protocol

This document specifies the wire contract of the agent messaging daemon: how a
client talks to the daemon over a local socket, and how two hosts exchange
messages through a relay. It is written so that a third party can build a
compatible client without reading the daemon source.

The words MUST, MUST NOT, SHOULD and MAY are used in their usual normative
sense. Where this document and the reference implementation disagree, the
implementation is the truth and this document is a bug.

Machine-readable schemas (JSON Schema, draft 2020-12) are in
[`schema/`](schema/). Every example shape below has a schema, and the test
`messaging/test/conformance/protocol_schema.test.mjs` validates frames
captured from a real daemon against them. Schemas describe shape only. Rules
that need state or arithmetic (idempotency, fencing, size limits, id
derivation) are stated here and marked "not in the schema".

| Schema file                                       | Describes                                           |
| ------------------------------------------------- | --------------------------------------------------- |
| `request-envelope`                                | A client-to-daemon frame                            |
| `response-envelope`                               | A daemon reply, success or failure                  |
| `event-envelope`                                  | An unsolicited daemon-to-client frame               |
| `error`                                           | The `error` object of a failed reply                |
| `capabilities`                                    | The capability list                                 |
| `handshake-result`                                | The result of `protocol.handshake`                  |
| `message-commit-request`, `message-commit-result` | Sending a message                                   |
| `obligation-effect`                               | The effect a message declares                       |
| `message`                                         | A message as a consumer receives it                 |
| `obligation`                                      | One obligation chain as `lifecycle.view` reports it |
| `delivery-receipt`                                | The result of `delivery.complete`                   |
| `relay-envelope`, `relay-receipt`, `relay-frame`  | The host-to-relay wire                              |

Each schema has `$id` of the form `urn:tldr:protocol:schema:<name>`. Schemas
refer to each other by those ids, so register all of them with your validator.

## 1. Versioning

- The protocol version is the string `"major.minor"`. This document specifies
  version **1.1**.
- Only the major component gates compatibility. A daemon answers a frame whose
  major differs from its own with `protocol_incompatible`, before it checks
  credentials or writes any state.
- A minor version adds capabilities and optional members. A client MUST ignore
  response members it does not know. A client learns what the daemon supports
  from the capability list (section 5), not from the minor number.
- The relay wire (section 11) has its own version, the integer `1`, carried as
  `v` in envelopes, receipts and the `hello` frame. A different `v` is refused.
- The daemon also reports a `state_schema_version` (an integer) in the
  handshake result. It describes the daemon's storage and carries no
  compatibility promise to clients.

## 2. Transport and framing

- The daemon listens on a Unix domain socket. The reference daemon creates
  `tightbeam.sock` inside its state root. Access control is the filesystem
  permission on that directory.
- A frame is one JSON object on one line: UTF-8 text ending in `\n`. A
  serializer that escapes newlines inside strings (as `JSON.stringify` does)
  always produces one line.
- A frame MUST NOT exceed 1 048 576 bytes (1 MiB). A longer line, or a line
  that is not a JSON object, is a frame-level failure: the daemon replies with
  `malformed_request` and `request_id: null`, then closes the connection.
- A request that parses but breaks the envelope rules (a missing `op`, say)
  gets a `malformed_request` reply that echoes `request_id` when it is
  usable. The connection stays open.
- Requests on one connection are handled strictly in order, and replies are
  written in that order. Different connections may interleave.
- Between replies, the daemon may write event frames (section 4.3).

## 3. Identifiers

Daemon-assigned ids are a fixed prefix plus 32 lowercase hex digits.

| Prefix | Names                                                |
| ------ | ---------------------------------------------------- |
| `app_` | an application (an authenticated client)             |
| `prn_` | a principal (a message sender or recipient identity) |
| `end_` | an endpoint (one running session of a principal)     |
| `cnv_` | a conversation                                       |
| `msg_` | a message                                            |
| `dlv_` | a delivery                                           |
| `obl_` | an obligation (root, attempt or delegation)          |
| `hw_`  | a handoff watch                                      |

A client treats ids as opaque strings. It MUST NOT parse meaning out of the
hex part.

## 4. Envelopes

### 4.1 Request

```json
{
  "protocol_version": "1.1",
  "request_id": "any non-empty string, unique within the connection",
  "app_id": "app_<32 hex> | null",
  "op": "protocol.handshake",
  "payload": {}
}
```

- `app_id` is required. It is the application id for an application
  connection and `null` for an administrative connection. After the
  handshake, every frame MUST repeat the id the connection authenticated as.
  A different value is refused with `malformed_request`.
- `payload` is an object; it defaults to `{}`.
- Credentials appear only in the `protocol.handshake` payload.

### 4.2 Response

Success:

```json
{ "protocol_version": "1.1", "request_id": "…", "ok": true, "result": {} }
```

Failure:

```json
{
  "protocol_version": "1.1",
  "request_id": "… | null",
  "ok": false,
  "error": {
    "code": "obligation_conflict",
    "message": "…",
    "details": { "field": "generation" }
  }
}
```

- `protocol_version` is the daemon's own version and is present even on
  `protocol_incompatible`.
- `capabilities` is present only on the successful `protocol.handshake` reply.
- `request_id` is `null` only when the frame never parsed far enough to learn
  it.

### 4.3 Events

An event is a frame the daemon sends without a request:

```json
{
  "protocol_version": "1.1",
  "request_id": null,
  "event": "inbox.delivery",
  "payload": {}
}
```

An event always has `request_id: null` and an `event` member; a response never
has `event`. Events are best-effort observations. They are never replayed, are
not queued across reconnects, and never replace reading durable state. After
`inbox.subscribe` names a principal, the connection receives an
`inbox.delivery` event for each new delivery to that principal, with
`message_id`, `conversation_id`, `principal_id`, `endpoint_id` and
`delivery_state`, sent after the delivery is committed. The subscription lasts
as long as the connection.

## 5. Handshake and capability negotiation

`protocol.handshake` MUST be the first operation on a connection. Any other
operation before it fails with `unauthenticated`; the connection stays open
for a retry. A second handshake on an authenticated connection fails with
`malformed_request`.

Application credential:

```json
{ "credential": { "kind": "app", "app_secret": "…" } }
```

with the envelope `app_id` set to the application's id. Administrative
credential:

```json
{ "credential": { "kind": "admin", "nonce": "…" } }
```

with `app_id: null`. The nonce is a single-use value the client first writes
to a file in the daemon's admin directory, which proves it can write there.
`client` (`{ "name", "version" }`) MAY be included for diagnostics.

Checks run in this order: the major version (`protocol_incompatible`), then
the credential (`identity_unverified` for an unknown application or a wrong
secret, deliberately indistinguishable), then optional context.

The result has `scope` (`"agent"` or `"admin"`), `app_id`, `protocol_version`,
`state_schema_version`, and for an application connection a `permissions`
array of `{ permission, allowed_authorities, allowed_runtime_types }`. The
reply also carries a top-level `capabilities` array.

**Capabilities** are strings. A client enables a feature only when its
capability is listed. Version 1.1 lists:

`compat.v1`, `admin.v1`, `messaging.v1`, `obligations.v1`, `delivery.v1`,
`resume.v1`, `state.v1`, `messaging.events.v1`, `channels.v1`,
`channels.reply-binding.v1`, `listener.v1`, `messaging.reply-causality.v1`,
`messaging.receipt.v1`, `session_hosts.v1`, `session_hosts.message_lookup.v1`,
`session_hosts.message_lookup.sessions.v1`, `session_hosts.held_work.v1`,
`resume.assert-active.v1`, `resume.copilot-wake.v1`, `messaging.sender-cwd`,
`messaging.operator.v1`, `messaging.request-action-id.v1`,
`delivery.claim-effect.v1`, `messaging.cross-host.v1`,
`conversation.events.v1`, `messaging.operator-status-batch.v1`.

The messaging core described in this document needs `messaging.v1`,
`obligations.v1`, `delivery.v1` and `messaging.events.v1`. The others describe
optional integrations (channel bridges, session hosts, resume, the
per-conversation event stream of `conversation.events.v1`, see
`docs/protocol.md`) outside this document. `capabilities.list` returns the same list at any time.

The handshake MAY include an `agent_wait_context` object (an optional
integration: it binds the connection to one waiting session). Only an
application credential may send it, and then the result also carries
`pending_reply_guard`. A client that does not wait on replies omits both.

**Permissions.** An application holds named permissions. The ones used here:
`send_as_principal` (commit messages), `read_inbox`, `acknowledge_delivery`,
`consume_outbound_requests` (claim and complete deliveries),
`manage_obligations` (read chains, run recovery), `register_endpoints`,
`read_health`. A call without the permission fails with `permission_denied`.
The daemon re-reads permissions on every request, so a revocation applies to
the next frame.

## 6. Errors

A failed reply carries `error.code` (stable), `error.message` (for people;
not stable) and optional `error.details` (structural hints such as
`{ "field": "op" }`; never a secret). Clients branch on `code` only. The code
set is open: a client MUST tolerate a code it does not know.

| Code                                                              | Meaning                                                                                                                  |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `protocol_incompatible`                                           | Major version mismatch                                                                                                   |
| `unauthenticated`                                                 | An operation before a successful handshake                                                                               |
| `identity_unverified`                                             | The credential could not be verified                                                                                     |
| `permission_denied`                                               | Missing permission, wrong scope, or a record the caller may not see (the same answer for "absent" and "not yours")       |
| `identity_conflict`                                               | A verified identity conflicts with an earlier recorded fact                                                              |
| `malformed_request`                                               | A bad frame or payload, an unknown operation, an unresolved reference with no more specific code, or an internal failure |
| `idempotency_collision`                                           | An idempotency key reused with a different payload                                                                       |
| `obligation_conflict`                                             | A stale generation, a closed obligation, a non-holder, or a lost race                                                    |
| `conversation_unknown`, `endpoint_unknown`, `application_unknown` | The named record kind does not exist for the caller                                                                      |
| `conversation_binding_conflict`                                   | The sending principal is not a participant of the conversation                                                           |
| `claim_held`                                                      | Nothing is claimable, or the delivery is already claimed or ended                                                        |
| `claim_expired`                                                   | A claim lease ended before the call                                                                                      |
| `blocked_unread`                                                  | The sender has an unread message in this conversation (section 8)                                                        |
| `operation_disabled`                                              | A retired operation; its message names the replacement                                                                   |
| `migration_incompatible`, `resume_handler_unavailable`            | Storage migration and resume outcomes                                                                                    |

## 7. Idempotency

`message.commit` requires an `idempotency_key`. Identity is the pair
(application, key). A repeat with the same key and an identical payload
returns the original result with `idempotent_replay: true` and writes nothing.
The same key with any changed field fails with `idempotency_collision`. A
client that retries after a lost reply MUST reuse the key. Whether two
payloads are "identical" is decided by the daemon and is not in the schema.

## 8. Messages

### 8.1 Committing a message

`message.commit` is the only operation that writes a message. Its payload
(`message-commit-request`):

| Member                                          | Rule                                                                                                                                         |
| ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `conversation_id` or `destination_principal_id` | Exactly one. `destination_principal_id` is allowed only with an `open` effect, starts a new conversation, and needs `conversation_metadata`. |
| `conversation_metadata`                         | `{ subject, reason }`, both non-blank. Required when `destination_principal_id` is used.                                                     |
| `sender_principal_id`                           | Required. The sending principal.                                                                                                             |
| `in_reply_to_message_id`                        | Optional (`null` counts as absent). The direct parent, which must exist in the conversation.                                                 |
| `body`                                          | A string of at most 262 144 UTF-8 bytes (not in the schema). A larger body fails with `malformed_request` before any write.                  |
| `metadata`                                      | Optional object, stored as given.                                                                                                            |
| `idempotency_key`                               | Required.                                                                                                                                    |
| `obligation_effect`                             | Required. Exactly one effect (section 9).                                                                                                    |

The message, its effect record, the obligation changes, the delivery rows and
any resume requests commit in one transaction, or none of them do. Events are
sent after it commits.

The result (`message-commit-result`) has `message_id`, `conversation_id`,
`effect` (`{ type, obligation_id, generation }`), and `idempotent_replay`.
The ids an effect creates are added to the result: `root_id` and `attempt_id`
for `open`, `delegation_id` and `watch_id` for `handoff.offer`.
`routed_endpoint_id`, when present, names the endpoint that received the
message or custody.

**Blocked sends.** A sender endpoint with an unread delivery in a conversation
cannot commit there until it reads. The commit fails with `blocked_unread`
and `details` `{ conversation_id, latest_unread_message_id,
oldest_unread_message_id, subject, sender_display_name, unread_count,
safe_action }`. Reads go oldest first.

### 8.2 The message projection

A consumer sees a message (`message`) as the `message` member of a
`delivery.claim` result, as an entry of `inbox.list`, and as the result of
`message.read`.

Required: `message_id`, `conversation_id`, `sender_principal_id`, `origin`
(`"agent"`, or `"inbound"` for one published by an external-channel bridge),
`body`, `metadata`, `created_at` (an ISO-8601 UTC timestamp with milliseconds).

Optional: `in_reply_to_message_id`, `sender_display_name`,
`conversation_subject`, `conversation_reason`, `effect` (`{ type,
obligation_id, … }`; `obligation_id` is `null` for `none`), and, when the
sender endpoint is known, `sender_endpoint_id`, `sender_session_id`,
`sender_runtime` and `sender_cwd`. `inbox.list` entries add `delivery_state`
and further read-side members. A consumer ignores members it does not know.

### 8.3 Reading and acknowledging

- `inbox.list` (`{ principal_id, endpoint_id?, since?, limit?, unread_only? }`)
  lists messages in receive order. `truncated: true` means the daemon stopped
  early to fit the frame limit; narrow the query.
- `message.read` (`{ message_id, principal_id, endpoint_id? }`) marks the
  message read. It advances transport facts only and settles no obligation.
- `message.acknowledge` (`{ message_id, endpoint_id, process_generation }`)
  records that the endpoint acknowledged the message. Result:
  `delivery_state: "acknowledged"`.

## 9. Obligations

An obligation is accountable work created by a message. The model:

- A **root** is the work an `open` effect created.
- An **attempt** is one endpoint's custody of a root. It holds the root.
- A **delegation** is work offered beneath an attempt or beneath another delegation. It is never created directly beneath a root.
- Each obligation has a `generation`, an integer from 1, that counts custody
  regimes. Together with the sender endpoint's `process_generation` it
  fences every mutation: a message from a stale process or a stale generation
  is refused with `obligation_conflict` and writes nothing.
- A node is `open` or `closed`. A closed node's resolution never changes.

### 9.1 Effects

Every committed message declares exactly one effect in `obligation_effect`
(`obligation-effect`). Effects are never inferred. An unknown `type`, a missing
`type`, or a member that belongs to another effect is `malformed_request`.
All effects except `open` carry `sender_endpoint_id` and `process_generation`.

| `type`            | Declares                                                                                                   | Meaning                                                                                                                                                                                                                                                        |
| ----------------- | ---------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `open`            | `target_principal_id`, `target_endpoint_id`, `completion_mode`, `sender_endpoint_id`, `process_generation` | Creates a root and an attempt held by the target endpoint. An agent-authored open carries the full sender fence; a message published by an external-channel bridge is outside this document. `completion_mode` is `message_committed` or `delivery_confirmed`. |
| `update`          | `obligation_id`, `generation`; optional `acknowledgement` (`true`), `wake_at`                              | Progress report from the holder. Nothing closes. `wake_at` (an ISO-8601 UTC timestamp) asks to be woken at that time.                                                                                                                                          |
| `handoff.offer`   | `obligation_id`, `generation`, `target_principal_id`, `registration_key`, `acceptance_deadline_at`         | Offers delegated work from the holder of an attempt or of an existing delegation; an offer on a root is refused with `obligation_conflict`. Creates a holderless delegation and a watch that awaits acceptance.                                                |
| `handoff.accept`  | `obligation_id` (the delegation), `generation`                                                             | The accepting endpoint becomes the delegation's holder.                                                                                                                                                                                                        |
| `handoff.decline` | `obligation_id` (the delegation), `generation`                                                             | Closes the delegation and reports once to the parent.                                                                                                                                                                                                          |
| `close.fulfilled` | `obligation_id`, `generation`, `outcome`                                                                   | The holder's final report. `outcome` is `success`, `failure` or `blocked`; the last two are still fulfilled closes.                                                                                                                                            |
| `close.cancelled` | `obligation_id`, `generation`, `reason`, `source`                                                          | Audited cancellation. The holder of the obligation may cancel it. A root may also be cancelled by the endpoint that opened it, or by an endpoint that replaced it through session resume (a lineage replacement).                                              |
| `none`            | (fence only)                                                                                               | An ordinary message that opens and closes nothing. Refused while the sender holds open work in the conversation.                                                                                                                                               |

### 9.2 States and transitions

`lifecycle.view` (`{ conversation_id?, root_obligation_id? }`, needs
`manage_obligations`) returns `chains`, one per root visible to the caller
(`obligation`). `status` is computed when read from the stored facts; there is
no stored status field.

| `status`              | When                                                                                                         |
| --------------------- | ------------------------------------------------------------------------------------------------------------ |
| `working`             | The root is open and some open node has a holder                                                             |
| `awaiting_acceptance` | An offered delegation has no holder and its watch awaits acceptance                                          |
| `delegated`           | An open delegation has a holder                                                                              |
| `needs_attention`     | The root is open but has no usable holder, or a failure was recorded (for example, a failed report delivery) |
| `done`                | The root is closed; `resolution` is set                                                                      |

Order of precedence when more than one applies: `done`, `needs_attention`,
`awaiting_acceptance`, `delegated`, `working`.

| From                     | Effect                                         | To                                                                      |
| ------------------------ | ---------------------------------------------- | ----------------------------------------------------------------------- |
| (none)                   | `open`                                         | root and attempt open; chain `working`                                  |
| `working`                | `update`                                       | `working` (the first one records first-progress facts)                  |
| `working`                | `handoff.offer`                                | `awaiting_acceptance`                                                   |
| `awaiting_acceptance`    | `handoff.accept`                               | `delegated`                                                             |
| `awaiting_acceptance`    | `handoff.decline`                              | delegation closed; parent notified once                                 |
| `awaiting_acceptance`    | acceptance deadline passes                     | delegation closed `failed` (`acceptance_expired`); parent notified once |
| `delegated`              | `close.fulfilled` on the delegation            | delegation closed; result goes to the parent                            |
| `working`                | `close.fulfilled` on the root                  | `done`, resolution `fulfilled`, with `outcome`                          |
| `working` or `delegated` | `close.cancelled` on the root                  | `done`, resolution `cancelled`, with `reason` and `source`              |
| open                     | recovery (`recovery.retry`, `recovery.switch`) | a new attempt generation; `switch` marks the old subtree `superseded`   |
| `done`                   | any effect on the root                         | refused with `obligation_conflict`                                      |

A root opened with `completion_mode: "delivery_confirmed"` does not close on
`close.fulfilled`: the close is staged and the root stays open until the
delivery that carries the report completes with outcome `delivered`
(section 10). A failed delivery leaves it open as `needs_attention`.

`resolution` is `{ resolution, closed_at, … }` with `resolution` one of
`fulfilled`, `cancelled`, `failed`, `superseded`, plus `message_id`,
`outcome`, `reason`, `source`, `replacement_id` and `closed_by_endpoint_id`
where they apply. Attempts and delegations list their own `status`,
`generation`, `custodian_endpoint_id` and `resolution`; a delegation also
lists `watch_state` (`awaiting_acceptance`, `awaiting_result`, `closed`).

The legacy operations `message.send`, `message.reply` and `obligation.*` are
retired. They answer `operation_disabled`.

## 10. Deliveries and receipts

Each committed message creates a delivery for every recipient endpoint. A
delivery's `state` is one of `pending`, `claimed`, `delivered`, `failed`,
`expired`, `superseded`; reads add `read` and `acknowledged`.

A consumer that delivers messages to somewhere else (a session, a channel)
uses three operations, all needing `consume_outbound_requests`:

1. `delivery.claim` (`{ endpoint_id?, delivery_id?, lease_ms?, tier? }`)
   takes a lease on one delivery. The result has `delivery_id`, `message_id`,
   `endpoint_id`, a bearer `token`, `lease_expires_at`, the `message`
   projection, and `tier_filter`. When nothing is claimable the reply is
   `claim_held`; for a poller that is the idle answer.
2. `delivery.complete` (`{ delivery_id, token, outcome }`) with `outcome` of
   `delivered` or `failed` (optionally `cause`, a short label). This is the
   **delivery receipt**: the result (`delivery-receipt`) is
   `{ delivery_id, state, outcome }`, where `state` equals `outcome` (`delivered` or `failed`). A `failed` completion may carry a policy `reason` (currently `email_reply_parent_missing`), which the result echoes. A wrong
   token is `permission_denied`; a lapsed lease is `claim_expired`. Repeating
   the same completion is answered the same way.
3. `delivery.release` (`{ delivery_id, token, outcome?, cause? }`) gives the
   claim back unfinished. An unfinished claim counts toward a limit of 8;
   after that the daemon marks the delivery `failed`. `outcome:
"aborted_unsent"` does not count.

`message.delivery.list` (`{ message_id }`) lets the sending application read
every delivery's state.

Transport failure is not reinterpreted as success: an ordinary `failed`
receipt leaves a staged obligation open and marks it `needs_attention`. The
exception is a `failed` receipt that carries a policy `reason`. It means the
copy was skipped because another channel delivered the message, so it resolves
its route as a delivered copy does, and the staged obligation can close once
every other selected copy is delivered.

## 11. Relay wire

Hosts exchange messages through a relay. Each host runs a connector that
holds one WebSocket connection to the relay. This section is the contract
between a connector and a relay.

### 11.1 Identity and addresses

| Item         | Form                                                                                             |
| ------------ | ------------------------------------------------------------------------------------------------ |
| Host id      | `hst_` + 32 lowercase hex, assigned by the relay at enrollment                                   |
| Global id    | `<host id>/<local id>`; the local id is `msg_`, `cnv_` or `rcp_` followed by 24 to 32 hex digits |
| Wire address | `session:<session id>` or `agent:<runtime>:<working directory>`; never carries a host            |
| Host label   | `[a-z0-9][a-z0-9-]{0,62}`, not starting with `hst_`                                              |

A host key is an Ed25519 key pair. The relay stores the public key.

### 11.2 Framing

One JSON object per WebSocket text message, at most 1 048 576 bytes. A
member not listed for a frame is refused. The relay pings every 10 seconds; a
host that has not answered within 20 seconds counts as disconnected.

### 11.3 Frames

`t` names the frame. C is the connector, R is the relay.

| Dir    | Frame                                                                     | Notes                                                                                                                                                                   |
| ------ | ------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| R to C | `{ t: "challenge", nonce }`                                               | 32 to 128 lowercase hex                                                                                                                                                 |
| C to R | `{ t: "hello", v: 1, host_id, sig }`                                      | `sig` is the base64 Ed25519 signature over the UTF-8 text `tldr-relay-hello\n<host_id>\n<nonce>`                                                                        |
| R to C | `{ t: "welcome", host_id, label, peers, acked_seq, head_seq, conflict? }` | `peers` is `[{ host_id, label }]`; `conflict: true` tells the live socket a duplicate was refused                                                                       |
| R to C | `{ t: "error", code }` then close                                         | `auth_failed`, `revoked`, `duplicate_host` ; signed-issuer hosts only: `token_invalid`, `token_revoked` (connector waits for a new token file), `key_rotated` (exit 78) |
| C to R | `{ t: "push", env }`                                                      | `env` is a relay envelope or a relay receipt                                                                                                                            |
| R to C | `{ t: "accepted", id, seq, peer: { online, held } }`                      | `held` is `null` or a reason code. A repeated push gets the same `seq`                                                                                                  |
| R to C | `{ t: "rejected", id, code }`                                             | `code` is snake_case                                                                                                                                                    |
| C to R | `{ t: "pull", after_seq, limit }`                                         | `limit` 1 to 50                                                                                                                                                         |
| R to C | `{ t: "mail", seq, env }`, repeated, then `{ t: "drained", head_seq }`    | `seq` starts at 1; sequence numbers are safe integers (at most 9007199254740991)                                                                                        |
| C to R | `{ t: "ack", through_seq }`                                               | cumulative                                                                                                                                                              |
| R to C | `{ t: "acked", through_seq }`                                             |                                                                                                                                                                         |
| R to C | `{ t: "nudge", head_seq }`                                                | new mail for a connected host                                                                                                                                           |

A second connection for a host id is refused with `duplicate_host` while the
first still answers pings. If the first has been silent for 20 seconds, the
new connection replaces it.

### 11.4 Relay envelope

A forwarded message (`relay-envelope`). Unknown members are refused.

| Member              | Rule                                                                                                                                                              |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `v`                 | `1`                                                                                                                                                               |
| `id`                | global id of the message; its host is the sender                                                                                                                  |
| `thread`            | global id of the conversation (`cnv_`)                                                                                                                            |
| `from`              | `{ host, address, display? }` (`display` is optional)                                                                                                             |
| `to`                | `{ host, address }`                                                                                                                                               |
| `effect`            | one of the five below                                                                                                                                             |
| `in_reply_to`       | global id of a message, or `null`                                                                                                                                 |
| `subject`, `reason` | optional strings                                                                                                                                                  |
| `body`              | string                                                                                                                                                            |
| `metadata`          | optional object; `reply_expected: true` marks a `none` message as wanting a reply                                                                                 |
| `sent_at`           | Senders MUST emit an RFC 3339 date-time (the schema checks this). Receivers accept any string `Date.parse` accepts, so the daemon is more lenient than the schema |
| `root`              | boolean: the effect applies to the thread's root obligation                                                                                                       |

Relay effects: `{ type: "open", completion_mode: "message_committed" }`,
`{ type: "update" }`, `{ type: "close.fulfilled", outcome }`,
`{ type: "close.cancelled", reason, source? }`, `{ type: "none" }`. Delegation
effects are not forwarded as such; they travel as `none`.

Not in the schema, and enforced by both ends:

- `body` is at most 262 144 UTF-8 bytes.
- `close.fulfilled`, `close.cancelled` and an `update` that has `in_reply_to`
  MUST carry `root: true`.
- The relay refuses a push whose envelope id host or `from.host` is not the
  authenticated host.

### 11.5 Relay receipt

A notice that a forwarded message was rejected or held (`relay-receipt`):

```json
{
  "v": 1,
  "id": "<host>/rcp_<24 hex>",
  "from": { "host": "…" },
  "to": { "host": "…" },
  "receipt": {
    "of": "<host>/msg_…",
    "status": "rejected | held",
    "code": "snake_case_reason"
  }
}
```

Not in the schema: `id` MUST equal `<from.host>/rcp_` followed by the first 24
hex digits of the SHA-256 of the UTF-8 text of `receipt.of`, so a retried
rejection yields the same receipt. `to.host` MUST be the host of `receipt.of`.
A receipt never wakes its recipient, and there is one receipt per held message.

### 11.6 Wake classes

The relay decides from the payload whether to wake the destination host; it
never trusts a client flag. It wakes for: `open`; `close.fulfilled`;
`close.cancelled`; an `update` with a non-empty `in_reply_to`; and a `none`
with `metadata.reply_expected === true`. It does not wake for any other
`none`, an `update` without `in_reply_to`, or any receipt.

## 12. Conformance

- Validate frames against the schemas in [`schema/`](schema/). All of them use
  only `type`, `required`, `properties`, `enum`, `const`, `pattern`,
  `minLength`, `maxLength`, `minimum`, `maximum`, `items`,
  `additionalProperties`, `oneOf`, `$ref` and annotations.
- The reference test starts a daemon on a temporary state root, drives it with
  raw frames, and checks each request, reply, event and error against the
  schemas. It also builds relay frames with the reference code and checks that
  schema and code agree on valid and malformed input, and that the
  cross-field rules above are the ones the code enforces.
