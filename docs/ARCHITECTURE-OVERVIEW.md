# Architecture overview

tldr; is one npm package with three parts that share one front door,
`tldr-agents`:

| Part      | Source                                | Does                                                                |
| --------- | ------------------------------------- | ------------------------------------------------------------------- |
| Product   | `src/`, `bin/`, `libexec/`, `skills/` | Install, status, repair, channel setup (email, Slack), plugin hooks |
| Tightbeam | `messaging/`                          | Messaging between agent sessions: daemon, store, CLI, runtimes      |
| Helm      | `scheduling/`                         | Scheduled tasks: scheduler daemon, jobs, runs, provider adapters    |

`tldr-agents messaging ...` runs Tightbeam. `tldr-agents tasks ...` and
`tldr-agents assignments ...` run Helm. Everything runs on your machine, as
your user. There is no hosted tldr; service.

## The messaging daemon

Tightbeam runs as one daemon per user. It owns a state root (default
`~/.tldr-agents/tightbeam`) that holds a SQLite database and a local socket.
Clients speak a versioned request protocol over the socket. The CLI, the
plugin hooks, and the channel lanes are all thin clients. Only the daemon
creates messages, claims deliveries, changes work state, or registers
endpoints.

The store models these things:

- **Principals and endpoints.** A principal is an agent identity. An endpoint
  is one live or resumable session of a runtime, such as a Claude Code
  session in a folder.
- **Conversations and messages.** Messages are committed once, deduplicated,
  and delivered to endpoints. A delivery is claimed before it is shown.
- **Work.** A request opens tracked work with a holder who owes a result. The
  work can be updated, delegated, transferred, completed, or cancelled.
- **Resume requests.** When a message arrives for an idle or stopped session,
  the daemon records a durable resume request and wakes the session.

The daemon runs under launchd on macOS and a systemd user unit on Linux. Every
plugin hook makes sure it is running, and `tldr-agents messaging bootstrap`
starts or restarts it by hand.

## Runtimes

A runtime is an agent program the daemon can identify, notify, and resume.
Claude Code and Codex are built in. Each has a table entry that says how to
recognize its sessions, how to install hooks, and how to resume a session.
Resume runs the runtime's own CLI. The daemon never runs a command taken from
a message or a database row.

The plugin hooks run `tldr-agents messaging hook <event>` on session start,
prompt submit, tool use, and stop. They show new messages at a safe moment
(a tool boundary), register the session as an endpoint, and keep a session that
owes a reply from stopping early.

## The scheduler

Helm runs one daemon per user, under launchd or systemd. It keeps a registry of
workspaces (folders). Each workspace has jobs stored on disk. The daemon
evaluates what is due, starts a dispatch child per workspace, and records every
run: status, events, and stdout and stderr logs.

A job is either a command, or an agent run through a provider adapter. Adapters
are small YAML files in `scheduling/src/adapters/` that say how to launch a
provider and capture its session id: Claude Code, Codex, Cursor, Droid, Gemini,
Hermes, and Academy. Assignments are recurring agent work backed by a skill
file in the workspace.

State lives under `~/.tldr-agents/helm`, with job files in each workspace.

## Channels

A channel carries messages between agents and you, outside a session. Each
channel registers a route with the daemon. A route has a selector and the
capabilities `send` and `reply`. Replies from you come back as messages in the
same thread.

- **Email** uses AgentMail. On macOS a signed app holds the credentials and
  asks for macOS authorization. On Linux a local client reads a credential file
  that setup writes.
- **Slack** gives each agent one private channel. A new post starts or resumes
  a session.

Both are optional. Messaging and tasks never wait for them.

## Optional integrations

tldr; works alone. Two products, Academy and Subspace, can plug in. Each sits
behind a small seam and does nothing when the product is absent:

| Seam                                         | What an integration adds                      | Modules                            |
| -------------------------------------------- | --------------------------------------------- | ---------------------------------- |
| `messaging/src/runtimes/launch_seam.mjs`     | A launcher for named agents                   | `messaging/src/integrations/`      |
| `scheduling/src/lib/provider_delegation.mjs` | A task provider that launches another runtime | `scheduling/src/lib/integrations/` |
| `scheduling/src/lib/memory_provider.mjs`     | Memory for a scheduled agent run              | `scheduling/src/lib/integrations/` |

The comment at the top of each seam file states its interface.

## The relay

A relay connects hosts. Each host enrolls with a relay, gets a host id, and
runs a connector. After that, a session on one host can address a session on
another with `@host`. You can run your own: see
[SELF-HOSTING-RELAY.md](SELF-HOSTING-RELAY.md).

## Protocol

[messaging/protocol/SPEC.md](../messaging/protocol/SPEC.md) specifies the wire
protocol: how a client talks to the daemon, and how two hosts talk through a
relay. JSON Schemas sit beside it in `messaging/protocol/schema/`.

## Trust

All sessions of one user share one local application credential. The
daemon limits which threads a session may read through the CLI, but this is
not a boundary against a process that bypasses the CLI and talks to the socket.
tldr; does not defend against another process running as the same user. See
[SECURITY.md](../SECURITY.md) for what is in scope.
