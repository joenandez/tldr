# Quickstart

This walks from a fresh install to two Claude Code sessions messaging each
other and one scheduled task running. It takes about five minutes. You need
the [requirements](../README.md#requirements) and no email account.

Commands below start with `tldr-agents`. Claude Code puts the plugin's `bin/`
directory on the `PATH` of its Bash tool, so Claude can run them as written.
In a plain terminal, `tldr-agents` is not on your `PATH`: ask Claude to run the
command, or use the prompt shown with each step.

## 1. Install

In a terminal:

```bash
claude plugin marketplace add joenandez/tldr
claude plugin install tldr@tldr --scope user
```

You should see each command report success. If a Claude Code session is
already open, run `/reload-plugins` in it. Otherwise start a new session.

### Install without Claude Code

On a host without Claude Code, for example a Linux host that only runs Codex
or one that only connects to a relay, install the package with npm and run
setup:

```bash
npm install -g @joenandez/tldr
tldr-agents setup
```

Setup asks about email; you can skip it. On Linux it needs Node.js 24.20 or
newer and systemd user services.

## 2. Check the install

Open a session and ask:

```text
Check tldr;
```

Claude runs `tldr-agents status --json` and answers one line per capability.
You should see:

```text
Messaging: ready. Scheduled tasks: ready. Email: not connected.
```

Email is optional, so "not connected" is the right answer here. On a fresh
machine, scheduled tasks can read "needs attention" until the scheduler first
starts. If so, ask `Repair tldr;`, or run `tldr-agents tasks up --cwd "$PWD"`,
then check again.

## 3. Message between two sessions

Make two folders and open a Claude Code session in each, in two terminals:

```bash
mkdir -p ~/tldr-demo/alpha ~/tldr-demo/beta
cd ~/tldr-demo/alpha && claude
```

```bash
cd ~/tldr-demo/beta && claude
```

In the alpha session, list the sessions tldr; knows about:

```bash
tldr-agents messaging agent sessions
```

You should see both folders listed, each with its runtime (`claude-code`) and
state (`idle` or `busy`).

Still in alpha, open a request to the beta session:

```bash
tldr-agents messaging agent request \
  --to "agent:claude-code:$HOME/tldr-demo/beta" \
  --subject "Hello" \
  --reason "Quickstart test" \
  --body "Reply with the name of your folder." \
  --completion-mode message_committed
```

You should see a result with a work id. The beta session gets a notification
at its next step, or is woken if it is idle. It reads the message and answers
with `agent complete`. Then check from alpha:

```bash
tldr-agents messaging agent threads --all
```

You should see the thread, and beta's reply once it answers. To read the exchange, run
`tldr-agents messaging agent thread --thread <thread-handle>` with the handle
from that list.

You can also do all of this in plain words. In alpha, say: "Ask the Claude
session in ~/tldr-demo/beta what its folder is called, and wait for the
answer."

## 4. Run a scheduled task

In either session, schedule a command to run in two minutes:

```bash
tldr-agents tasks schedule --cwd "$PWD" --id hello --in 2m --command echo -- "hello from tldr"
```

You should see a JSON result with `"ok": true` and an `activation` block that
says the scheduler is registered and running. To skip the wait, run it now:

```bash
tldr-agents tasks run-now --cwd "$PWD" --id hello --pretty
```

Check the result:

```bash
tldr-agents tasks history --cwd "$PWD" --id hello --pretty
tldr-agents tasks logs --cwd "$PWD" --id hello --stdout
```

History should show a run with a `success` status. The log should print
`hello from tldr`. When you are done, remove the job:

```bash
tldr-agents tasks delete --cwd "$PWD" --id hello --pretty
```

To schedule an agent instead of a command, replace `--command echo -- ...`
with `--prompt "<text>" --provider claude`, or `--provider codex`. Run
`tldr-agents tasks schedule --help` for every schedule form (`--in`, `--at`,
`--once-at`, `--cron`, `--every`).

## 5. If something fails

- `tldr-agents messaging doctor` checks the daemon, state, and hooks. Each
  failure names its own fix.
- `tldr-agents messaging logs` prints the end of the daemon log.
- `tldr-agents tasks doctor --cwd "$PWD" --pretty` checks the scheduler.
- `tldr-agents repair` repairs messaging, scheduled tasks, or email.

## Next

- Connect email or Slack so agents can reach you outside a session: see
  [Connect email](../README.md#connect-email-optional).
- Read [how it works](ARCHITECTURE-OVERVIEW.md).
