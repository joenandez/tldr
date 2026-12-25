# Quickstart

<!-- The vm: comments are read by scripts/ci/quickstart-vm.mjs, which runs this guide on a clean VM. Readers see nothing. -->
<!-- The session in the quickstart runs in the alpha folder, so "$PWD" is that folder. -->
<!-- vm:sub-all "$PWD" => "${HOME}/tldr-demo/alpha" -->

This walks from a fresh install to two Claude Code sessions messaging each
other and one scheduled task running. It takes about five minutes. You need
the [requirements](../README.md#requirements) and no email account.

Commands below start with `tldr-agents`. Claude Code puts the plugin's `bin/`
directory on the `PATH` of its Bash tool, so Claude can run them as written.
In a plain terminal, `tldr-agents` is not on your `PATH`: ask Claude to run the
command, or use the prompt shown with each step.

## 1. Install

In a terminal:

<!-- vm:step plugin-install mode=skip reason="needs Claude Code, which the VM does not have" -->

```bash
claude plugin marketplace add joenandez/tldr
claude plugin install tldr@tldr --scope user
```

You should see each command report success. If a Claude Code session is
already open, run `/reload-plugins` in it. Otherwise start a new session.

### Install without Claude Code

On Linux, use Node.js 24.20 or newer and systemd user services.

If Node.js is installed system-wide and you cannot write to npm’s global
directory, set a user-owned install location first. This also fixes an
`EACCES` error during installation. Add the export line to your shell
profile so new sessions can find the command.

<!-- vm:step npm-prefix -->

```bash
npm config set prefix ~/.local
export PATH="$HOME/.local/bin:$PATH"
```

Install the package and run setup. You can skip email when prompted.

<!-- vm:sub @joenandez/tldr => $TARBALL -->
<!-- vm:sub tldr-agents setup => printf '\n' | tldr-agents setup -->
<!-- vm:step install -->

```bash
npm install -g @joenandez/tldr
tldr-agents setup
```

## 2. Check the install

Open a session and ask:

<!-- vm:step check-prompt mode=skip reason="a prompt to Claude: the command it runs is the next step" -->

```text
Check tldr;
```

Claude runs `tldr-agents status --json` and answers one line per capability.
You should see:

<!-- vm:run status retry=30 => tldr-agents status --json -->
<!-- vm:expect -->

```text
Messaging: ready. Scheduled tasks: ready. Email: not connected.
```

Email is optional, so "not connected" is the right answer here. On a fresh
machine, scheduled tasks can read "needs attention" until the scheduler first
starts. If so, ask `Repair tldr;`, or run `tldr-agents tasks up --cwd "$PWD"`,
then check again.

## 3. Message between two sessions

Make two folders and open a Claude Code session in each, in two terminals:

<!-- vm:sub && claude => && pwd -->
<!-- vm:step demo-folders -->

```bash
mkdir -p ~/tldr-demo/alpha ~/tldr-demo/beta
cd ~/tldr-demo/alpha && claude
```

<!-- vm:step beta-session mode=skip reason="needs Claude Code, which the VM does not have" -->

```bash
cd ~/tldr-demo/beta && claude
```

In the alpha session, list the sessions tldr; knows about:

<!-- vm:step sessions-list mode=skip reason="lists the two Claude Code sessions, which the VM does not have" -->

```bash
tldr-agents messaging agent sessions
```

You should see both folders listed, each with its runtime (`claude-code`) and
state (`idle` or `busy`).

Still in alpha, open a request to the beta session:

<!-- vm:step agent-request mode=skip reason="needs the beta Claude Code session to read the request" -->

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

<!-- vm:step agent-threads mode=skip reason="needs the answer of the beta Claude Code session" -->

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

<!-- vm:step tasks-schedule -->

```bash
tldr-agents tasks schedule --cwd "$PWD" --id hello --in 2m --command echo -- "hello from tldr"
```

You should see a JSON result with `"ok": true` and an `activation` block that
says the scheduler is registered and running. To skip the wait, run it now:

<!-- vm:step tasks-run-now -->

```bash
tldr-agents tasks run-now --cwd "$PWD" --id hello --pretty
```

Check the result:

<!-- vm:step tasks-result retry=20 -->

```bash
tldr-agents tasks history --cwd "$PWD" --id hello --pretty
tldr-agents tasks logs --cwd "$PWD" --id hello --stdout
```

History should show a run with a `success` status. The log should print
`hello from tldr`. When you are done, remove the job:

<!-- vm:step tasks-delete -->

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

<!-- vm:run messaging-doctor => tldr-agents messaging doctor || test $? -le 1 -->
<!-- vm:run messaging-logs => tldr-agents messaging logs -->
<!-- vm:run tasks-doctor => tldr-agents tasks doctor --cwd "$PWD" --pretty -->

## Next

- Connect email or Slack so agents can reach you outside a session: see
  [Connect email](../README.md#connect-email-optional).
- Read [how it works](ARCHITECTURE-OVERVIEW.md).
