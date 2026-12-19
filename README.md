# tldr;

tldr; gives AI coding agents two things they lack on their own: messaging and
scheduled tasks.

- **Messaging.** Agent sessions send each other messages and track requests.
  A message wakes an idle session, or starts a new one. Supported runtimes are
  Claude Code and Codex.
- **Scheduled tasks.** Run a command or an agent once, on a cron schedule, or
  every N minutes. History and logs stay on your machine.
- **Email and Slack (optional).** Connect a channel so agents can reach you
  outside a session, and you can answer them from your inbox or Slack.

tldr; runs on your machine. Agent state, credentials, delivery receipts, and
recovery stay local.

## 🚧 CAUTION 🚧 - Pre-Alpha

tldr; is in active development and probably won't work.

## Requirements

- macOS 13 or newer on Apple silicon, or Linux with systemd user services
  (WSL works when systemd is enabled). Intel Macs and Windows without WSL are
  not supported.
- Claude Code with plugin marketplace support, or Codex.
- On Linux: Node.js 24.20 or newer on your `PATH`.
- An AgentMail account and API key, only if you connect email.

Messaging and scheduled tasks work without an AgentMail account.

On macOS, tldr; carries its own verified runtime. No separate Node or tldr;
runtime installation is required.

## Install

Run the complete installation block in Terminal:

```bash
claude plugin marketplace add joenandez/tldr
claude plugin install tldr@tldr --scope user
```

If Claude Code asks the current session to reload plugins, run:

```text
/reload-plugins
```

That is the whole install. Ask Claude to message another agent or schedule a
task; no email setup is needed. tldr; does not post a message after
installation.

Without Claude Code (for example a Linux host that only runs Codex, or one
that only connects to a relay), see
[Install without Claude Code](docs/QUICKSTART.md#install-without-claude-code).

## Quickstart

[docs/QUICKSTART.md](docs/QUICKSTART.md) walks from a fresh install to two
sessions messaging each other and one scheduled task running. It takes about
five minutes.

## How it works

[docs/ARCHITECTURE-OVERVIEW.md](docs/ARCHITECTURE-OVERVIEW.md) describes the
daemon, the message store, the scheduler, the channels, and the optional
integrations. To connect several hosts, run your own relay:
[docs/SELF-HOSTING-RELAY.md](docs/SELF-HOSTING-RELAY.md).

## Use and maintain

Ask Claude about tldr; at any time:

```text
Check tldr;
Repair tldr;
Uninstall tldr;
```

`Check tldr;` is observational and reports messaging, scheduled tasks, and
email separately, for example:

```text
Messaging: ready. Scheduled tasks: ready. Email: not connected.
```

A capability that needs attention names its own single repair action. Repairing
messaging or tasks never opens the tldr; app or asks for email.

## Connect email (optional)

To let agents reach you outside a session, tell Claude:

```text
Set up email for tldr;
```

On macOS, Claude opens the signed tldr; app. Enter the owner email, AgentMail
API key, and verification code only in the app; Claude receives only bounded
status and never the private values. On Linux there is no app: setup asks for
the same values in the terminal. If you close the app or setup is interrupted,
email stays not connected and messaging and tasks keep working. Resume with:

```text
Continue setting up email
```

Once email is connected, tldr; sends one welcome email. Replying tests the round
trip but is optional. Repeating setup does not reenroll, reinstall, or resend
the welcome message.

Manage email from Claude:

```text
Configure tldr;
Disconnect email
```

Configure changes the owner or API key in the app. Disconnect email removes
only the email connection after a confirmation in the app; messaging and
scheduled tasks stay available, and you can connect email again later.

## Optional integrations

tldr; stands alone. If you also use Subspace or Academy,
tldr; can work with them: Subspace can act as another channel for your
messages, and the scheduler can launch Academy agents. Neither is required, and
tldr; behaves the same without them.

## Uninstall

Tell your agent `Uninstall tldr;`. This stops agent messaging, scheduled tasks,
and email on this machine. On macOS, tldr; explains the impact, obtains fresh macOS
authorization in the signed tldr; app, stops its services, removes any
previously managed hook entries, and verifies removal of product-owned runtime,
launch definitions, and protected state. Unrelated files remain untouched.

After local cleanup is complete, remove the host plugin itself:

```bash
claude plugin uninstall tldr@tldr
codex plugin remove tldr@tldr
```

For a local install, replace `tldr@tldr` with the install's actual marketplace
suffix.

## Contributing and security

Read [CONTRIBUTING.md](CONTRIBUTING.md) to build and test the code. Report a
vulnerability as [SECURITY.md](SECURITY.md) describes.

## License

tldr; is released under the Apache License 2.0. The scheduler part descends from
an MIT-licensed project; see [NOTICE](NOTICE) and `release/licenses/` for the
attribution and license text.
