# Security Policy

## Supported versions

tldr; is pre-1.0. We fix security problems in the latest release only. Older
releases are not patched.

| Version        | Supported |
| -------------- | --------- |
| Latest release | Yes       |
| Older releases | No        |

Run `tldr-agents version` to see which release you have.

## Reporting a vulnerability

**Do not open a public issue for a security problem.**

Use GitHub private vulnerability reporting on this repository: open the
**Security** tab, choose **Report a vulnerability**, and fill in the form. If
you cannot use that route, open a public issue titled `tldr; security: please
contact me` with no details, and a maintainer will arrange a private channel.

If you report by any other channel, start the subject line with
`tldr; security:` followed by a short description.

Please include:

- What the problem is and what an attacker gains.
- Steps to reproduce it, or a proof of concept.
- The affected version (`tldr-agents version`) and your operating system.
- Any fix you suggest.

You should get an acknowledgement within 5 business days. We will work with you
on a fix and a disclosure date, and we will credit you if you want that.

## Threat model

tldr; is a local, single-user tool. It runs as you, on your machine, and has no
server of its own. By design it:

- Runs commands and agent sessions that you schedule or that a message starts
  in a folder you chose, with your permissions.
- Keeps messages, jobs, run history, and logs in files and a database under
  your home directory.
- Runs a messaging daemon and a scheduler daemon for your user, through launchd
  or systemd.
- Holds email and Slack credentials locally, if you connect those channels.

Out of scope:

- A process that already runs as your user. It can read your files and talk to
  the local socket.
- Isolation between users on one machine.
- Sandboxing of the commands and agents you schedule.

In scope:

- A message, job, or CLI input that makes tldr; run a command, read or write a
  path, or pass an argument you did not choose (injection and path traversal).
- A way for one session or user to read another's threads or impersonate it
  through the CLI or the socket protocol.
- Leaking a secret to a log, a notification, an error message, or a command
  line.
- State corruption that survives a restart.
- Privilege escalation beyond your own user.
