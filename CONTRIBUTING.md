# Contributing

Thanks for helping with tldr;. This page says how the code is laid out, how to
run it from a checkout, and what a good change looks like.

## Ways to help

- Report a bug or ask a question in a GitHub issue. Say what you ran, what you
  expected, and what happened. Include the output of
  `tldr-agents messaging doctor` and `tldr-agents status --json`.
- Fix a bug or improve the docs in a pull request. For anything bigger than a
  small fix, open an issue first so we can agree on the approach.
- Report a security problem privately. Do not open an issue: see
  [SECURITY.md](SECURITY.md).

tldr; is pre-alpha. Expect rough edges and changes without notice.

## Layout

| Path          | What it holds                                                   |
| ------------- | --------------------------------------------------------------- |
| `bin/`        | `tldr-agents`, the single front door                            |
| `libexec/`    | Component launchers that the front door calls                   |
| `src/`        | Install, status, repair, email and Slack setup                  |
| `messaging/`  | Tightbeam: the messaging daemon, store, CLI and runtimes        |
| `scheduling/` | Helm: the scheduler daemon, jobs, runs and provider adapters    |
| `skills/`     | The skills Claude Code and Codex load (setup, messaging, tasks) |
| `release/`    | Release manifest, license texts and runtime payloads            |

[docs/ARCHITECTURE-OVERVIEW.md](docs/ARCHITECTURE-OVERVIEW.md) explains how the
parts fit together.

## Run it from a checkout

You need Node.js 24.20 or newer. Point `HOME` at a scratch directory for each
command, so your real tldr; state stays untouched:

```bash
git clone <this repository>
cd <checkout>
npm ci
HOME="$(mktemp -d)" ./bin/tldr-agents --help
HOME="$(mktemp -d)" ./bin/tldr-agents status --json
HOME="$(mktemp -d)" ./bin/tldr-agents messaging doctor
```

`status` and `doctor` report what is not set up in an empty home. That is
expected. `tldr-agents <area> --help` and `tldr-agents <area> <verb> --help`
describe every command.

## Making a change

- The code is ES modules (`.mjs`) on Node.js. Follow the style of the file you
  edit. Do not reformat code you did not change.
- Do not add a dependency for a few lines of code. Ask first.
- CLI output is a contract. Agents read it. Do not rename a command, a flag, a
  JSON field, or an error code without discussing it.
- Never log or print a secret. Credentials come from a file or the
  environment, never from command arguments.
- Log at boundaries (a request, a job, a delivery), not in hot loops. Use
  structured fields.
- Keep a change small and focused. Explain why in the pull request.

## Testing your change

This repository does not include the test suite. Check your change by running
the commands it affects from a checkout with a scratch home, as above. In the
pull request, list the commands you ran and what you saw. Maintainers run the
full suite before they merge.

## License

By submitting a change you agree to license it under the Apache License 2.0,
the license of this project. The scheduler descends from an MIT-licensed
project; see [NOTICE](NOTICE).
