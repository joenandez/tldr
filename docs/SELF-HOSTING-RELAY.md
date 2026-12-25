# Self-hosting the tldr; relay

<!-- The vm: comments are read by scripts/ci/relay-guide-vm.mjs, which runs this guide on a clean VM. Readers see nothing. -->
<!-- vm:sub-all https://github.com/joenandez/tldr.git => $REPO_URL -->
<!-- vm:sub-all https://relay.example.com => $RELAY_URL -->
<!-- vm:sub-all <time> => $BACKUP_TIME -->
<!-- vm:sub-all laptop => $LABEL -->

This guide takes you from an empty Linux server to a running relay with TLS,
two enrolled hosts, one revoked host, and a tested backup and restore. Follow
the steps in order.

Replace `relay.example.com` with your own DNS name. Run commands as a normal
user with `sudo`, unless a step says otherwise.

## 1. What the relay is

The relay is one Node process with one SQLite file. It forwards mail between
the hosts you enroll. Each host runs the tldr; connector, which keeps one
outbound WebSocket to the relay. Hosts never connect to each other.

The relay does these things:

- Enrolls a host when it presents a single-use token and a public key.
- Checks each connection with an Ed25519 signature over a fresh challenge.
- Queues mail for each host until the host acknowledges it.
- Optionally calls a hook you provide to wake an offline host.

The relay is not these things:

- It is not a multi-tenant service. Enroll only machines you trust with each
  other. Every enrolled host can send mail to every other host.
- It does not encrypt messages end to end. The relay reads every message it
  forwards, and it keeps each message in its SQLite file until the receiving
  host acknowledges it. Protect the file and the machine.
- It does not terminate TLS. Put a reverse proxy in front (section 4).
- It does not scale out. Run one process per SQLite file.

What the relay stores, all in the SQLite file you pass with `--db`:

- Enrolled hosts: id, label, public key, last connect time, revoke time.
- Enrollment tokens, as SHA-256 hashes only.
- Mail: each unacknowledged message in full. An acknowledged message loses
  its body at once, and its row is deleted after 24 hours.
- Wake bookkeeping for the optional hook.

The relay has no private key and no admin password. Admin commands work on the
SQLite file itself, so file access is the admin right.

## 2. Requirements

- Node 24.20 or newer (the `engines` field of this repository). The relay does
  not check the version itself. On an older Node it fails on import.
- Linux with systemd for the service steps. The relay itself also ran on macOS
  during testing.
- `git`, `npm` and `curl`.
- Node installed where every user can run it, such as `/usr/bin` or
  `/usr/local/bin`. A Node under one user's home directory (for example from
  nvm) does not work with the service user or with `sudo -u`.
- A DNS name that points to the server.
- Public ports 80 and 443 for the reverse proxy.
- Port 8787 on `127.0.0.1` for the relay. Never expose this port publicly.
  The relay speaks plain HTTP and WebSocket, and it trusts the client address
  header from a loopback connection only.

Check Node:

<!-- vm:step node-version -->

```sh
node --version
```

Expected: `v24.20.0` or higher.

## 3. Install and run

### 3.1 Install the code

The relay needs the repository layout (`relay/` and `messaging/`) and the `ws`
package, which is a runtime dependency of the package. `npm ci --omit=dev`
installs it and skips the development tools. The tarball that `npm pack` builds
carries `relay/` too, and `npm install --omit=dev` on the unpacked tarball runs
the relay the same way. This guide uses the clone.

<!-- vm:step install -->

```sh
sudo git clone --depth 1 https://github.com/joenandez/tldr.git /opt/tldr
cd /opt/tldr
sudo npm ci --omit=dev --ignore-scripts
sudo ln -s /opt/tldr/relay/bin/tldr-relay /usr/local/bin/tldr-relay
```

The relay has no `--help` flag. A wrong command prints one JSON error line on
stderr and exits with code 2 for usage errors. These are all the commands:

| Command                          | Flags                                                                                                                                                         | What it does                                                                                                                                       |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tldr-relay serve`               | `--db <file>` (required), `--listen <host:port>` (default `127.0.0.1:8787`), `--waker <executable>`, `--client-ip-header <name>` (default `cf-connecting-ip`) | Runs the relay. Creates the SQLite file if it is missing.                                                                                          |
| `tldr-relay token create`        | `--db <file>`, `--label <name>`, `--out <file>` (all required), `--replaces <host>`                                                                           | Writes a single-use enrollment token to `--out`, mode 0600. The token is valid for 1 hour. With `--replaces`, enrolling with it retires that host. |
| `tldr-relay hosts list`          | `--db <file>`                                                                                                                                                 | Prints one tab-separated row per host.                                                                                                             |
| `tldr-relay hosts revoke <host>` | `--db <file>`                                                                                                                                                 | Revokes a host and fails its queued mail back to the senders. `<host>` is a label or a host id.                                                    |
| `tldr-relay hosts wake <host>`   | `--db <file>`                                                                                                                                                 | Asks the running relay to call the wake hook for a host. Only useful with `--waker`.                                                               |

A label uses lowercase letters, digits and hyphens. It starts with a letter or
digit, has at most 63 characters, and does not start with `hst_`.

### 3.2 Try it as one process

Run the relay in the foreground:

<!-- vm:step relay-foreground mode=bg -->

```sh
mkdir -m 700 "$HOME/relay-try"
tldr-relay serve --db "$HOME/relay-try/relay.db" --listen 127.0.0.1:8787
```

Expected on stderr, one JSON line per event:

<!-- vm:expect -->

```text
{"ts":"...","level":"info","event":"relay_purge","purged":0}
{"ts":"...","level":"info","event":"relay_listening","host":"127.0.0.1","port":8787,"waker":false,"durable":false}
```

In a second terminal:

<!-- vm:step relay-foreground-health -->

```sh
curl -sS http://127.0.0.1:8787/healthz
```

Expected: `{"ok":true}`.

Stop the relay with Ctrl-C. It logs `relay_stopping` and exits with code 0.
Then remove the test data:

<!-- vm:step relay-foreground-cleanup -->

```sh
rm -r "$HOME/relay-try"
```

### 3.3 Run it as a systemd service

Create a service user. Do not give it a login shell.

<!-- vm:step service-user -->

```sh
sudo useradd --system --home-dir /var/lib/tldr-relay --shell /usr/sbin/nologin tldr-relay
command -v node
```

The unit below uses `/usr/bin/node`. If `command -v node` prints another path,
edit `ExecStart` to match.

Write the unit file:

<!-- vm:step service-unit -->

```sh
sudo tee /etc/systemd/system/tldr-relay.service >/dev/null <<'EOF'
[Unit]
Description=tldr relay
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=tldr-relay
Group=tldr-relay
ExecStart=/usr/bin/node /opt/tldr/relay/bin/tldr-relay serve --db /var/lib/tldr-relay/relay.db --listen 127.0.0.1:8787 --client-ip-header x-forwarded-for
Restart=on-failure
RestartSec=3
TimeoutStopSec=15
StateDirectory=tldr-relay
StateDirectoryMode=0700
UMask=0077
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF
```

Notes on the unit:

- `StateDirectory` creates `/var/lib/tldr-relay` with mode 0700, owned by the
  service user. This is the only writable path.
- `UMask=0077` keeps the SQLite file private. SQLite otherwise creates it
  readable by every user.
- `--client-ip-header x-forwarded-for` matches the Caddy setup in section 4.
  The relay uses this header to cap unauthenticated sockets per client. It
  believes the header only on a loopback connection.

Start it:

<!-- vm:step service-start -->

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now tldr-relay
systemctl is-active tldr-relay
curl -sS --retry 5 --retry-connrefused http://127.0.0.1:8787/healthz
```

Expected: `active`, then `{"ok":true}`.

Read the log:

<!-- vm:step service-log -->

```sh
journalctl -u tldr-relay -n 20 --no-pager
```

Expected: a `relay_listening` line.

From now on, run every `tldr-relay` admin command as the service user, so the
SQLite files keep the right owner:

<!-- vm:step service-hosts-empty -->

```sh
sudo -u tldr-relay tldr-relay hosts list --db /var/lib/tldr-relay/relay.db
```

Expected: one header line and no rows:

<!-- vm:expect -->

```text
host_id	label	created_at	last_seen_at	revoked_at	conflict_at	conflict_reason	wake_state	wake_reason	pending	quarantined
```

## 4. TLS in front

Hosts enroll and connect over `https` and `wss`. A host refuses plain `http`
unless the relay is on loopback. Use Caddy, which gets and renews a
certificate by itself and proxies WebSocket upgrades without extra settings.

1. Point the DNS name `relay.example.com` at the server.
2. Open ports 80 and 443 in your firewall. Leave 8787 closed.
3. Install Caddy 2 (see https://caddyserver.com/docs/install).
4. Replace `/etc/caddy/Caddyfile` with:

<!-- vm:step caddyfile mode=validate -->

```caddyfile
relay.example.com {
	reverse_proxy 127.0.0.1:8787
}
```

5. Reload Caddy:

<!-- vm:step caddy-reload mode=skip reason="no public DNS: the TLS proxy is config-validated only" -->

```sh
sudo systemctl reload caddy
```

Caddy adds the real client address to `X-Forwarded-For`. The relay reads the
right-most entry of that header, which is the one Caddy added. If you use
another proxy, set `--client-ip-header` to the header your proxy sets. If the
header is missing, the relay still works, but it cannot cap sockets per
client. Only its global ceiling of 1,024 sockets that have not said hello
applies.

The connection uses `/v0/ws` for WebSocket and `/v0/enroll` and `/healthz` for
HTTP. The relay pings each socket every 10 seconds, so proxy idle timeouts do
not matter.

Check TLS and the WebSocket upgrade:

<!-- vm:step tls-check -->

```sh
curl -sS https://relay.example.com/healthz
curl -sS -i -m 3 -N \
  -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
  -H 'Sec-WebSocket-Version: 13' -H "Sec-WebSocket-Key: $(head -c 16 /dev/urandom | base64)" \
  https://relay.example.com/v0/ws | head -4
```

Expected: `{"ok":true}`, then `HTTP/1.1 101 Switching Protocols` with
`Upgrade: websocket`. The relay's first frame is a `challenge` object, which
`curl` prints after the headers. The second `curl` then reports a timeout after
3 seconds. That is expected, because the socket stays open.

Confirm the relay is not public. From another machine this must fail to
connect:

<!-- vm:sub relay.example.com => $PRIMARY_IP -->
<!-- vm:step not-public mode=fail -->

```sh
curl -sS -m 5 http://relay.example.com:8787/healthz
```

## 5. Enroll hosts

Enrollment has two sides. The operator mints a token on the relay machine. The
host redeems it. A token works once and expires after 1 hour. The relay stores
only its hash.

Install tldr; on each host first. The README has the install steps, and
`docs/QUICKSTART.md` walks through a first session. This guide needs only the
package: `npm install -g @joenandez/tldr` puts `tldr-agents` on the path, and no
Claude Code is needed for the steps below. Run it from that install, not from a
git clone: the scheduler refuses to change its service from a source checkout.

Each host must already run tldr; with its messaging daemon and its scheduler
state set up. `tldr-agents setup` does both. On a host that uses messaging
without email, run these two commands as the host user instead. The second
one writes the scheduler's desired state: without it, `tasks service update`
in 5.3 stops with `desired_state_missing`. If the enroll command says
`not_bootstrapped`, the first command has not run on that host.

<!-- vm:step host-prereq each=prep as=host -->

```sh
tldr-agents messaging bootstrap
tldr-agents tasks desired-state set --mode live
```

### 5.1 Operator: mint a token

Mint one token for each host, with the label that host will use:

<!-- vm:step token-mint each=enroll -->

```sh
sudo -u tldr-relay mkdir -p -m 700 /var/lib/tldr-relay/tokens
sudo -u tldr-relay tldr-relay token create \
  --db /var/lib/tldr-relay/relay.db --label laptop \
  --out /var/lib/tldr-relay/tokens/laptop.token
```

Expected:

<!-- vm:expect -->

```text
{"event":"token_created","label":"laptop","out":"/var/lib/tldr-relay/tokens/laptop.token","ttl_s":3600}
```

The token file has mode 0600. Send it to the host over a channel that carries
the file through stdin, never as an argument. The copy is made owner-only while
it is still empty, so the token is never readable by others. Do not rely on
`umask` here: a default ACL on the home directory can override it, and the
file then comes out group-readable:

<!-- vm:sub ssh you@laptop => sudo -H -u $HOST_USER sh -c -->
<!-- vm:step token-send each=enroll -->

```sh
sudo cat /var/lib/tldr-relay/tokens/laptop.token | ssh you@laptop 'touch "$HOME/relay-token" && chmod 600 "$HOME/relay-token" && cat > "$HOME/relay-token"'
```

### 5.2 Host: redeem the token

Run this on the host:

<!-- vm:step enroll each=enroll as=host -->

```sh
tldr-agents messaging relay enroll --relay https://relay.example.com --token-file "$HOME/relay-token"
```

Expected on stdout, with your own ids:

<!-- vm:expect -->

```text
enrolled: hst_<32 hex> (laptop) via https://relay.example.com; grants added
```

The command also logs `relay_enroll_start`, `relay_enroll_done` and
`relay_enroll_grants` as JSON on stderr. `--label <name>` overrides the label
in the token. `--force` enrolls again and replaces the host's identity.

Delete the token on both sides:

<!-- vm:step token-delete each=enroll as=host -->

```sh
rm -f "$HOME/relay-token"
sudo -u tldr-relay rm -f /var/lib/tldr-relay/tokens/laptop.token
```

What the host stores, under `~/.tldr-agents/tightbeam/relay/` (mode 0700; set
`TIGHTBEAM_STATE_ROOT` to move the state root):

| File           | Content                                                                                         |
| -------------- | ----------------------------------------------------------------------------------------------- |
| `host.json`    | Host id, label, relay URL, key fingerprint, enroll time.                                        |
| `host_key.pem` | The host's Ed25519 private key. Mode 0600. The connector refuses a key that others can read.    |
| `peers.json`   | The other hosts on this relay. The connector rewrites it each time the relay sends a peer list. |

`--relay` must be an `https` URL. Plain `http` is accepted only for
`127.0.0.1`, `localhost` and `[::1]`.

### 5.3 Host: start the connector

The connector is the process that holds the link to the relay. On Linux,
`tldr-agents tasks service update` writes and starts the
`tldr-relay-connector` user unit. The unit starts only when `relay/host.json`
exists, so run this after enrolling:

<!-- vm:step connector-start each=enroll as=host -->

```sh
tldr-agents tasks service update
systemctl --user is-active tldr-relay-connector
loginctl show-user "$USER" -p Linger
```

Expected: `active` and `Linger=yes`. If linger is `no`, the unit stops when you
log out. Run `sudo loginctl enable-linger "$USER"`.

On a host without systemd, run the connector in the foreground with
`<tldr install dir>/libexec/tldr-relay-connector`. It reads
`TIGHTBEAM_STATE_ROOT` and logs JSON on stderr.

### 5.4 Enroll the second host

Repeat 5.1 to 5.3 on the second machine with another label, for example
`server`.

### 5.5 Verify the link

On each host:

<!-- vm:step host-verify each=verify as=host retry=90 -->

```sh
journalctl --user -u tldr-relay-connector -n 20 --no-pager | grep relay_connected
tldr-agents messaging relay status
```

Expected: a `relay_connected` line with `"status":"ok"`, and a status that
lists the other host. Hosts learn about a new peer when the relay sends a
fresh peer list, so the first host lists the second one a moment after the
second enrolls.

<!-- vm:expect -->

```text
host_id: hst_<32 hex>
label: laptop
relay: https://relay.example.com
peers: server (hst_<32 hex>)
```

On the relay:

<!-- vm:step relay-verify retry=30 -->

```sh
journalctl -u tldr-relay --no-pager | grep relay_connect
sudo -u tldr-relay tldr-relay hosts list --db /var/lib/tldr-relay/relay.db
```

Expected: a `relay_connect` line for each host, and a non-empty `last_seen_at`
for each host. `last_seen_at` changes when a host connects, not while it stays
connected. Use the `relay_connect` and `relay_disconnect` lines to see who is
online.

Once both hosts are linked, address a peer from a session as
`session:<full session id>@<label>` or `agent:<runtime>:<cwd>@<label>`.

## 6. Revoke a host

Revoke by label or host id:

<!-- vm:step revoke -->

```sh
sudo -u tldr-relay tldr-relay hosts revoke server --db /var/lib/tldr-relay/relay.db
```

Expected:

<!-- vm:expect -->

```text
{"event":"host_revoked","host_id":"hst_<32 hex>","label":"server","failed_back_to":<n>}
```

The running relay sees the change by itself. No restart is needed. What
happens next:

- A connected host loses its link within about 10 seconds. The relay sends
  `error: revoked` and closes the socket.
- A revoked host that connects again gets `revoked` at once.
- Mail that other hosts send to it is refused with `unknown_host`.
- Mail already queued for it fails back. Each sender gets an undeliverable
  receipt with code `host_revoked` on its next pull, and the relay drops the
  queued bodies, so `pending` goes to 0. `failed_back_to` counts the senders.
- The label stays taken. Enrolling that label again fails with `label_taken`.
- To move a host to a new machine, mint its token with
  `token create --label <new label> --replaces <host>`. Enrolling with that
  token retires the old host the same way, with code `host_replaced`.
- Other hosts keep the revoked host in `peers.json` until the relay next sends
  them a peer list (when a host enrolls or reconnects).
- The connector on the revoked machine logs `relay_connector_fatal` with code
  `revoked` and exits with code 1. Its systemd unit restarts it every 5
  seconds. Stop it on that machine:

<!-- vm:step revoke-stop as=hostb -->

```sh
systemctl --user disable --now tldr-relay-connector
```

Revocation cannot be undone. To let that machine back in, mint a token with a
new label (for example `server-2`) and run `relay enroll --force` on it.

Verify:

<!-- vm:step revoke-verify retry=30 -->

```sh
sudo -u tldr-relay tldr-relay hosts list --db /var/lib/tldr-relay/relay.db
journalctl -u tldr-relay --no-pager | grep relay_auth_failed
```

Expected: `revoked_at` is set for the host. A reconnect attempt logs
`relay_auth_failed` with `"code":"revoked"`.

## 7. Back up and restore

Back up one file: the SQLite file (`/var/lib/tldr-relay/relay.db`). The relay
has no key material of its own. The `relay.db-wal` and `relay.db-shm` files
belong to the live database. Do not copy them.

Do not use `cp` on a running relay. Use SQLite's online backup, which gives a
consistent copy while the relay serves. Node 24 has it built in, so you need
no extra package.

Create the backup script once:

<!-- vm:step backup-script -->

```sh
sudo tee /usr/local/bin/tldr-relay-backup >/dev/null <<'EOF'
#!/bin/sh
# usage: tldr-relay-backup <relay.db> <backup-file>
set -eu
umask 077
exec node --input-type=module -e '
import { DatabaseSync, backup } from "node:sqlite";
const [src, dst] = process.argv.slice(1);
const db = new DatabaseSync(src, { readOnly: true });
const pages = await backup(db, dst);
db.close();
console.log(JSON.stringify({ event: "backup_done", file: dst, pages }));
' "$@"
EOF
sudo chmod 755 /usr/local/bin/tldr-relay-backup
sudo install -d -m 700 -o tldr-relay -g tldr-relay /var/backups/tldr-relay
```

Take a backup:

<!-- vm:step backup-take -->

```sh
sudo -u tldr-relay tldr-relay-backup /var/lib/tldr-relay/relay.db \
  "/var/backups/tldr-relay/relay-$(date -u +%Y%m%dT%H%M%SZ).db"
```

Expected: `{"event":"backup_done","file":"/var/backups/tldr-relay/relay-<time>.db","pages":<n>}`.
The script overwrites a file that already exists, so use a new name each time.
If you prefer the `sqlite3` tool, `sqlite3 /var/lib/tldr-relay/relay.db ".backup '<file>'"`
does the same job.

Run the backup on a schedule with your own scheduler. Copy the files to
another machine. A backup holds queued mail in plain text, so protect it like
the live file.

Verify a backup by reading it with the relay's own command:

<!-- vm:step backup-verify -->

```sh
sudo -u tldr-relay tldr-relay hosts list --db /var/backups/tldr-relay/relay-<time>.db
```

Expected: the same hosts as the live file.

### Restore

1. Stop the relay:

   <!-- vm:step restore-stop -->

   ```sh
   sudo systemctl stop tldr-relay
   ```

2. Move the old files aside. Move the `-wal` and `-shm` files too, because a
   stale one does not belong to the restored file:

   <!-- vm:step restore-move -->

   ```sh
   sudo -u tldr-relay sh -c 'mkdir -p /var/lib/tldr-relay/old && mv /var/lib/tldr-relay/relay.db* /var/lib/tldr-relay/old/'
   ```

3. Put the backup in place:

   <!-- vm:step restore-put -->

   ```sh
   sudo install -m 600 -o tldr-relay -g tldr-relay /var/backups/tldr-relay/relay-<time>.db /var/lib/tldr-relay/relay.db
   ```

4. Raise the sequence floor. The backup may have lost the newest rows, and this
   keeps the relay from using their numbers again. Run it once, before the
   relay starts. It is safe to run twice:

   <!-- vm:step restore-floor -->

   ```sh
   sudo -u tldr-relay tldr-relay restored --db /var/lib/tldr-relay/relay.db
   ```

   Expected: one `relay_restored` line.

5. Start the relay and check it:

   <!-- vm:step restore-start -->

   ```sh
   sudo systemctl start tldr-relay
   curl -sS --retry 5 --retry-connrefused http://127.0.0.1:8787/healthz
   sudo -u tldr-relay tldr-relay hosts list --db /var/lib/tldr-relay/relay.db
   ```

   Expected: `{"ok":true}` and the hosts from the backup.

6. Wait up to 30 seconds. Each connector reconnects by itself. Check for one
   `relay_connect` line per host:

   <!-- vm:step restore-reconnect retry=60 -->

   ```sh
   journalctl -u tldr-relay --no-pager | grep relay_connect
   ```

A restore returns the relay to the time of the backup. After a restore:

- A host enrolled after the backup is unknown to the relay. Its connector
  fails with `auth_failed`. Enroll that host again with a new token and
  `relay enroll --force`.
- A host you revoked after the backup is not revoked. Run `hosts revoke` again.
- A token used after the backup works again. Mint new tokens and delete the
  old token files.
- Mail that arrived after the backup is lost. Mail acknowledged after the
  backup may come again. The receiving host drops a message it has seen.

Each host's own identity lives on the host, not on the relay. Back up
`~/.tldr-agents/tightbeam/relay/` on each host if you want to keep the same
identity after a disk loss. Never run that directory on two machines at once:
the relay refuses the second one with `duplicate_host`. Leave this directory
out of machine images.

## 8. Secrets

No secret goes on a command line. The code takes none there.

| Secret           | Where it lives                                                                                         | How it is passed                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------- |
| Enrollment token | A file, mode 0600, written by `tldr-relay token create --out`. The relay keeps only its SHA-256 hash.  | `tldr-agents messaging relay enroll --token-file <file>`. No environment variable. |
| Host private key | `<state root>/relay/host_key.pem`, mode 0600. The connector refuses a key readable by group or others. | Read from the file. No flag, no environment variable.                              |
| Relay data       | `relay.db`. Keep it in a 0700 directory. It holds queued mail.                                         | `--db <file>` is a path, not a secret.                                             |
| TLS keys         | Held by Caddy.                                                                                         | Not part of the relay.                                                             |

The relay reads no environment variable. The connector reads
`TIGHTBEAM_STATE_ROOT` (a path) and `TLDR_RELAY_CATCHUP_DUTY` (a number). Neither
is a secret.

The relay logs hosts by id and label. It never logs a token, a key or a
message body.

If you write a wake hook, it gets this JSON on stdin: `host_id`, `label`,
`pending`, `oldest_at`. It carries no secret.

## 9. Troubleshooting

| Error you see                                                                                                             | Cause                                                                                                                                                                                                                                                                                                                                                                                                           | Fix                                                                                                                                                                                                                           |
| ------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The relay exits at start with `Cannot find package 'ws'`, `EADDRINUSE`, `unable to open database file` or `bad --listen`. | `ws` is missing (the install did not run), another process holds the port, the `--db` directory does not exist or is not writable, or `--listen` is not `host:port`.                                                                                                                                                                                                                                            | Run `npm ci --omit=dev --ignore-scripts` in `/opt/tldr`. Find the port holder with `ss -ltnp`. Check the directory and its owner. Use `127.0.0.1:8787`.                                                                       |
| `relay refused enrollment: token_invalid`, `token_used` or `token_expired` (HTTP 401, 409, 410).                          | The token text is wrong, the token was used before, or it is older than 1 hour.                                                                                                                                                                                                                                                                                                                                 | Mint a new token and send it again. A token that failed with `label_taken` is still valid.                                                                                                                                    |
| `relay refused enrollment: label_taken` (HTTP 409).                                                                       | A host with that label exists. Revoked hosts keep their label.                                                                                                                                                                                                                                                                                                                                                  | Mint a token with a new label.                                                                                                                                                                                                |
| `relay_unreachable: cannot reach relay ...`, or a TLS error, on the host.                                                 | DNS, firewall, proxy or certificate trouble.                                                                                                                                                                                                                                                                                                                                                                    | From the host run `curl -sS https://relay.example.com/healthz`. Check `systemctl status caddy` and `journalctl -u caddy`.                                                                                                     |
| The connector exits with `relay_connector_fatal`, code `revoked`, `auth_failed` or `duplicate_host`.                      | `revoked`: you revoked the host. `auth_failed`: the relay does not know this key (restore from an older backup, or the wrong relay URL). `duplicate_host`: two machines use one identity, for example a copied state directory. The connector exits with code 78 after 60 seconds of it. `key_rotated` (signed-issuer hosts): another install enrolled this identity with a new key; this one exits 78 at once. | Mint a token with a new label. On the host run `tldr-agents messaging relay enroll --relay <url> --token-file <file> --force`. Then run `tldr-agents tasks service update`. For `duplicate_host`, re-enroll one machine only. |

Two more things you may see in the relay log:

- `mailbox_full` (a `rejected` reply to a sender): one host has 10,000
  unacknowledged messages. Bring that host back online, or revoke it.
- `relay_hello_peer_cap_refused` and `relay_hello_ceiling_refused`: too many
  sockets that never said hello. If every client shares one address, your
  proxy does not set the header named by `--client-ip-header`.
