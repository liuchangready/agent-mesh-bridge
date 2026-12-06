# Plan PM restricted launch status

For the disposable Windows Codex candidate, run
`node scripts/inspect-codex-plan-pm.cjs <candidate-root> <plan-id> [session-id]`
from this compiled worktree. The optional session ID selects the resume command.
This only prints a redacted launch description and blockers; it does not launch
the client or read authentication. The candidate's exact pinned `config.toml`
is checked, while system, project and remote managed configuration still require
independent verification. Codex candidate launches with a pinned model are not
yet supported and are rejected to avoid silently choosing a different model.

The inspector now rejects a Bridge fingerprint or Windows Job helper mismatch
before printing a launch description. To update the disposable candidate from
the current compiled worktree, first back up its `bridge` and `evidence/pins.json`
outside the candidate. Then copy this worktree's `package.json`, `bin/agent-bridge-mcp.cjs`,
`bin/agent-bridge-windows-job.exe`, `out/bridge/` and `out/extension.js` to the
corresponding candidate `bridge/` paths. Make sure `out/bridge/` has no stale
files. Move the old candidate `evidence/pins.json` to the backup and run:

```powershell
& "$candidate/runtime/node.exe" "$candidate/verify-local.cjs" --prepare
node scripts/inspect-codex-plan-pm.cjs $candidate plan_20261204_195000_5aef1001
```

Set `$candidate` to the disposable `local-pm-config` absolute path first. The
first command creates new drift pins and runs the local sandbox probe; it does
not certify immutable installation, policy, or authentication. The pinned
plan's cwd is the candidate ledger's `plans/<planId>` directory. Project `.codex`
directories in that path or its ancestors are rejected. The fingerprint does
not include third-party dependencies, so equality is not a full package proof.

Production admission remains closed. The extension host routes PM launches through
`executePlanPm`, which does not fall back to the ordinary unrestricted command.
No client is currently admitted by this entry.

Plan PM accepts Codex and Antigravity. The Claude Code command builder remains a
draft for inspection. It uses `--restricted`, a
read-only built-in tool list, plan permission mode, no permission prompts, and
`--strict-mcp-config` with the fixed-plan launcher on both initial and resumed
turns. Administrators and server policy can still supply managed MCP servers and
hooks. Native PM admission stays closed for all clients.

The blocked admission now checks the executable SHA-256 against the Linux x64
and Windows x64 hashes for Claude Code 2.1.301 in the vendor's published release
manifest (`https://downloads.claude.ai/claude-code-releases/2.1.301/manifest.json`).
This is only preliminary identity evidence: the digest was retrieved over HTTPS,
not independently verified against the signed manifest here. The check now uses
the same normalized executable path as the command, without a second detector
lookup, but hashing a path does not prevent replacement before process creation.
The unconditional
policy rejection still follows the check. A third-party provider or non-default
`ANTHROPIC_BASE_URL` bypasses server-managed settings according to Anthropic's
server-managed settings documentation, but a future implementation must control
the actual child environment and exclude gateway delivery as well as verify all
endpoint-managed sources. Merely setting the variable in inherited environment
or accepting a caller's assertion is insufficient.

On Linux the blocked admission also checks that the effective UID is non-root,
the process has no effective Linux capabilities, and the current mount namespace
shows a read-only root and read-only mounts for the resolved client, Node,
launcher, Bridge package, host executable and `/etc` paths. A present
`/etc/claude-code` is rejected. This is an initial local integrity check, not a
complete admission: Node and the package are not yet authenticated, the client
environment does not yet configure a verified third-party endpoint, and remote
or gateway policy has not been bound to the launch. The unconditional rejection
remains in place.

Dedicated PM execution now constructs an explicit child environment rather than
inheriting the host environment and invokes admission after the ordinary
pre-spawn guard, with the final command, arguments, environment, plan ID and cwd.
On POSIX the environment includes the scope launcher's `ELECTRON_RUN_AS_NODE`
entry before this check. This wiring does not itself validate effective policy
or immutable inputs: the current admission still rejects every native client.

`plan-pm-launch.test.ts` substitutes a controlled Node child for an Antigravity
plan and records the final launch arguments. It exercises `PlanPmService`, the
dedicated runner path, turn rotation, ACK, session continuation, process scope
and log redaction. WP17 requires separate verification with a native client.

Before WP17 can run the native client, implement and review a fail-closed way to
verify the complete effective managed configuration and native capability/version,
including changes between validation and launch. Do not treat a filtered tool
list, working directory, environment, or process scope as a file-write sandbox.
Then use an isolated host, disposable account and ledger, and the fixed-plan
launcher from `PLAN_PM_MCP_WP15_HANDOFF.md` to verify initial and resumed turns,
file and shell writes, MCP first connection and reconnect, expired/revoked tokens,
ACK, all direct write tools, and ordinary/receiver/reviewer contracts. Record
the exact client version, effective policy and evidence for every client. Keep
production admission closed until those checks and review are complete.
