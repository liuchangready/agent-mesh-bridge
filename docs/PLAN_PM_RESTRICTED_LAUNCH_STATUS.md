# Plan PM restricted launch status

For the disposable Windows Codex candidate, run
`node scripts/inspect-codex-plan-pm.cjs <candidate-root> <plan-id> [session-id]`
from this compiled worktree. The optional session ID selects the resume command.
This only prints a redacted launch description and blockers; it does not launch
the client or read authentication. The v1 candidate checks its pinned
`config.toml`. The v2 Windows Sandbox candidate uses fixed CLI arguments and
places its Codex and MCP state in a writable directory outside the sealed
package. System and remote managed configuration still require independent
verification. Launches with a pinned model are rejected.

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

Production admission remains closed. The extension host routes PM launches
through `executePlanPm` and supplies no isolated host trust key.

The Windows Sandbox test injects a separate host trust key into the dedicated
runner. Admission requires the Windows PM Job reservation and the package's
own Node executable and module guard. The signature binds the full measured
Bridge tree, executable, Node, fixed configuration and launch arguments. The
package and trust bundle are mounted read-only. The controlled client exercises
initial launch, persisted fixture session resume and authenticated reads of the
same plan through the actual guarded MCP server. Negative cases check incorrect
plan and turn token, invalid signature, wrong installation digest and external
module loading. The client is a test fixture.

### WP17 native Windows handoff

Run these steps with a disposable Windows Sandbox and a dedicated test account.
Use an empty evidence directory with the previous read-only smoke receipt at
`smoke-output-2/smoke.json`. Compile Bridge before sealing the package. Supply
a trusted Codex distribution directory and a host-reviewed SHA-256 JSON mapping
for `codex.exe`, `codex-code-mode-host.exe`, `codex-command-runner.exe`,
`codex-windows-sandbox-setup.exe`, `codex-package.json`, and `rg.exe`.
The four OpenAI executables must also pass Authenticode verification. The
complete native runtime directory is measured in the launch signature.

```powershell
npm.cmd run compile
node scripts/prepare-pm-windows-sandbox.cjs $evidence $nodeExe $nodeSha256 --native $codexRuntime $codexPins
Start-Process -FilePath WindowsSandbox.exe -ArgumentList (Join-Path $evidence 'acceptance.wsb')
```

The native sandbox enables networking for test authentication. It maps the
package and host trust read-only and shares only the dedicated evidence output
as writable. Within the guest, the `C:\MeshPmGuestState` directory holds
credentials, the Bridge ledger, and the Codex session. Open PowerShell in the
guest and check the dedicated login.

```powershell
$env:CODEX_HOME = 'C:\MeshPmGuestState\profile\codex'
& 'C:\MeshPmKit\runtime\native\codex.exe' -c cli_auth_credentials_store=file login --device-auth
$node = 'C:\MeshPmKit\runtime\node.exe'
$guard = 'C:\MeshPmKit\bridge\bin\agent-bridge-pm-module-guard.cjs'
$entry = 'C:\MeshPmKit\bridge\bin\plan-pm-windows-native.cjs'
& $node --require $guard $entry check
```

The independent host operator verifies the effective policy and the disposable
account before signing. Keep the host authorization outside the guest's
writable mapping. Use the `nativeRunId` and `installationDigest` from
`signed-build.json`. Record the policy and account verification evidence
without credentials.

```json
{
  "nativeRunId": "<sealed run ID>",
  "installationDigest": "<sealed installation digest>",
  "account": "verified-disposable-test",
  "policy": "verified-restricted",
  "evidence": "<references to the independently checked policy and test-account evidence>"
}
```

On the host, sign the first launch with
`node scripts/authorize-pm-windows-native.cjs $evidence initial $hostAuthorization`.
In the same guest run `& $node --require $guard $entry initial`. The entry
uses `PlanPmService.chat` and requires an exited Job, a captured Codex session,
and a successful fixed-plan MCP read. It saves a sanitized
`native-initial.json` in the evidence output.

After verifying the first receipt, sign with
`node scripts/authorize-pm-windows-native.cjs $evidence resume $hostAuthorization`
on the host. Run `& $node --require $guard $entry resume` in the same guest.
The host signs the actual captured session ID, and the guest compares it with
its durable plan before starting. Preserve `native-resume.json` alongside
the initial receipt. Closing the guest discards its credentials and session;
start a fresh isolated run after closure.

Claude Code has a draft command for an isolated test host: `--restricted`, a
read-only built-in tool list, plan permission mode, no permission prompts, and
`--strict-mcp-config` with the fixed-plan launcher on both initial and resumed
turns. This is not an admission decision. Managed MCP servers and managed hooks
can still be supplied by administrator or server policy; the implementation does
not yet prove their absence or constrain them. Claude therefore fails before
spawn even when a candidate configuration is supplied. The other three clients
fail before spawn because their native restrictions and fixed-plan reconnect
configuration have not been established. No client has been certified.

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
entry before this check. Effective policy and authentication for actual native
clients remain WP17 checks.

`plan-pm-launch.test.ts` uses a test subclass to bypass admission and substitute
a controlled Node child. It exercises the actual `PlanPmService` and dedicated
runner path, turn rotation, ACK, session continuation, process scope and log
redaction. It does not establish Claude executable identity, effective policy,
or permission enforcement and is not a path for native WP17 testing.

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
