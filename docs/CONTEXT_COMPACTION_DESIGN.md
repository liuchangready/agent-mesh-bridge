# Ledger context compaction v1 retirement

As of 2026-11-28, ledger context compaction v1 is retired. New executions do not
receive a `<context_compaction>` prompt protocol, and the bridge no longer writes
compaction cards into `round.output`. The `agentMeshBridge.contextCompaction`
setting and its `bridge-policy.json` mirror have been removed. There is no
production writer for this feature.

This retirement is limited to the v1 write path. Existing ledger records remain
readable and retain their `isCompacted`, `compactSummary`, `rawOutputFilePath`,
and `outputBytes` fields. Store merges continue to protect an existing compacted
round from stale, un-compacted copies.

## Retained read behavior

- `get_thread_details` returns the latest round in full. Oversized ordinary
  historical rounds are excerpted with a `recallHint`; legacy compacted rounds
  keep their summary card.
- `get_round_raw_log` continues to page through the task-owned `.output.md`
  archive for legacy compacted rounds. Pages default to 20 KB and are capped at
  200 KB. `source: "execution"` remains available for stdio logs.
- Task archive and delete behavior is unchanged.

These read and compatibility paths do not create or alter compacted ledger
records. Native session compaction v2 is separate and remains governed by
[NATIVE_SESSION_COMPACTION_DESIGN.md](NATIVE_SESSION_COMPACTION_DESIGN.md); its
manual and automatic flows are unchanged.
