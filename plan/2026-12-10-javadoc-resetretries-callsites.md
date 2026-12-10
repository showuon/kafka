# Expand `applyStateTransition` javadoc with the two `resetRetries=true` call sites

## Context
The final `<p>` paragraph of `applyStateTransition`'s javadoc in
`server-common/src/main/java/org/apache/kafka/server/mirror/MirrorPartitionMetadata.java` (lines ~170-177)
explains why steady-state self-transitions preserve retry metadata and that callers must reset explicitly.
It does not say *where* that actually happens. There are exactly two places that set `resetRetries=true`,
both in `core/src/main/java/kafka/server/mirror/MirrorMetadataManager.java`:

- `maybeResetRetries` (~line 685): clears leftover failure metadata with a `MIRRORING` self-transition
  once a fetch succeeds (write at ~line 702). Note: currently has no callers in the tree.
- `recoverFailedPartitions` (~line 1191): recovers `FAILED` partitions to their recorded previous state
  on a recover request (write at ~line 1230).

Since `MirrorMetadataManager` lives in the core module (which depends on server-common), a `{@link}` would
break javadoc resolution, so both are referenced with `{@code}`.

## Change
Single file: `server-common/src/main/java/org/apache/kafka/server/mirror/MirrorPartitionMetadata.java`.

Replace the last sentence ("... must be set by the caller in that case. Manual recovery, ... fresh sequence.")
with:

```java
     * progress from a deliberate decision that the partition has fully recovered, and must be set by the caller
     * in that case. It is set in two places: {@code MirrorMetadataManager#maybeResetRetries}, which clears leftover
     * failure metadata with a {@code MIRRORING} self-transition once a fetch succeeds, and {@code
     * MirrorMetadataManager#recoverFailedPartitions}, which recovers {@code FAILED} partitions to their previous
     * state through a recover request. The latter transitions to the recorded previous state and would otherwise
     * inherit the accumulated count, so the same explicit reset is what lets the next failure sequence start fresh.
```

The rest of the paragraph (self-transition rationale) is unchanged.

## Verification
- `./gradlew :server-common:javadoc` (or a server-common compile) to confirm the javadoc parses cleanly.
- Visual re-read of lines ~170-178.
