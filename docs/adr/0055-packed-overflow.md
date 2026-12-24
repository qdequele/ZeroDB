# ADR-0055: Packed overflow values in format 4

- Status: Approved, including amendment 1
- Date: 2026-12-24
- Scope: on-disk format and offline upgrade

## Context

SPEC 02 §5 puts a 32-byte header ahead of a contiguous value. At a page
multiple this costs one full page and can add a page fault. A dense rebuild
has the same geometry. The API returns one borrowed slice.

## Options

1. Keep v3. A separate tail record saves space but requires two lookups
   and assembling a result. It cannot provide the same borrowed slice.
2. Use the existing leaf's run address and logical length as the descriptor.
   Omit the header exactly when this saves one page. Reads remain contiguous
   and page aligned on ARM and x86. An untagged run loses the independent
   type, page number, transaction and length checks of a normal head.

## Initial experiment

Test option 2 under a separate experimental format identifier and explicit
build opt-in. The normal build stays v3. Reject cross-format opens and
exclude upgrades. The format and logical size determine the offset for
every writer, reader, checker, copy and reclamation path. Keep bounds,
reachability and overlap checks. Keep copy-on-write, commit ordering and
snapshot rules. Only use fresh benchmark files under exclusive control.

## Consequences

Test boundary lengths, reserve, replacement, deletion, reopen, compact
copy, reader isolation and interrupted writers. Compare the same 100 GiB
workload with v3 and LMDB. Require a separate review of corruption
detection, migration and compatibility before any production adoption.

## Amendment 1 — Default format (approved, 2026-12-24)

Use packed extents in format 4 by default with no build flag. The engine
accepts v4 only. Its tools read formats 2 and 3 for dump and offline
upgrade into a new directory, without modifying the source. Never migrate
in place. Reject the disposable experimental marker. Existing applications
must explicitly upgrade their data before switching engine versions.

For a packed extent, retain validated leaf descriptors, bounds checks,
snapshot isolation, the stamp-cache exclusion and the checker's full
reachability, overlap and page-count checks. Accept that the extent itself
has no secondary type, length or writer stamp. Neither layout authenticates
payload bytes. Detecting silent payload corruption would require a separate
integrity mechanism. The alternative is to keep the independent head and
give up the measured page saving for these lengths.
