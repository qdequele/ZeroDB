# ADR-0055: Page-aligned overflow values in an experimental build

- Status: Approved for the isolated experiment only
- Date: 2026-12-24
- Scope: isolated benchmark on new disposable databases only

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

## Decision proposed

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
