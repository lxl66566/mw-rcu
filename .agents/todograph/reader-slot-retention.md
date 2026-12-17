---
id: reader-slot-retention
description: Readers created and dropped on an idle container leave swmr-cell slots registered until the next publication
status: done
priority: 2
type: task
tags: [design, docs]
created_at: 2026-12-15T08:31:12.955909824Z
updated_at: 2026-12-15T09:01:43.060394868Z
done_at: 2026-12-15T09:01:43.060394868Z
---
Current state: `swmr_cell::LocalReader::new` pushes a cache-aligned slot into `SharedState.readers`; dropped slots are removed only by `SwmrCell::collect`, which runs on publication when garbage exceeds `auto_reclaim_threshold`. Creating and dropping many `Reader` or `UncachedReader` handles on an idle `MwRcu` grows the registry until the next publish. README already recommends reusing one handle per thread.

Next slice: reproduce with an allocation or RSS check, document the retention caveat next to `reader()` and `uncached_reader()`, and evaluate whether `Reader::drop` or periodic cleanup can trigger collection without adding a publication or exposing swmr-cell internals.

2026-12-15: No upstream swmr-cell change is required. `SwmrCell::collect` is public and removes dead reader slots; `Reader` and `UncachedReader` now carry a small drop guard that increments an atomic pending-cleanup counter, and the aggregator calls `cell.collect()` on an empty pass when the counter is nonzero. Dead slots are reclaimed on an idle pass after a handle drop instead of waiting for the next publication, while busy passes already collect via the publication garbage threshold. Residual caveat: cleanup happens on the aggregator's next idle pass or publication collection rather than synchronously in `drop`, and no cleanup runs after container shutdown. README, crate docs, and the skill document the caveat and advise reusing one handle per thread.
