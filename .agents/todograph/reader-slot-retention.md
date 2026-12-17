---
id: reader-slot-retention
description: Readers created and dropped on an idle container leave swmr-cell slots registered until the next publication
status: open
priority: 2
type: task
tags: [design, docs]
created_at: 2026-12-15T08:31:12.955909824Z
updated_at: 2026-12-15T08:31:12.955909824Z
---
Current state: `swmr_cell::LocalReader::new` pushes a cache-aligned slot into `SharedState.readers`; dropped slots are removed only by `SwmrCell::collect`, which runs on publication when garbage exceeds `auto_reclaim_threshold`. Creating and dropping many `Reader` or `UncachedReader` handles on an idle `MwRcu` grows the registry until the next publish. README already recommends reusing one handle per thread.

Next slice: reproduce with an allocation or RSS check, document the retention caveat next to `reader()` and `uncached_reader()`, and evaluate whether `Reader::drop` or periodic cleanup can trigger collection without adding a publication or exposing swmr-cell internals.