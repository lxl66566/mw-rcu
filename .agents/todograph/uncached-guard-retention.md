---
id: uncached-guard-retention
description: Address publication-history retention while an uncached reader holds an old guard
status: open
priority: 2
type: task
created_at: 2026-12-11T16:51:04.950819957Z
updated_at: 2026-12-11T17:48:14.164765118Z
---
swmr-cell GarbageSet reclaims only a prefix older than min_active_version. A long-lived UncachedReadGuard can therefore retain every subsequently retired publication, not just its own snapshot. Cached readers retain only their own Arc after the temporary pin ends.

Document this tradeoff and test it with Weak/drop counters. If bounded per-guard retention is required, evaluate an owned-Arc uncached guard that clones the selected Arc and immediately releases the pin. That avoids history retention but adds refcount operations and can run T::drop on the reader thread; preserve the existing cached fast path.
2026-12-12: Public Reader and README documentation now state that an old uncached guard blocks reclamation of subsequently retired versions. No guard representation has been changed; the owned-Arc alternative remains unevaluated.