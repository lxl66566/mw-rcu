---
id: cached-reader-fast-path-gap
description: Close residual cached-reader gap versus arc-swap-cache in matrix rows
status: open
priority: 2
type: task
tags: [perf, bench]
created_at: 2026-12-16T08:45:21.892263013Z
updated_at: 2026-12-16T08:45:21.892263013Z
---
Current state: after outlining Reader cache refresh, mw-rcu cached reads stay within about 0.75x-1.0x of arc-swap-cache across matrix rows (stable 64-sample run: e.g. 16w x 16r 13.62 vs 15.36 Gelem/s, 32w x 32r 15.64 vs 16.27 Gelem/s). The remaining difference is the cached-hit path work beyond arc-swap Cache: a publication-version compare, an Option/empty-cache check, and reloading cached state from the Reader stack.

Next slice: measure per-instruction impact with paired runs and evaluate a safe layout that keeps release() snapshot-dropping semantics while reducing cached-hit loads/branches. Avoid unsafe code.