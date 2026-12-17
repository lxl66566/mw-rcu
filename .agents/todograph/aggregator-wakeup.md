---
id: aggregator-wakeup
description: Replace aggregator idle nanosleep with park_timeout/unpark so store and shutdown do not wait up to idle_tick
status: done
priority: 2
type: task
tags: [design, perf]
created_at: 2026-12-15T08:31:12.953357553Z
updated_at: 2026-12-15T08:58:31.347696757Z
done_at: 2026-12-15T08:58:31.347696757Z
---
Current state: the aggregator sleeps `idle_tick` (default 50 us, configurable) with `thread::sleep`. A store arriving during the sleep waits up to one tick, and `MwRcu::drop` join waits for the current sleep to finish, which can be arbitrarily long with a large configured tick.

Next slice: store the aggregator `Thread` handle in shared state, switch idle waiting to `park_timeout`, and call `unpark` from `MwRcu::drop` and optionally after a store misses the adaptive spin. Measure single-store visibility and drop latency with a large `idle_tick` while keeping idle CPU use unchanged.

2026-12-15: The aggregator `Thread` handle is stored in shared state and the idle wait is `park_timeout(idle_tick)`. Every successful store and `MwRcu::drop` unpark the aggregator; a park token retained while the aggregator is busy keeps the store path to a single relaxed load in steady state. Regression tests cover prompt shutdown and prompt store visibility with a 10 s idle tick; idle CPU behaviour is unchanged because the idle path still parks instead of spinning.

2026-12-15 follow-up: unparking on every successful store made 4-writer dense submission contend on the park-token cache line (dense store-submit round ~128 us vs ~17 us in earlier representative runs). Stores now load a `parked` flag and call `unpark` only while the aggregator announced parking; the aggregator announces parking and performs one more drain pass before `park_timeout`. Dense submission returned to 14.6 us after this change, and single-writer burst-to-final-visible dropped from 24.7 us to 9.2 us.

