# Window nodes

Two single-purpose nodes for expressing "reduce a stream over an
event-time period":

- **`TumblingWindow(periodMs)`** — per-symbol scalar accumulator that
  emits a `vector<double>` each time the data's event time crosses an
  epoch-aligned boundary.
- **`VectorReducer(fn)`** — takes one `vector<double>`, applies a
  reducer from the shared `FunctionMap`, emits a scalar.

Together they express "the max of every NEXO high price observed in a
60-second window" or any other per-period reduction. The OHLC worked
example below shows how four of these expressions feed a compound
buffer to drive per-minute candles.

The two nodes were proposed and landed under
`specs/2026-05-12-krn-window-nodes` (Phase 1 = TumblingWindow,
Phase 2 = VectorReducer + composition + this doc).

## TumblingWindow

A per-symbol scalar accumulator on **event time** (ENC-1761, chart-fill SPEC
`specs/2026-12-01-chart-fill/SPEC.md` D-f: "Every window keys off the data. No
wall clock, ever."). For each `(streamKey)` it sees on `onValue`, the node
pushes the incoming scalar into a per-symbol buffer. Its clock is the data's
own `StreamValue::eventTimeNs`: when a value arrives whose event time lies in a
later epoch-aligned `periodMs` bucket than the open one, the open bucket
closes — each non-empty per-symbol buffer is emitted as one
`StreamValue{symbol, std::vector<double>}` — and the arriving value opens the
new bucket. Empty buckets are not emitted. The grid is shared
(`krn/nodes/EventTimeGrid.hpp`), so two `TumblingWindow` instances with the
same `periodMs` produce coincident boundaries regardless of when each was
constructed — and a fill that replays the same data from any starting point
lands on the same boundaries as the live run did.

Rules, all pinned in `tests/nodes/TumblingWindowTest.cpp` and
`tests/dispatch/EventTimeWindowReplayTest.cpp`:

- **Time advances only on data.** A quiet final bucket stays open until a
  later value arrives. The data-side answer is a joined time-message or
  heartbeat source (D-f, P1), never a timer — but no tree shape that routes
  one into a window exists yet; a heartbeat that reaches the window today is
  buffered and emitted under its own symbol.
- **The clock is the window's**, not each symbol's: a value of any symbol
  closes the open bucket for every symbol.
- **A value older than the clock** does not move it; it joins **its own
  bucket** (ENC-1823, chart-fill SPEC D-g: a closed bucket is only logical).
  In the open bucket it is simply buffered. In a closed bucket it updates that
  bucket, which is **emitted again at once** — that symbol's whole bucket,
  every value it holds, under the bucket's own `bucketStartMs`. The
  `Responder` stamps the re-emission with a strictly higher watermark, so the
  consumer's per-key merge replaces the earlier view (D-h). Within a bucket the
  values are kept in **event-time order** (arrival order among equal times), so
  a live bucket that took a straggler holds exactly what a fill replaying L1 in
  event-time order puts there — a candle's open included.
- **Lateness is declared, and bounded** (`latenessMs`, default one period;
  Nick, 2026-12-01). To re-emit a closed bucket the window keeps it. The bound
  is in event time: with `latest` the newest event time the window has seen, a
  value in a **closed** bucket older than `latest − latenessMs` is **dropped** — one `WARN` per node
  and the counter `window.late_dropped` — and is **never counted in the open
  bucket**; a closed bucket is kept only while a value inside the bound can
  still reach it. No clock is involved: the bound moves with the data (D-f).
  `latenessMs: 0` keeps no closed bucket; a value in the open bucket is never
  late. A history fill recomputes from L1 in event-time order, has no
  stragglers, and is unaffected by the bound — so a straggler dropped live stays
  different from the fill for that bucket, by design.
- **A rollup counts a re-emitted bucket once.** A value that carries an upstream
  bucket key (`bucketStartMs`, e.g. a 1-minute window feeding a 5-minute one)
  is a view of that key: it **replaces** the earlier view of the same key in
  its bucket rather than joining it (D-g's per-key rule).
- **A `Worker` counts a re-emitted bucket once, too** (ENC-1840). Its
  accumulator keeps one entry per bucket key: a re-sent key replaces its entry
  (a new one is placed in key order), and the Worker re-emits that key **and
  every later key it holds**, since their running result changed with it. The
  merged output then equals a run that saw only the newer copy. Unkeyed values
  still append. The re-sends are bounded by the window's `latenessMs`. The
  joins (`Pack`, `Aggregate`) pair by bucket key (below); every other node
  keeps no state. `fn` still sees at most 1000 entries (`MAX_ACC`), the window
  ending at each output's own entry; the Worker holds 2000 so it can recompute
  those windows. A re-send more than 1000 entries back is dropped and counted
  in `worker.late_dropped`, never miscounted.
- **A join pairs a re-sent bucket with the other inputs' SAME bucket**
  (ENC-1847). `Pack` and `Aggregate` keep each input's keyed values per bucket
  key, so when one input re-sends a closed bucket its new value is joined with
  the other inputs' values for that bucket — not with whatever they hold now.
  A `Pack` with `emit: onBucketClose` re-emits the bucket once every field
  holds a value for it; with `onUpdate`, the record for a key takes each
  field's value *as of* that key (its value for the greatest key at or before
  it, so a field that skipped a bucket is carried forward, as combineLatest
  did), and a value for a key also re-emits the later keys whose record read
  it — each at an event time inside its own key. A rollup window *below* a
  join of windowed inputs is refused at build (ENC-1855): the inputs advance
  separately, so one can carry the rollup's clock ahead of the other's re-send
  by a gap nothing declares, and live would drop what a fill keeps. Roll up
  inside each input, before the join. When every input's values arrive in key order across all inputs,
  both policies behave exactly as before; when one input lags another (it
  closes a bucket after another input has moved on), the lagging bucket is no
  longer torn or lost but joined with the same bucket. An
  `Aggregate` whose inputs are all keyed keeps one tuple per key and re-emits
  it when any member is re-sent; a bucket one input never emits completes no
  tuple. An `Aggregate` with an unkeyed input (a raw source beside a window)
  keeps the old barrier: its output reports no keys, so it is unfillable. Each
  join keeps the newest 1000 keys per stream (`MAX_KEYS`, the reach of a
  `Worker`); a value for an older key is dropped and counted in
  `pack.late_dropped` / `aggregate.late_dropped`, never joined with the wrong
  bucket.
- **A rollup's period must be a whole multiple of the upstream grid.** A
  re-sent upstream bar carries the event time of its newest value, so with a
  period that does not divide evenly (60 s into 30 s or 90 s) it can land in a
  different bucket from its first copy and be counted twice. Such a
  `TumblingWindow` is refused at build.
- **Refused: several different values under one key into a per-key node.** An
  `Aggregate` forwards a tuple member by member, all under one bucket key
  (join-correctness SPEC Q5), and a multi-output `Tee` sends one input down
  every branch, as does a `Let` binding to its `Ref`s, wherever two of them meet
  again (a `Tee` or `Switch`; separate `Pack` fields do not), and a `Switch`
  with two or more keyed cases where one buckets for itself (its own source or
  its own window). Fed keyed
  input (even through a mid-chain `Listener`), each gives several values under one key,
  which a `Worker` or `TumblingWindow` cannot tell from a re-send. Such a tree
  is refused at build, naming the `Aggregate`/`Tee`. Use `Pack` (one record
  per bucket) instead, or roll up inside each input before the join (a window
  below a join of windows is refused too, ENC-1855). The check is structural, so a
  `Tee` whose branches can never both fire (two exclusive `Filter`s) is refused
  too. The refusal can be lifted once Q5 delivers a tuple as one unit.
- **A value with no event time (`eventTimeNs == 0`) is dropped**, with one
  `WARN` per window: it cannot be placed on the grid, and buffering it on a
  feed that stamps no time would grow without bound. **So a live source must
  stamp `Event::eventTimeNs` at ingress** — the reference/synthetic connectors
  here and krn-common's market connector (ENC-1767) do not yet, and until they
  do every window, `BucketTime` and `Interval` on them is silent.
- **It owns no thread and needs no pool.** The close runs inline on the thread
  that delivered the closing value (the request strand live, the ingress
  thread in a pool-less replay), so buckets reach downstream in order.

### JSON shape (pipeline stage)

`TumblingWindow` is a pipeline stage, not a tree-shaped node — it composes
via the standard `pipeline:[…]` array in `TreeBuilder` (each stage's
downstream is wired by the reverse-iteration in `buildForRequest`). It
takes no `child` / `input` key.

```json
{
  "streamKey": "NEXO",
  "field": "highPrice",
  "pipeline": [
    { "type": "TumblingWindow", "periodMs": 60000 },
    { "type": "VectorReducer", "fn": "max" }
  ]
}
```

Keys:
- **`periodMs`** (required, integer, > 0, ≤ `kMaxPeriodMs` = 4e12; a day or a week is fine, ENC-1898) — boundary period
  in milliseconds. `ms` is accepted as an alias.
- **`latenessMs`** (optional, integer, ≥ 0; default = the period) — how far
  behind the newest event time a value may be and still update its own closed
  bucket (ENC-1823). Anything that is not a non-negative integer is refused at
  build, never defaulted. `BucketTime` takes the same key.

### Emit shape

Each non-empty bucket produces one `StreamValue` whose `symbol` matches
the upstream scalar's `streamKey` and whose `value` holds the variant
alternative `std::vector<double>` containing the scalars accumulated
during the closed window, in event-time order (arrival order among equal
times; ENC-1823).

Since ENC-1280 the emit also carries **`StreamValue::bucketStartMs`** — the
epoch-ms start of the window it just closed (since ENC-1761, the event-time
bucket: `eventtime::bucketStartMs(index, period)`). It also carries
`eventTimeNs`, the latest event time among the values it buffered (ENC-1760).
`BucketTime` stamps its pulse the same way.

`bucketStartMs` is propagated unchanged by every value-transforming node
(`VectorReducer`, `Worker`, `Expr`, `Field`, `Pack`, `Aggregate`,
`AtomicAccessor`) and by the pass-through nodes (`Filter`, `Switch`, `Tee`,
`GroupSplit`), so it survives the whole pipeline to `ClientSession`, which
writes it on the `update` frame as an exact JSON integer. A value produced by
anything other than a bucketing window node carries `0` — "no bucket identity" —
and the wire key is then **omitted**, not sent as zero. See
`docs/ARCHITECTURE.md` §"Server replies" and
`specs/2026-09-20-timestamps-on-the-wire/SPEC.md` D9/D10.

Both nodes also **declare** that key (ENC-1763, chart-fill SPEC D-k): `time`,
ORDERED INT64 nanoseconds of event time, `eventTime`, grid = the period in ns.
The `subscribed` ack reports the key the outputs carry, followed along the
data path: a later window replaces an earlier one's key (a rollup reports the
outer grid), an `Interval` after a window drops it, and branches on different
grids merging into one output are refused at build, because an output has at
most one event-time key.
See `docs/ARCHITECTURE.md` §"Server replies".

### Empty-bucket semantics

If no upstream values arrived during a period, no emit fires for that
boundary. This is why `bucketStartMs` exists rather than a delivery counter:
a quiet bucket is a **gap** in the bar sequence, and a consumer counting frames
would silently shift every later bar one period early. Consumers that need a frame per boundary even on quiet markets
(e.g. a chart that should draw a "no-trade" gap rather than freeze) are
a future `EmitOnEmpty` config addition.

### Lifecycle

- Constructed via `std::make_shared<TumblingWindow>(period, downstream)`. No
  `start()`, no thread, no pool (ENC-1761 removed all three; before it the
  node ran a wall-clock timer thread, ENC-1080's ownership fix included).
- `shutdown()` sets a stopping flag and releases the downstream pointer and
  per-symbol buffers under the internal mutex; later `onValue` calls are
  no-ops. Dropping the last owning reference destroys the node outright.

## BucketTime and Interval

Pulse sources on the same event-time grid. Their upstream (the head
`Listener`, or a fan-in's clock) moves their clock. **One pulse per bucket that
had data**, sampled as of that bucket's last value and delivered when a later
value proves the bucket over (ENC-1761; Nick's ruling, 2026-12-01):

- **No look-ahead.** The value that closes a bucket belongs to the next one,
  and the Dispatcher has already written it to the store when it arrives — so
  the pull child (an `AtomicAccessor`) is sampled at *every* value, on the
  clock's thread (ENC-1335), and the bucket keeps its latest sample. A minute's
  bar shows that minute's last value, never the next minute's first. This
  holds when the timer is clocked on the ingress thread — fed by the head
  `Listener` or a join's clock, or anywhere in a pool-less / inline-drive
  replay. A timer placed *after* a push node (a `Worker`, say) in a live pooled
  session is clocked on the strand's executor, where the store may already hold
  a later tick; there the sample is "as of when the executor ran".
- **Empty buckets fire nothing**, exactly as `TumblingWindow` emits nothing for
  them. A gap of k boundaries is one pulse (the bucket that had data), so the
  work per value is bounded whatever the timestamp jump. Flat bars across a
  quiet stretch come from joining a heartbeat source — gaps are data problems
  first.
- Untimed values are dropped (one warning); a quiet final bucket stays open.
- **A late value** (ENC-1823). On `BucketTime`, a value in a bucket the clock
  has passed updates **that** bucket, never the open one: if it is the
  bucket's latest event, the bucket's sample is now this value's, so the
  bucket fires again at once under its own `bucketStartMs` (a pull child is
  sampled then, from the store the Dispatcher just wrote this value into); if
  a later event already sampled the bucket, its output is unchanged and
  nothing fires. The bound is `latenessMs` on the node, exactly as for
  `TumblingWindow` (default one period; older is dropped and counted in
  `window.late_dropped`). **Every sample reads each field as of the bucket's
  own last event time** (ENC-1841, Nick's ruling 2026-12-01: live equals the
  fill). `BucketTime` declares its lateness as a lookback on its pull child,
  and the `AtomicStore` keeps that key's raw-field versions by event time for
  that long. A straggler changes the as-of answer of every bar whose last event
  lies between it and the key's next version, so for a pull child **each of
  those kept bars re-fires**, oldest first (its own bucket also when it is that
  bucket's newest event), and the open bucket's pending sample is re-taken. A
  push child keeps ENC-1823's rule.
  **Builtin atomics** (`mean`, `sum`, …,
  ENC-1842) are read as of event time too: the Dispatcher keeps each field's
  history in event-time order (a straggler is inserted at its own time) and
  writes each builtin as a version at the history's newest time. A straggler
  changes a builtin as of its own time and every later one, so for a declared
  key the Dispatcher recomputes every version the store keeps from the
  straggler on, each over the last `taHistoryMax` entries at or before it, and
  every kept later bar re-fires. For that the history keeps, beside the last
  `taHistoryMax` entries, every entry inside the widest lookback declared on
  one of the field's builtin keys plus `taHistoryMax` before them (never more
  than `taHistoryMax` at one time, so an untimed stream stays at the cap). A
  tick's builtins are all written before any of its Listeners fire, so a clock
  on one field sees another field's builtins of the same tick. The recompute
  costs O(entries since the straggler × `taHistoryMax`) per subscribed builtin
  on the ingress thread: bounded by the lookback, not small. The pushed
  value of a builtin Listener is still the current value (over the newest
  `taHistoryMax` entries) stamped with the tick's own time. Under the flat key
  namespace every field of a symbol writes the same `<fn>` key, and the fill's
  version at a time is the **last write there that did not throw** (map order
  inside a tick, arrival order across ticks). So a straggler's recompute
  tries, at each time from its own on, every write there newest first, each
  over its own field's window up to it, and keeps the first that does not
  throw (ENC-1882: each history entry carries its arrival number). A
  namespaced key (`atomicKeyNamespaceByField`) has one writer, but the same
  rule picks its own earlier write at a time when a later one threw. A time
  where every write threw has no version, as in the fill; the store still
  remembers it (`noValueAt`), so the bars after it re-sample.
  `tests/dispatch/AsOfSharedBuiltinTest.cpp` checks every function in the
  registry, flat and namespaced, against the fill. Two limits remain, both
  only for a function that throws on some windows (no builtin does): a time
  holding more than `taHistoryMax` writes drops the oldest, so a fallback
  past all the later ones misses it; and a base version the store keeps
  below the lookback is not recomputed.
  **A late write the clock never sees** (ENC-1869) — a tick that carries the
  sampled field but not the clock's (a quote-only straggler under a trade
  clock), or a write to another symbol's key the child reads — still reaches
  the bucket: the pull child registers `BucketTime` as a watcher on every key
  it reads (`AtomicStore::watchVersions`, carried by the `AsOfDemand` the
  clock declares), and a timed write at or before the clock's latest event
  re-samples, at once, every kept bar it changes (same rule as above) and the
  open bar's pending sample. The write moves no clock and is no bar's event.
  **The re-sampled closed bars are delivered with the clock's next value**
  (manager ruling A, 2026-12-01), through the clock's own delivery path: no
  executor is handed down the tree and no timer is involved. So a bar
  corrected that way keeps its earlier view until the clock ticks again —
  exactly as a quiet open bar waits to close. A feed that may go quiet joins
  a heartbeat source (D-f, P1). A straggler that carries both fields reaches
  the bucket both ways; each bar it changes is still sent once.
  A sampled write whose own bucket is older than every bar the clock still
  keeps cannot correct that bar: like a clock value past the bound it is
  warned once and counted in `window.late_dropped` (ENC-1872); the kept bars
  it changes are still re-sampled. Each path counts its own drop, so a
  straggler that reaches the node both ways past the bound counts twice: the
  counter says that live diverged, not how many ticks did. Every
  re-fire replays the bar's pulse into a `Tee`'s push outputs too; a stateful
  push consumer must replace a re-sent bucket by key (M5, ENC-1840).
  **Computer-written atomics** (ENC-1843) are read as of event time too: a
  computer writes through `ComputeContext::setAt` (a value from its own tick)
  or `setVersions` (a value from earlier ticks, whose later versions it
  rewrites after a late tick, so every kept later bar re-fires), and declares
  it (`FillDeclaration::asOfWrites`). While any registered computer does not,
  the Dispatcher refuses the pull child's lookback, so the tree does not build
  (a `GroupSplit` child built later is refused and logged, and binds nothing);
  and while a lookback is live, a computer that does not is not instantiated
  for a newly seen event type, and `addComputer` refuses it: refused, never
  approximated.
  **Atomic providers** (ENC-1844): a pull child that falls back to a
  provider asks it as of the same time, the bar's last event time, re-fires
  included, when the provider registered an as-of resolve
  (`AtomicProviderRegistry::AsOfProviderFn`, whose header says what a provider
  owes for live = fill). A provider without one is read from its live state,
  as before, so a re-fired bar reads it as it is now. A change to a provider's
  state re-fires no bar by itself.
  **Live equals the fill, end to end** (ENC-1845). With all four kinds read as
  of the bar's own last event, ENC-1823's second known limit is retired: a
  straggler's field (one the newer ticks lack) no longer leaks into the open
  bar, and a re-fired closed bar no longer reads a field newer than itself —
  for raw fields, builtins, computer writes and as-of providers alike. Still
  not covered: a provider without an as-of resolve, and a provider whose state
  changes at a past time with no clock value or store write to re-fire a bar.
  `tests/dispatch/LiveEqualsFillGateTest.cpp` pins it: the same ticks through
  one real Dispatcher, live with stragglers inside the lateness (one feed and
  two feed connections, one lagging) and in event-time order, under
  `BucketTime` and (stragglers inside the open bar) `Interval`; the merged
  bars are identical and the fill equals an oracle computed from the ticks.
  It goes red when any one slice's mechanism is reverted.
  Limits of these slices: pre-epoch event times are not covered. (A lookback lives as long as its declarer and a key's versions are
  capped: ENC-1870.)
  `Interval` stamps no
  bucket, so it has no key to re-emit under: there a late value still joins
  the open bucket without moving its clock or its time backwards.

A `BucketTime` pulse carries the `bucketStartMs` of its bucket; an `Interval`
pulse carries none. Both carry the bucket's latest event time. `Interval`'s
grid is epoch-aligned too: a start-relative grid would move with wherever a
replay began. The cost of no look-ahead is one store read per value rather than
per period. Neither owns a thread or needs a pool.

**An `Interval`'s output may not be joined with another window's (ENC-1857).**
A join (`Pack`, `Aggregate`) pairs window outputs by bucket key. With no key it
can take an `Interval`'s value only as its latest, and which bucket that is
depends on when the Interval's clock last moved. On another clock (an `Interval`
behind its own `Listener`) it may already have closed bucket N+1 when the other
window hands N on: look-ahead. On the same clock it is N or N-1 by input order.
The build refuses such a join wherever the values meet. That includes a store read
at an `Interval`'s pulse (a join inside its child) beside another window. Use
`BucketTime` for every window input of the join, on one period. Values from one
`Interval` only still build: a join inside its child that reads only the
store, or two `Ref`s to one `Interval` binding. Two `Interval`s of one period
on one clock are refused too, although they would pair correctly. The check
cannot see that they share a clock, and on different clocks the same shape
reads ahead. `Interval` stays unkeyed on purpose (ENC-1823): `BucketTime` is the
keyed timer. Whether a window type is keyed is read from its output-key
declaration. A plugin window that builds through `tree::pulseChildDeps` and
`tree::markWindowHandsOut` is paired by key when it declares an event-time key,
and treated as an `Interval` when it declares none.

### Resource caps

Per-symbol buffer growth is capped by `MAX_SYMBOLS = 10000` (same
constant as `Worker`). A symbol that would push past the cap is dropped
with a single `WARN`-level log line; existing symbols continue to
accumulate.

## VectorReducer

A thin transform: receive one `StreamValue{symbol, vector<double>}`,
apply a reducer function from the shared `FunctionMap` registry, emit
one `StreamValue{symbol, double}` downstream. Synchronous (no timer
thread, no pool dispatch).

### JSON shape (pipeline stage)

```json
{ "type": "VectorReducer", "fn": "max" }
```

Keys:
- **`fn`** (required, string) — name of a registered reducer in
  `FunctionMap`. Resolved at build time via
  `FunctionMap::instance().getFunction(fn)`; unknown names produce a
  `runtime_error("VectorReducer: unknown fn '<name>'")` which
  `ClientSession`'s subscribe/validate `try { TreeBuilder } catch` chain
  surfaces to the WS peer as
  `{"type":"error","where":"validate","message":...}`.

### Available reducers

`VectorReducer` reuses the same `FunctionMap` registry `Worker` uses, so
every plain reducer that has shipped for `Worker` is usable here. The
built-in set (from `src/core/BuiltinFunctions.cpp`) includes at least:
`sum`, `mean`, `avg`, `max`, `min`, `first`, `last`, `count`, `median`,
`range`, `stddev`, `variance`, `spread`, `midpoint`, `product`.

### Input shape contract

`VectorReducer` is wired to consume `vector<double>` emits — primarily
from `TumblingWindow`. Inputs whose `StreamValue::value` variant holds a
different alternative (a scalar, an int, a string, a `vector<int>`) are
dropped with a single `Warn` line and no downstream emit fires.
Surface-it-loudly rather than reduce a synthetic 1-element vector that
would mask the upstream miswire.

### Lifecycle

- Constructed via `std::make_shared<VectorReducer>(fn, downstream)`.
- No `start()` is required.
- `shutdown()` clears `downstream_` under the internal mutex; further
  `onValue` calls early-return on the stopping flag.

## Composition: per-minute OHLC

Per-minute open / high / low / close candles are four `VectorReducer ←
TumblingWindow` expressions over the same scalar source. Each expression
produces one scalar per minute; the four scalars per minute feed a
compound buffer in embassy (per the saved-chart-slice work in
`specs/2026-05-07-saved-chart-slice`) to drive a candlestick chart.

```json
{
  "streamKey": "NEXO",
  "field": "lastPrice",
  "pipeline": [
    { "type": "TumblingWindow", "periodMs": 60000 },
    { "type": "VectorReducer", "fn": "first" }
  ]
}
```
→ Per-minute **open**: first tick price within each minute.

```json
{ "field": "highPrice",
  "pipeline": [
    { "type": "TumblingWindow", "periodMs": 60000 },
    { "type": "VectorReducer", "fn": "max" }
  ] }
```
→ Per-minute **high**: `max` of every `highPrice` observation in the
minute. (Use `field: "highPrice"` — `MarketTA`'s running OHLC already
maintains a per-tick high.)

```json
{ "field": "lowPrice",
  "pipeline": [
    { "type": "TumblingWindow", "periodMs": 60000 },
    { "type": "VectorReducer", "fn": "min" }
  ] }
```
→ Per-minute **low**: `min` of every `lowPrice` observation.

```json
{ "field": "lastPrice",
  "pipeline": [
    { "type": "TumblingWindow", "periodMs": 60000 },
    { "type": "VectorReducer", "fn": "last" }
  ] }
```
→ Per-minute **close**: last tick price within each minute.

Per-minute volume sum is the same shape with `field: "volume"` and
`fn: "sum"`. The four boundaries coincide (they share the event-time grid),
so the compound-buffer join downstream sees
all four scalars line up per minute, no jitter.

## Follow-up

The saved-chart-slice demo currently uses bare atomic keys
(`openPrice`/`highPrice`/`lowPrice`/`lastPrice`) — running OHLC over
`taHistoryMax` that updates per tick, not per minute. Switching its seed
back to `pipeline_json` subscriptions driven by these nodes is a
separate proposal (the embassy ferrying path already supports it). See
`specs/2026-05-12-krn-window-nodes/PLAN.md` "Out of plan" for context.
