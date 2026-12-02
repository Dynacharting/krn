# KRN Data Layer — L1 ClickHouse, krn as the only compute

**Design reference:** [`docs/data-layer.md`](../../docs/data-layer.md) (revision 3).
**Origin ticket:** ENC-1478. **Date:** 2026-10-14.
**Chart fill:** designed in the workspace record `specs/2026-12-01-chart-fill/SPEC.md`, at the
workspace root rather than in this repo (locked, rev 3.1; this SPEC is its "DL-SPEC"). It amends D9 (§2), settles Q1 and Q5, retires Q10 and Q15
(§5) and carries the B2 vs B1 verdict that D13 was waiting for. Its decisions are cited here as
"chart fill D-*x*". Pointer installed by ENC-1765.

---

## 0. TL;DR

Raw Databento **trades + mbo** (L3 per-order), **one symbol, seven days**, lands in a
single-node self-hosted ClickHouse **L1** store. No derived layers. ClickHouse is indexed
columnar **storage and selection only**; krn performs **100% of the computation** through
one implementation of every operator, shared by live, replay, chart fill and headless
research. A **shim** derives the minimal lossless `SELECT` from a krn manifest and streams
column blocks into krn with no row materialization.

The first deliverable is a **measurement**, not a feature: whether krn can consume rows as
fast as ClickHouse delivers them (`B2 ≥ B1`). Everything else is sized by that number.

---

## 1. Why

krn today has no history, no persistence and no replay. Three separate needs converge on
one layer:

1. **Replay / backtest** — run a graph over a past window.
2. **Chart fill** — a DynaCharting view attaches and needs historical bars; no such path
   exists today (`customer-layer/src/api/history.ts` is pipeline-build history, not market
   data).
3. **Headless research** — krn as a query engine transforming tables for research
   processes, outside DynaCharting entirely.

And the provider is changing: off DTN IQFeed onto Databento, with Databento Plus (live
TotalView) out of budget, so historical bulk pull into our own store is the only route.

The obvious design — compile a krn graph to SQL and let ClickHouse execute it — **is
refused**, see D1.

---

## 2. Locked decisions

**D1 — ClickHouse selects, krn computes. One implementation of every operator.**
A transpiler producing SQL for krn's math yields small numerical differences even when
correct: float accumulation order, bucket edge inclusivity, EMA seeding, NaN/empty-bucket
handling, timestamp tie-breaking. This system's business is reading differences of that
size as **signal**, so a discrepancy manufactured by the storage layer is
indistinguishable from an indication. A diff-based parity gate cannot rescue it — two
engines never agree bit-for-bit on floating-point aggregation, so the gate needs a
tolerance, and the tolerance *is* the noise floor. `docs/data-layer.md` §1.

**D2 — Only lossless selection may be pushed down, and a lint enforces it.**
Permitted: `WHERE` on `symbol`/`ts_event`/`provider_seq`, partition pruning, column
projection, `ORDER BY` matching the physical PK, `LIMIT` on a raw page only. Forbidden
without exception: aggregates, window functions, `GROUP BY`, time bucketing, any
expression in the projection list, computed `MATERIALIZED`/`ALIAS` columns. Enforced by
`krn_shim_sql_lint` at build time over the 272-entry request corpus — a structural
guarantee on query *shape*, not a numerical diff. §1.2–1.3, §5.4.

**D3 — Performance comes from transport, never from semantics.**
krn's per-value costs (a `std::string` symbol copy, a virtual call per node, a
`ThreadPool::post` hop per non-strand node, an `AtomicStore` write under a `shared_mutex`,
a rapidjson DOM at ingress) dominate at MBO rates. Removing them is **bit-identical by
construction** — same functions, same order, same arithmetic. Reimplementing any operator's
math in a form that changes accumulation order is a second implementation and is forbidden
by D1. §6.

**D4 — No derived layers. Projections are allowed and are not a layer.**
No L2, no rollup, no bar table, no feature store: research is ad hoc with no stable access
pattern, so a derived layer is a bet on queries nobody has written, and any *computed*
layer violates D1. ClickHouse projections (same data, second physical sort order) are an
index, not a model — deferred as pointless at one symbol. §8.1–8.2.

**D5 — Plain `MergeTree`; re-ingest by `DROP PARTITION` + reload.**
Not `ReplacingMergeTree`: its dedup is exact only on a unique sort key, and `book_events`
is not unique (one message yields a book mutation *and* a print), so a background merge
could silently delete a real row in a way indistinguishable from a gap. Dropping dedup
dissolves that hazard **and** avoids merge amplification on an MBO-sized table.
`gma.ingest_windows` is the authority on what is loaded. §8.6.

**D6 — The raw DBN files are retained; L1 is a rebuildable projection of them.**
Load-bearing, not hygiene: D5's reload must reload *from something*, and re-pulling from
Databento spends the plan allowance this architecture exists to work around. It also makes
a schema change a replay rather than a re-purchase, and protects a single un-replicated
local disk. If the files are ever not retained, `ReplacingMergeTree` with a provably-unique
`book_events` key becomes mandatory. §8.7.

**D7 — `symbol` is the ticker; `instrument_id` is retained; `gma.symbology` holds the
mapping.** DBN's `instrument_id` is dataset-scoped and reassignable while charts, manifests
and krn's `streamKey` all want `"AAPL"`. Keying L1 on `instrument_id` would make every
query a join and the store unreadable by hand. The mapping table goes in **now, at one
symbol, because it costs nothing now and cannot be retrofitted.** Ticker reuse after a
delisting is detectable via `valid_from`/`valid_to` and otherwise out of scope. §8.9.

**D8 — Prices are `Int64` at a fixed global 1e-9 scale.** Matches DBN exactly: no per-row
scale column, no per-symbol lookup on decode, an exact integer path with no double round
trip. `OrderBookManager`'s per-symbol tick stays a book-quantization concern. §C9.

**D9 — Operators key off event time only, and the three clock nodes are wall-clock today.**
`StreamValue` has no event-time field; `BucketTime`/`TumblingWindow` use
`system_clock::now()` + `wait_until` and `Interval` uses `cv.wait_for`. A 10-minute window
replayed through `TumblingWindow(60s)` yields **one** bar — a different *number* of outputs,
so no tolerance recovers it. `StreamValue` gains `eventTimeNs`; the window nodes gain
event-time drivers; the wall-clock thread survives in live mode only. `Interval` is defined
**live-only** and excluded from replay and research. §C1, §14.2.

*D9 amendment, 2026-12-01 — chart fill D-f: no wall clock, ever.* The event-time half stands
and has shipped (`StreamValue::eventTimeNs`, ENC-1760; the window nodes on event time, ENC-1761).
The live-mode wall-clock thread and "`Interval` is live-only" are **withdrawn**. No node reads the
wall clock, in live or in fill; time advances only on data, and a quiet bucket closes on a joined
heartbeat or time-message source chosen when the krn manifest is written, never on a timer.
`Interval` fires every N seconds of **event** time, so it is deterministic and fillable, and is no
longer excluded from replay or research. Nick: "we shouldn't ever use a wall clock... we are
entirely data-driven." See Q1 in §5.

**D10 — Warm-up depth is derived from the graph, and emission is one rule.**
The planner computes `effective = requested − warmup` by walking the graph for the deepest
history requirement, then **emit iff `ts_event >= requested.fromNs`**. A human setting
warm-up per request gets it wrong silently, in the direction of too little, producing output
that looks plausible and is warm-up garbage. §5.1, §C4.

**D11 — Ingest completeness is recorded, never inferred; an incomplete window fails.**
"Quiet market", "provider hole" and "not ingested yet" are indistinguishable in a plain
`SELECT`, and the third silently returns a flat market. `gma.ingest_windows` is written by
the ingest job and `IL1Store::isComplete` makes a query over an incomplete window **fail**
rather than answer short. Row counts cannot substitute: a quiet window and a missing window
have the same count. §8.8.

*D11 mechanism, as shipped by T2 (ENC-1480):* `gma.ingest_windows` (the DB is `krn` in
krn-data since ENC-1485, so `krn.ingest_windows`) is a plain-`MergeTree`, unpartitioned
**append-only transition log**: one row per state change of one window, never an update in
place, ordered by `(symbol, kind, from_ts, to_ts, updated_at)`. `updated_at` is a **write**
clock, `DateTime64(3)` with `DEFAULT now64(3)`, and `session_id` is deliberately not in the
key. A window counts only when its **newest row by `updated_at` is `state = 1`**, and the
request must be covered by the union of such windows; no row at all means not ingested, and
the query fails. The read rule, its tie rule (lowest state wins) and the one admissible count
(a count can refute a `state = 1` claim, never establish one) are krn-data
`docs/data-layer.md` §8.8. Today the rule is implemented once, as `krn::data::isComplete`,
called only by `krn_ingest verify`. `IL1Store::isComplete` is still a pure virtual with no
defined override, because the planner is not built. Why the engine is not
`ReplacingMergeTree(completed_at)`: §5, settled by measurement.

**D12 — trades + MBO puts every execution in the store twice; the planner refuses both.**
An execution is a `trades` row *and* MBO trade/fill records — two views, not duplicates, but
a graph reading both double-counts volume. `ObTradeEvent::bookNeutral` is the existing
live-path precedent. The planner already derives which `kinds` a graph touches and must
**refuse** a graph reading `trades` and `book_events` for the same symbol and window.
Reconciliation is a semantic choice masquerading as a convenience. §C13, Q15.

*D12 status, 2026-12-01 — the refusal stands; Q15 is retired by chart fill D-i.* No tree ever
reads both tables for one symbol and window. What D-i adds is the route for a tree that needs
both: it reads **MBO only** and derives its trades from the MBO executions (book-neutral, in
krn-common's record-to-`FeedEvent` adapter); a trades-only tree may read `trades`. The
MBO-derived trades parity check is deliberately light (Nick: "this is just experimental").

**D13 — Measurement precedes construction.** `B1` (rows/sec ClickHouse → krn, transport
only) and `B2` (rows/sec through the DAG) run before the shim, event time or any §6 change
is built. Target `B2 ≥ B1`. Neither needs event time, because a raw-scan benchmark uses a
non-windowed graph. Confound to design around: krn and ClickHouse share one machine and
compete for cores and page cache, so `B2 ≥ B1` can be satisfied for the wrong reason —
pinned cores or a sequential protocol, and a capped `max_server_memory_usage`. §14.

*D13 status, 2026-11-10:* B1 (ENC-1485, krn-data #5) and B2 steps 1–2 (ENC-1487, krn-data #4)
have run, **on the 2000-row real T5 sample only**. They give **no `B2 ≥ B1` verdict and no
transport choice**; both wait for a multi-granule sample, and B2 is re-measured after
ENC-1631. Numbers and scope: §5, *B1 and B2 on the T5 sample*.

*D13 amendment, 2026-11-30 — B2 step 4 is canceled (ENC-1626).* The B2 harness keeps steps
1, 2, 3 and 5; it has no step 4 and none is owed. Step 4 (interned `SymbolId`s on the value
path instead of ticker strings) was scoped at ~13–14h across krn and krn-data — four tickets,
not one — for an expected gain of a few percent: tickers fit `std::string`'s small-string
buffer, so the per-value "copy" is 32 bytes, not an allocation, and that gain would likely be
invisible on the sample. The real per-call cost the scoping found was not symbol-related —
`computeAndStoreAtomics` copying the whole listener map on every call — and that is already
fixed by ENC-1634 (copy-on-write listener snapshots, krn #118). Reopen only if a multi-granule
B2 profile shows symbol handling as a measurable share of the value path.

*D13 verdict, 2026-12-01 — **B2 < B1**, measured on three NVDA days (chart fill D-c, D-d).*
Quoted from krn-data `data/bench/b2-results-nvda-da161fc.md` (ENC-1750, krn-data #24, `9caedb1`)
and `data/bench/sql-baseline-nvda.md` (ENC-1751); the numbers are theirs, not re-derived here.
The multi-granule sample the 2026-11-10 status waited for is the NVDA `XNAS.ITCH` trades and mbo
of 2026-10-27, 10-29 and 11-05; B2 ran at krn `da161fc` (past ENC-1634) from the retained DBN,
under the shared bench lock and a load gate, with 1-thread rows on `taskset -c 2,3`. B2 does not
touch ClickHouse; the D13 caps were checked in force on the box's only server. ENC-1751's SQL ran
on L1 under those caps, with server threads pinned.

- **ENC-1750, the verdict:** "B2 < B1 on every day, graph and schema. ENC-1634 does not change
  that." On trades, B1 is **128–168×** faster than krn's best B2 step on the default graph and
  **733–923×** on the wide graph; on mbo, **5–36×** per record. "B2 ≥ B1" is therefore "out of
  reach by two to three orders of magnitude on trades while the graph keeps 1000-value
  histories". Outputs byte-identical on 24 of 24 timing rows; 60 of 60 falsifications red.
- **Where the time goes (ENC-1750 §5):** recomputing statistics over 1000-value windows on every
  record — the Dispatcher's builtins over each field's history (about 43% default, 83% wide;
  `median`'s sort alone 65% wide), the graph's `Worker(sum)` window (about 29% default) and the
  walk over every registered reducer (about 15% default). Delivery through the DAG, including the
  harness's capture sink, is about 9%. Even at a 1-value history, B1 is still about 94× faster.
- **ENC-1751, the yardstick:** ClickHouse SQL computing the same two-pass statistics runs at
  **parity with krn on the default graph (0.95–1.02×)** and **1.21–1.27× on the wide graph**
  (ENC-1750's figures against its own step 3; ENC-1751 quoted 0.98–1.02× and 1.26–1.27× against
  the older pin). ClickHouse's one-pass operators are **7×** and **2.2×** faster, at the cost of up
  to **1.6e-4** relative error, and they return 2.2e-6 for one window whose prices are all equal
  (true answer 0; krn gives 0). krn is within 3.5e-14 of the exact value. Every deterministic column is bit-identical on N/N rows.
- **What it means.** B1 only moves bytes; in ENC-1750's words, "most of the B2 vs B1 gap is the
  cost of recomputing over windows on every record". In ENC-1751's: "On equal algorithms, SQL is no
  faster than krn on the default graph and 1.26× on the wide graph, so no big speed gap argues
  against D1. SQL is 7× faster only with an operator whose answers differ from krn's at 1e-6. That
  is the D1 point: a second implementation of an operator is a second set of answers." The
  v1 bar is set by chart fill D-y (Nick, 16:08Z): "workable", i.e. B3 fill latency of **seconds,
  not minutes**, for a large region; "optimisations will come regardless of today's speeds".
- **Transport** (open in the 2026-11-10 status) was settled separately by B1 on the NVDA month,
  krn-data `data/bench/b1_nvda_results.md` (ENC-1662): "Use the native protocol."

**D14 — Two deployment profiles, so ClickHouse being required is not a contradiction.**
Research/ingest runs a single-node self-hosted ClickHouse by design; the client profile is
live-only or reads a central L1 over the wire with no local store. Parquet and DuckDB are
**dropped entirely** — DuckDB was the largest dependency in the design and existed only to
query Parquet. §C10, §15.

---

## 3. What changes in each repo

| repo | change | when |
|---|---|---|
| **workspace** | `tools/stack.sh up clickhouse` — rootless podman, single node, memory-capped | first slice (T1) |
| **krn** | `data/` → `krn_data` library: schema, Databento adapter, ingest, shim; `Dispatcher::onRecord`; benchmarks; later event time + `ReplaySource` + sinks | first slice + post-measurement |
| **embassy** | ~~seed `baseMs` from the fill window; pre-size `createBuffer`~~ | superseded: chart fill §3 |
| **treaty** | ~~wire change if Q1 resolves toward a second time basis~~ — Q1 resolved as amend, so there is no second time basis | superseded: chart fill §3 |
| **customer-layer** | ~~chart-fill request surface~~ | superseded: chart fill §3 |

The three deferred rows are owned by the chart fill SPEC now; its §3 and §6 hold their current
per-repo changes and tickets. They are struck rather than deleted so the dependency is visible.

Dependency direction is unchanged: `krn_data` depends on `krn_engine`; `krn_engine` depends
on neither it nor any connector. **Arrow and the ClickHouse client must never become engine
dependencies.**

---

## 4. Non-goals

- Any derived layer, rollup, bar table or feature store (D4).
- Transpiling krn graphs to SQL, in any form (D1).
- Vectorized or columnar re-implementation of any operator (D3).
- `SplicedSource`'s live half — nothing exercises it until Databento live exists.
- Live TotalView / Databento Plus.
- `quotes` (L1 top-of-book) population: no `mbp-1` in the plan; TOB comes from the
  reconstructed book.
- Sharding (§7) and projections (§8.2) — premature at one symbol.
- Chart fill (§10), including infinite scroll-back, which the current wire cannot express. *It is
  not a non-goal of the platform: it is designed in the chart fill SPEC, where a view may request
  any region of key space (chart fill D-b) over a generalised region wire.*
- Corporate actions, adjusted prices, symbol-change continuity.
- Retention, compaction, multi-provider merge.
- Parquet and DuckDB.

---

## 5. Open questions

Resolve before the ticket that depends on each. None block the first slice.

| id | question | blocks |
|---|---|---|
| ~~**Q1**~~ | ~~`bucketStartMs` under event time: amend `specs/2026-09-20-timestamps-on-the-wire` D9/D10, or carry both bases on the wire?~~ **SETTLED: amend** — chart fill D-f. Every window keys off the data; the wire carries the bucket key without assuming it is time; TOW D9/D10 are amended to match (workspace ticket ENC-1766). See the D9 amendment. | — |
| ~~**Q5**~~ | ~~Is bit-identical output promised for *all* graphs, or only those avoiding C11's execution-time-sampling case?~~ **SETTLED as chart fill D-o.** Bit-identity is the hard guarantee, parity-tested. Under D-f everything is data-driven, so the only determinism refusals left are anything that still touches a wall clock and anything that depends on multi-symbol interleaving (see also chart fill D-l's no-`event_time`-key rule and §2.4 item 1's undeclared-means-unfillable). A refused tree is **unfillable**, never filled approximately. Engine only: plugin parity is the plugin owner's (chart fill D-e). | — |
| **Q7** | Cross-symbol graphs (`by:"none"`, ENC-1292) cannot shard. Unsharded, or symbol-group shard, and who picks the group? | sharding |
| **Q8** | Long-interval fill: accept the raw scan, or one narrow exception to D4? | after B3 |
| ~~**Q10**~~ | ~~Chart fill depth at scene-init: accept bounded attach-with-N-bars, or change the wire?~~ **RETIRED** by chart fill D-b and D-z2: a view requests any region of key space it moves into, including before live data began, so there is no attach-time depth to bound; the recipe path that the question assumed keeps its frozen `baseMs` and gets no fill. Nick: "spot on". | — |
| **Q11** | Persist derived series as a cache? If yes, invalidation key is graph identity. | after B3 |
| ~~**Q14**~~ | ~~Databento client library, or decode DBN directly?~~ **RESOLVED by T4 (ENC-1482): decode DBN ourselves.** See Q14 below. | — |
| ~~**Q15**~~ | ~~Confirm the planner **refuses** a graph reading `trades` + `book_events` for one symbol/window (D12) rather than reconciling.~~ *T5's evidence stands: 157 of 157 `mbo` executions are also `trades` rows at the same `(ts_event, sequence)`.* **RETIRED** by chart fill D-i (and D-z2): no tree ever reads both tables for one symbol and window; a tree needing both reads MBO only and derives its trades from MBO executions. See D12's status note. Nick: "spot on". | — |

**Q14 — resolved by T4 (ENC-1482): we decode DBN ourselves; we do not link
`databento-cpp`.** The deciding number is dependency weight, and it is larger than it looks.
`databento-cpp` is a full client SDK requiring OpenSSL, zstd, nlohmann_json, cpp-httplib and
HowardHinnant/date — and since it delegated DBN decoding to the Rust `dbn` crate's C-FFI, a
**Rust toolchain** as well, inside a C++20/CMake project that vendors its dependencies under
`third_party/`. That is a much bigger step than Arrow was (§15.1: 17 MB, 45 s), and D14 has
just dropped Parquet and DuckDB *specifically* to keep the client profile small. What we
actually need is small and static: two packed PODs, 56 and 48 bytes, byte-identical across
DBN v1/v2/v3 (the vendor aliases `v1::MboMsg = v2::MboMsg = v3::MboMsg`), plus a 100-byte
fixed metadata block and one variable-length symbology section.

**Stated against it, honestly:** this is a wire format we do not own and now have to track —
a DBN v4 lands on us rather than on a vendor bump — and metadata/symbology is exactly where a
hand-rolled decoder goes wrong. Three mitigations, all in the build rather than in a comment:
the framing is **measured** against real vendor bytes committed at
`krn/data/tests/fixtures/dbn/` and cross-checked against `databento-cpp`'s own decoder-test
expectations; an unknown DBN version is **refused**, never guessed; and every declared
`Action` / `Side` / `RType` enumerator is asserted to be *accepted* as well as every
undeclared byte *refused*. **Two independent adversarial sweeps**, one by the implementer and
one by a separate session that did not write the code, put **42 mutations** through the
decoder. They found one real behavioural bug — the Fill aggressor-side flip leaking onto the
book-mutation row it also emits, which nothing asserted because no test checked the `side` of
an `Update` row — plus a bound asserted by its counter rather than its invariant, two decoded
fields no test could reach, one unreachable branch, and two comments describing mechanisms
that do not exist. All fixed; the bug's test was written red first. Every one of those
mutations is now caught. Also deliberately **not** in
`krn_data`: zstd. `.dbn.zst` is decompressed by ENC-1483's ingest job, and feeding a zstd
frame to the adapter is refused by name.

**Facts T4 settled by measurement, which §8.9 of the design doc had flagged as "from
memory":**

- **The exact DBN field names and record layout.** `RecordHeader{length, rtype,
  publisher_id, instrument_id, ts_event}` (16 bytes; `length` counts 32-bit words).
  `MboMsg{hd, order_id, price, size, flags, channel_id, action, side, ts_recv, ts_in_delta,
  sequence}` (56 bytes). `TradeMsg{hd, price, size, action, side, flags, depth, ts_recv,
  ts_in_delta, sequence}` (48 bytes) — note `action`/`side` sit *before* `flags` here and
  *after* it in `MboMsg`. `Action` is `A C M T F R N`; `Side` is `A B N`; prices are `int64`
  at 1e-9 with `kUndefPrice = INT64_MAX`. The names in
  `data/include/krn/data/DatabentoAdapter.hpp`'s `dbn` namespace are the vendor's own
  spellings.
- **Metadata framing.** `"DBN"` + a version byte + a `uint32` length, then a **100-byte**
  fixed block in every version (v1 spends 8 of it on a `record_count` and 47 on reserved; v2+
  spend 2 on `symbol_cstr_len` — 22 in v1, 71 after — and 53 on reserved), then
  `layout_length` (always 0) and the symbol / partial / not_found / mappings sections.
- **DBN v3 pads its metadata to an 8-byte boundary with zero bytes; v1 and v2 do not.** The
  committed v3 fixture carries exactly 7 such bytes and the v2 one carries none. Nothing in
  the design anticipated this and it is the kind of detail that makes a decoder read every
  record at a 7-byte offset.

**Still unverified, to be established by measurement rather than assertion:** whether
`instrument_id` is stable within a dataset-day (**T5 narrowed it, did not close it** — see
below); whether `ob::Provider` consults `isStale` before serving `ob.*` (post-measurement).
`book_events` sort-key uniqueness is **measured** — see T5's block, and at volume T6's
bullet below. And one T4 added:

- ~~**Does a DBN `Fill` arrive with a separate `Cancel`/`Modify` carrying the resting
  order's reduction?**~~ **RESOLVED by T5 (ENC-1483) against real MBO: YES — 91 of 91, so
  `fillReducesRestingOrder` stays `false`.** See T5's block below for the measurement. The
  original statement of the question is kept because the hazard it names is permanent for any
  future provider: DBN's own documentation says `Fill` "Does not affect the book", which
  implies yes; `ItchAdapter` does the opposite because ITCH has no such separate message and
  `routeOrderExecuted` must apply the reduction itself. **Applying both double-reduces the
  order; applying neither leaves phantom size**, and the public sample fixtures contain only
  `Cancel` records so it cannot be measured from them. The adapter defaults to DBN's contract
  (print only) and carries the alternative behind
  `DatabentoAdapter::Config::fillReducesRestingOrder`, with both branches tested. **T5
  (ENC-1483) must settle this against real MBO before the first ingest** — it is a wrong
  *answer*, not a cosmetic bug.
- ~~**Can `gma.ingest_windows` be `ReplacingMergeTree(completed_at)`, as revision 2 had it,
  with `FINAL` or a max-by-`completed_at` aggregate on the read path as the
  mitigation?**~~ **SETTLED by T2 (ENC-1480), measured on ClickHouse 25.3.14.14: NO.**
  `completed_at` is a *completion* clock, so the in-flight row a re-ingest writes carries
  `0`. After `(state=1, completed_at=T)` then `(state=0, completed_at=0)`, `SELECT state …
  FINAL` and the max-by-`completed_at` aggregate both return the stale `1`, and after
  `OPTIMIZE TABLE … FINAL` only `(1, T)` survives: the engine deletes the row that says "not
  loaded". The window then reads complete permanently and silently, which is D11's failure.
  The read-path mitigation does not mitigate it. Reproduced independently on the same
  server. The finding is scoped to that version; the shipped design does not depend on it,
  because nothing in the replacement dedups. What shipped is D11's mechanism note above. The
  reversal is a gate: krn-data `data/schema/check_no_compute.py` rejects `ingest_windows`
  with any engine but plain `MergeTree`, and its self-test carries the
  `ReplacingMergeTree(completed_at)` mutant. `gma.symbology` stays the one
  `ReplacingMergeTree`, with `ingested_at` as a genuine write clock.
- ~~**Does appending `action, order_id` to `book_events`' sort key earn its keep in granule
  skipping?**~~ **MEASURED by T6 (ENC-1484), scoped to NVDA, 3 days, XNAS.ITCH: NO. Keep
  `(symbol, ts_event, provider_seq)`.** The sample is Databento job `XNAS-20261117-4NJAJ5R9RQ`,
  schema `mbo`, days 2026-10-27, 2026-10-29 and 2026-11-05, ingested by krn-data `krn_ingest
  ingest --dbn-job` at `32a08f5` into a private ClickHouse 25.3.14.14. `verify` is green on
  all three `book_events` windows, at 7,010,872, 9,375,081 and 30,176,956 rows, **46,562,909
  in all**. The vendor's start-of-day snapshot is excluded, as ENC-1640 does.
  - **The triple is not unique, at volume as on MSFT.** 35,769,702 distinct keys over
    46,562,909 rows leaves **10,793,207 excess rows (23.2%)**. **20,569,835 rows (44.2%) sit in
    a colliding group**: 8,760,049 groups of two and 1,016,579 of three, with a **maximum
    multiplicity of 3** on every day. Per day the excess is 1,514,807 (10-27, reproducing
    ENC-1640's 1.51M), 2,265,689 (10-29) and 7,012,711 (11-05).
  - **Every colliding group is one venue message, in one of three shapes.** None is
    incidental:

    | shape (canonical actions) | groups | what it is |
    |---|---|---|
    | `Delete`+`Add` (MSFT's `CA`) | 8,760,030 | an ITCH replace as cancel-old + add-new, two `order_id`s; 6,068 keep the price |
    | `Trade`+`Trade`+`Delete`/`Update` (MSFT's `TFC`) | 829,604 + 186,975 | the print (`order_id` **0**), the fill (resting `order_id`) and the full or partial cancel (same resting `order_id`) |
    | `Trade`+`Delete`, one `order_id` | 19 | a cross execution with no `order_id`-0 print: 8 at 2026-10-27 20:00:00.520645910 (the 16:00 ET close), 4 at the 11-05 open and 7 at its close |

    Example `TFC` from 2026-10-27 at `15:00:00.311349942`, `provider_seq` 348975157: `T`
    oid 0, `T` oid 394285227 and `D` oid 394285227, all 25 @ 217.62. Example `CA` at
    `15:00:00.001808633`, seq 348943824: `D` oid 394265363 @ 218.97, then `A` oid 394266343
    @ 218.96.
  - **The 5-tuple `+ action, order_id` was unique on all 46,562,909 rows, maximum
    multiplicity 1 on each day.** The same query reports multiplicity 3 for the triple, so
    the instrument can see a collision. **This uniqueness rests on a vendor convention, not on
    the schema.** Inside a `TFC` group, the only thing separating the print from the fill is
    the print's `order_id = 0`. A provider that stamps the resting id on the print collides
    them. Report it as a sample property, never a key guarantee, and per D5 never as grounds
    for `ReplacingMergeTree`.
  - **Granules: the extended key prunes nothing more on any range scan.** Method: both keys
    on a **re-sort of the same rows**, not new data. `enc1484.be_k3` (current key) and
    `be_k5` (extended key) are the server's own `book_events` DDL with only `ORDER BY`
    changed, filled by `INSERT … SELECT` and merged to one part per day. `sum(cityHash64(*))`
    is equal across all three tables. Each scan is `SELECT * … WHERE symbol = 'NVDA' AND
    ts_event` in range, read from `EXPLAIN indexes = 1` and `system.query_log`:

    | scan | key | PK granules | read_rows | result rows |
    |---|---|---|---|---|
    | 5 min, 11-05 14:30 (the open) | triple / 5-tuple | 85 / 85 | 696,320 / 696,320 | 693,493 |
    | 5 min, 10-27 17:00 (midday) | triple / 5-tuple | 8 / 8 | 65,536 / 65,536 | 61,775 |
    | 1 hour, 11-05 14:30 | triple / 5-tuple | 872 / 872 | 7,032,192 / 7,032,768 | 7,025,089 |
    | 1 day, 11-05 | triple / 5-tuple | 3,738 / 3,742 (all) | 30,176,956 both | 30,176,956 |
    | 5 min + `order_id = X` | triple / 5-tuple | 85 / 85 | 696,320 / 696,320 | — |

    The 576-row and 4-granule differences are adaptive-granularity mark placement, not
    pruning. The structural reason this cannot change is that `ts_event` is nanosecond and
    near-unique per granule, so a column after it in the key can narrow nothing except an
    exact-instant probe. That includes `order_id`: `EXPLAIN` shows `order_id` in the
    condition and still 85 of 3,742 granules. No read pattern this layer has is an
    exact-instant probe.
  - **Cost of the extended key, from the same re-sort:** +14 marks over 5,779, compressed
    591,574,438 → 593,176,667 bytes (**+0.27%**), and resident primary-key bytes 52,077 →
    52,203. The `INSERT … SELECT` was 2.5 s / 3.2 s / 11.3 s with the triple against 3.1 s /
    3.9 s / 11.1 s with the 5-tuple, one shot each. Timings carry the shared box's load
    (1-minute load average 9.9–12.1 on 16 cores, other agents benchmarking), so read them as
    "no visible difference" and nothing finer. Granules and read rows are deterministic.
  - **Recommendation: no key change.** The extended key costs a little and buys no skipped
    granule. The uniqueness it adds is worth nothing under D5's plain `MergeTree`, and it is
    convention-dependent besides. krn-data's DDL stays as shipped. Its `SORT KEY` comment
    ("Adding the two columns back is a one-line change IF T6 says they earn their keep") now
    has its answer. Updating that comment is a krn-data ticket, not part of this one.

**Facts T5 (ENC-1483) settled by measurement, against the real Databento sample Nick
pulled** — `XNAS.ITCH`, `MSFT`, `mbo` + `trades`, requested `2022-06-10 12:30:00–14:00:00
UTC`, `limit: 1000`, CSV with `pretty_px: false` / `pretty_ts: false`. The files live at
`~/market-data/databento/XNAS.ITCH/MSFT/20220610/`, **outside every git working tree**,
because §14.2 names committing Databento data a redistribution question not worth answering.
Driven by `krn_ingest`, which transcodes CSV → the vendor's own PODs → **real DBN** via the
byte-for-byte-verified `DbnEncoder`, retains the `.dbn` beside the CSVs (D6), and decodes it
back through ENC-1482's adapter. One mapping to canonical form exists and it is the adapter's
(D1).

- **`Config::fillReducesRestingOrder` is `false`, and the default is now MEASURED.** **91 of
  91** `F` records are accompanied by a `C` for the **same `order_id`** at the same
  `(ts_event, sequence)` — the shape is `T`, `F`, `C` in one message group. The venue emits
  the resting reduction itself, so applying the fill as a second reduction double-reduces on
  **100%** of fills. T4's open question, the one flagged as "a wrong *answer*, not a cosmetic
  bug", is closed in the direction DBN's own documentation implies.
- **`ts_recv == ts_event + ts_in_delta`, 1000/1000, both kinds.** `ts_recv` is derivable and
  `ts_in_delta` is exactly the gateway delta, which supports §8.3 confining `ts_recv` to
  diagnostics. (Beware measuring this with `awk`: these are 19-digit integers, past 2^53, and
  floating-point arithmetic reports ~20% false mismatches. Measured exactly in Python and in
  C++.)
- **`book_events`' sort key is NOT unique, and this is T6/ENC-1484's number: 676 distinct
  `(symbol, ts_event, provider_seq)` over 1000 rows — 324 rows share a key with another
  row.** `trades` is 1000 distinct over 1000. The cause is visible in the first three lines of
  the file: one DBN message group yields a trade print, a fill and a cancel, all three
  carrying one `ts_event` and one `sequence`. **D5's plain `MergeTree` is therefore
  load-bearing on real data, not defensive** — a `ReplacingMergeTree` on this key would
  collapse 324 real rows in a way indistinguishable from a gap (C12). T6 owned the *second*
  half of its question: whether adding discriminating columns to the key earns its insert
  cost. **T6 (ENC-1484) has since measured both halves at volume:** 23.2% excess rows over
  46.6M NVDA rows, and no granule gained by the extended key. See the T6 bullet in the
  unverified-facts list above.
- **`instrument_id` is constant at 7370 across the window — and this does NOT close the
  dataset-day question. Scoped, not settled.** The delivered data is 68 seconds of `mbo` and
  22 minutes of `trades` (next bullet), nowhere near a dataset-day, and reassignment is a
  between-days event. The full-day question still needs a full day.
- **D12/C13 is real and total: 157 of 157 `mbo` `action='T'` records appear in `trades` at the
  same `(ts_event, sequence)`.** Every execution is in the store twice, so the planner's
  refusal of a graph reading `trades` and `book_events` for one symbol and window (Q15) is
  load-bearing. This is the evidence for recommending **refuse**.
- **Action mix, and what it does NOT exercise:** `mbo` is `C` 407, `A` 345, `T` 157, `F` 91 —
  **no `M` and no `R`**. `trades` is `T` 1000. **The replace and clear/epoch-bump paths are
  unexercised by real data**; only the synthetic branches in `DatabentoAdapterTest` cover
  them. Stated plainly rather than implied by an absence. Canonically the 1000 `mbo` records
  become `Add` 345, `Delete` 402, `Update` 5 (the five partial cancels), `Trade` 248
  (= 157 `T` + 91 `F`). `side` `N` appears on 65 `mbo` rows (all `Trade`, all carrying
  `kGmaFlagSideUnspecified` at the time; `Side::None` since ENC-1494, below) and on 546 of 1000 `trades` rows (all `Aggressor::Unknown`).

**And three facts T5 found that nothing in the design anticipated:**

- **⚠ THE PULL IS TRUNCATED, AND `ingest_windows` MUST RECORD THE DELIVERED WINDOW, NOT THE
  REQUESTED ONE.** Both jobs carried `limit: 1000` and returned exactly 1000 records, so the
  delivered data is a **prefix**: `mbo` spans `[12:30:01.100846675, 12:31:09.372036574]` —
  **68.3 seconds** — and `trades` spans `[12:30:01.100846675, 12:52:21.448758549]` —
  **22.3 minutes**. Recording the requested `[12:30, 14:00)` as complete would be the §8.8
  failure *in the one table that exists to prevent it*: a research run over 13:00–13:30 would
  read complete and get a flat market. So the job records
  `[requested_start, last_ts_event)` when `records == limit`, and
  `[requested_start, requested_end)` otherwise. Two clauses are deliberate: **`from_ts` is the
  requested start, not the first record's `ts_event`** — the vendor delivers everything from
  `start`, so a quiet opening second is *data*; and **`to_ts` is the last `ts_event`
  EXCLUSIVE, not `+1ns`** — the cut may have landed inside a group of records sharing one
  instant (ten records carry `mbo`'s last `ts_event`) and the file cannot say whether it did,
  so the possibly-partial final instant is dropped from the *claim* while its rows are still
  inserted. **Truncation is detectable at all only because `limit` is written into the
  retained DBN's metadata block**, which is what makes the D6 reload self-sufficient.
- **`gma.gaps` cannot be populated from a symbol-filtered pull, and zero rows is the honest
  answer.** §8.8 detects a provider hole as "a seq discontinuity", but Databento's `sequence`
  is the **venue's**, not the symbol's: consecutive MSFT records step
  `11404021 → 11404028 → 11423666`. `provider_seq` is **monotonic** within
  `(session_id, symbol)` exactly as §8.3 says — sorted, 1000/1000, both kinds — but it is not
  **contiguous**, and gap detection needs contiguity. A gap row per jump would have
  manufactured hundreds of phantom holes per kind, each of which a research run joining `gaps`
  reads as "there was no data here" — the same wrong-answer class the table exists to prevent.
  A real detector for a filtered pull needs an unfiltered channel feed or the vendor's
  `condition.json` (which for 2022-06-10 reads `available`). **New ticket, not a line in
  T5.**
- **Two batch jobs extracted into one directory leave ONE `metadata.json`, and it is silently
  the wrong one for one of the two CSVs.** Each vendor zip carries its own; the `trades` job's
  was overwritten on extraction, so the surviving file describes the `mbo` job. Since
  `start`, `end` and `limit` are exactly what `ingest_windows` forms its claim from, the job
  **refuses** a `metadata.json` whose `query.schema` does not match the CSV being read, and
  prints the `unzip -p` command that extracts per-job sidecars. It refused on the first run.

**§8.10's codec question is NOT answerable from this sample, and the reason is structural.**
1000 rows per table is under ClickHouse's `min_bytes_for_wide_part` (10 MB), so both parts are
**Compact** — one file for all columns — and `system.parts_columns` reports **0 compressed
bytes per column**. Whole-part ratios are `book_events` 70,099 → 16,322 (4.29×) and `trades`
54,090 → 14,884 (3.63×), and at this size those are dominated by per-column codec headers and
say nothing about §8.10's claim that `order_id` will dominate the table. Same reason B1/B2 are
not reported here (D13, ENC-1485/ENC-1487): fixed costs dominate.

**B1 and B2 on the T5 sample — ENC-1485 (krn-data #5) and ENC-1487 (krn-data #4).
Sample-scoped: no `B2 ≥ B1` verdict, no transport choice.** Input is the 2000-row real T5
sample above, repeated as iterations: B1 reads both tables (1000 rows each) and B2 drives the
1000 `trades` rows. Full tables: krn-data `docs/data-layer.md` §14.3 and the two tickets'
comments.

- **B1: native and HTTP `ArrowStream` are within noise.** About 0.7M rows/s cold and
  0.86–0.91M warm, with each arm inside the other's p10–p90 band in every cell. HTTP carries
  ~23–27% more wire bytes, and clickhouse-cpp makes ~2.3× the allocations per block. At
  ~1.1–1.5 ms per query the figure is per-query fixed cost, not a streaming ceiling.
- **B1's block-size sweep collapsed.** ClickHouse 25.3 does not split a granule below
  `max_block_size`, so every size from 64 to 65536 returned one 1000-row block per query.
  "Where block size stops helping" cannot be answered from this sample.
- **B1's "cold" is `posix_fadvise(DONTNEED)` eviction, read back with `mincore` as 0 resident
  pages — not `drop_caches`** (root only), so dentries, inodes and the device cache stay warm.
- **B2: `onRecord` is ~1.02× JSON `onTick`.** About 54k rows/s with 16 pool threads and 67k
  with 1, byte-identical in 399 of 399 comparisons, 4 of 4 falsifications red.
- **⚠ The B2 numbers predate ENC-1624.** The krn-data engine pin (`ca544ec`) still appended
  each value to history and recomputed atomics once per Listener, which ENC-1624 removed. B2
  is re-measured after ENC-1631 bumps the pin. *(These are the T5-sample figures; the NVDA
  re-measure at a pin past ENC-1624 and ENC-1634 is ENC-1750, in D13's verdict note.)*
- ~~**Open until a multi-granule sample exists:** the transport choice (design doc §5.2) and any
  `B2 ≥ B1` comparison (D13).~~ **Both answered on NVDA:** transport by ENC-1662 (native), and
  `B2 < B1` by ENC-1750 and ENC-1751. See D13's verdict note.

**Q-level: `session_id` reuse on re-ingest — RULED, and the first answer was wrong.**
Assigned to T5 from ENC-1480.

> **A re-ingest reuses its `session_id`, and `session_id` is the identity of the retained DBN
> file rather than a per-run counter: `FNV-1a-32` over the whole `.dbn`, forced non-zero.**

The same bytes give the same number on every machine, every rebuild and every reload; a
*corrected* pull is different bytes and therefore a different session, which is the only case
where the distinction is real. The reasoning is D6 and D5: D6 makes L1 "a derived, rebuildable
projection of the raw DBN files", and a projection whose output changes when rebuilt from
unchanged input has a hidden input — a per-run counter is exactly that. D5's re-ingest and
ENC-1487's bit-identical assertions both fail on the `session_id` column alone if a reload
renumbers it. And the adapter's own note that `provider_seq` is "stable across a re-download,
which is what makes re-ingest converge and the splice's dedup exact" is about the **pair**
`(session_id, provider_seq)` (§8.3); a fresh `session_id` each run makes the stable half
useless.

**The first version derived it from the vendor `job_id`, and that was a bug caught by running
it:** the `job_id` is in `metadata.json` and is **not in DBN at all**, so the pure D6 reload —
which reads only the retained file — produced a *different* `session_id` from the run that
created the file, i.e. the reload's rows differed from the originals in exactly the column
meant to prove they did not. The `job_id` stays on every `ingest_windows` and `symbology` row
as `source_ref`; it is provenance, not identity. **Verified after the fix:** `ingest` re-run,
`reload` (DBN only, no CSV) and a hand `DROP PARTITION` followed by `reload` all produce
**bit-identical** rows — `sum(cityHash64(*))` equal across all four states, both tables.

**A correction to §8.8 that no answer to the `session_id` question rescues.** §8.8 calls
`(symbol, kind, from_ts, session_id)` "unique by construction". **That is false under every
answer.** ENC-1480 made the table an append-only transition log, so one window and one session
write at least two rows (`state=0` then `state=1`) and a failed run writes three — observed on
this ingest as exactly **4 rows for 2 windows**. The claim dates from revision 2's
one-row-per-window `ReplacingMergeTree` and was voided by the rewrite that replaced it. What
makes the table readable is the **read rule**, never uniqueness. §8.8 is amended.

**A residual hazard T5 measured and could not close in the schema.** The DDL's invariant block
makes maintaining `ingest_windows` across a `DROP PARTITION` a **code obligation of the ingest
job** — it writes a `state=3`/`state=0` row first. A `DROP PARTITION` typed at the server by
hand bypasses that entirely, and when it was, `isComplete` for the in-window request returned
**COMPLETE over an empty table**, with every coverage probe still green because the rule was
behaving correctly over a table that had been lied to. There is no foreign key and no trigger
that can prevent it. `krn_ingest verify` now carries the one sound counter-check — **a count
cannot *establish* completeness (D11), but it can *refute* a claim**: a `state=1` window
claiming `rows_inserted > 0` whose range holds **zero** rows is not quiet, it is a lie. That
check was observed red on exactly that condition and green after `krn_ingest reload`.

~~**One gap T4 found in ENC-1481's schema, reported rather than patched around:**
`BookRecord::side` is two-valued (`Bid`/`Ask`) and `gma.book_events.side` is its `UInt8`, but
DBN's `Side` is three-valued and `Side::None` is normal on a `Trade` record from a venue that
does not report an aggressor. `TickRecord` is fine — `Aggressor::Unknown` exists — but
`BookRecord` has no aggressor field and no "no side". The adapter marks such a row with
`kGmaFlagSideUnspecified` in the free high byte of `flags`, which is lossless and asserted;
the real fix is for `BookRecord` to carry an `Aggressor` for `BookAction::Trade` rows, or for
`side` to mirror DBN's three values.~~ **SETTLED by ENC-1494 (krn-data #12, `785b95e`): both
fixes shipped.** `Side` is `{ Bid = 0, Ask = 1, None = 2 }`, and `BookRecord` carries its own
`aggressor` (`Aggressor::Unknown` on every action but `Trade`). `side` now has one meaning:
the **resting** side on every row, a print's passive side included, and `None` when the
venue gave none. A default-constructed `BookRecord` is `Side::None` / `Aggressor::Unknown`, so
an unset field cannot read as a bid. `gma.book_events` (`krn.book_events` in krn-data) gained
an `aggressor` column, and `kSchemaVersion` is 2. The flag bit 0x0100, `kKrnFlagSideUnspecified`
in krn-data, is retired rather than reused: the adapter's high byte of `flags` is always 0.
An L1 loaded under the old shape is reloaded from the retained DBN (D6), not migrated in
place. On the real T5 sample every `T` with a side has an `F` at the same `(ts_event,
sequence)` with the opposite side, 91 of 91, so both rows of one execution carry the same
`side` and `aggressor`; the 65 `T` rows with side `N` have no `F` and get `Side::None` and
`Aggressor::Unknown`. Related and deliberate: `BookAction::Trade` rows are
**unconditionally book-neutral** — DBN's own documentation for both `Action::Trade` and
`Action::Fill` is "Does not affect the book" — which is why `gma.book_events` needs no
`book_neutral` column: for a DBN-fed table the value is a constant. State that as **this
adapter's decision**, though, not as a property inherited from the ITCH model: `bookNeutral`
defaults to `false` in `FeedEvent.hpp`, and `WsFeedClient.cpp:385-387` has a live
`!e.bookNeutral` branch that *does* consume the book, so a non-neutral trade is representable
and is what a feed whose print *is* the book mutation would use. Both of `ItchAdapter`'s
production emission sites set the flag; that is the narrower true claim. A future non-DBN
provider has to state its own answer rather than inherit this one.

A related defect this work introduced and then fixed, because it is the cost of the column
`BookRecord::side` is: that column ~~means~~ meant, until ENC-1494, the **resting** order's
side on Add/Update/Delete/Clear and the **aggressor**'s on a `Trade` row. `ItchAdapter` cannot mix
them — its `ObUpdateEvent`/`ObDeleteEvent` carry no side at all, and only `ObTradeEvent` gets
the flipped aggressor — but this adapter added the column, so it owns the separation. The
first version flipped one variable before dispatch, so a `Fill` under
`fillReducesRestingOrder` stamped the aggressor onto the `Update`/`Delete` row it also emits.
`DbnActionMappingTest.EveryBookMutationRowCarriesTheRestingSide` is the gate; before it
existed, inverting the side of *every* mutation row left the whole suite green.

---

## 6. Ticket breakdown

Nine tickets to a measured answer. One repo each, ≤5h each, dependency-ordered.
The 21-ticket plan in revision 2 of the design doc is the **post-measurement** plan.

| # | id | title | repo | est | deps |
|---|---|---|---|---|---|
| T1 | ENC-1479 | `[workspace] tools/stack.sh up clickhouse` — rootless podman single-node L1 | workspace | 3 | — |
| T2 | ENC-1480 | `[krn] L1 DDL` — trades, book_events, book_snapshots, symbology, ingest_windows, gaps | krn | 3 | T1 |
| T3 | ENC-1481 | `[krn] krn_data skeleton` + canonical Schema.hpp + CMake target | krn | 4 | — |
| T4 | ENC-1482 | `[krn] Databento DBN adapter` — trades + mbo → canonical batches | krn | 5 | T3 |
| T5 | ENC-1483 | `[krn] ingest job` — 7d/1symbol → L1, retain DBN, completeness rows | krn | 4 | T2, T4 |
| T6 | ENC-1484 | `[krn] measure book_events sort-key uniqueness` against real MBO | krn | 2 | T5 |
| T7 | ENC-1485 | `[krn] B1 benchmark` — ClickHouse → krn transport, native vs HTTP — **Done**, krn-data #5 | krn-data | 4 | T5 |
| T8 | ENC-1486 | `[krn] Dispatcher::onRecord` — non-JSON ingress | krn | 4 | T3 |
| T9 | ENC-1487 | `[krn] B2 benchmark` — rows/sec through the DAG — **Done** (steps 1–2), krn-data #4 | krn-data | 5 | T7, T8 |

Follow-ups filed by T7/T9:

| id | title | repo | est | deps |
|---|---|---|---|---|
| ENC-1624 | ingest appends to history and recomputes atomics once per Listener — **Done**, krn #112 | krn | 2 | — |
| ENC-1625 | B2 step 3 — inline DAG drive | krn | 4 | ENC-1631 |
| ENC-1626 | B2 step 4 — interned symbols on the value path — **Canceled** 2026-11-30, see D13 | krn | 4 | ENC-1631 |
| ENC-1627 | B2 step 5 — store-write elision | krn | 4 | ENC-1631 |
| ENC-1628 | a `FieldSource` for BookRecords, so B2 can drive the mbo half | krn-data | 3 | — |
| ENC-1629 | `check_no_compute.py` ignores `STACK_PORT_OFFSET` | krn-data | 1 | — |
| ENC-1630 | record the sample-scoped B1/B2 results in this SPEC | krn | 1 | T7, T9 |
| ENC-1631 | bump the engine pin past ENC-1624 and re-measure B2 steps 1–2 | krn-data | 2 | ENC-1624 |

Critical path: T1 → T2 → T5 → T7 → T9. T3/T8 and T1/T2 parallelise.
