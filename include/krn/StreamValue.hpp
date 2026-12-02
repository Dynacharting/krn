#pragma once
#include <cstdint>

#include "krn/KeyValue.hpp"

#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace krn {

// Forward declarations first — ArgType, ArgValue, and RecordField form a
// recursive cycle.
//
// std::vector may be *instantiated* on an incomplete element type, but the
// element must be complete before any member of that specialization is
// referenced ([vector.overview]). Two members below sit on opposite sides of
// that line, and the difference is why this header only ever failed under one
// compiler:
//
//   * ArgType's `std::vector<ArgValue>` alternative is fine. Its members are
//     members of a class template, so their point of instantiation is deferred
//     to the end of the translation unit — by which time ArgValue is complete.
//
//   * Record's `std::vector<RecordField>` member is not. Naming Record as a
//     std::variant alternative makes variant query Record's special member
//     functions; if those are *implicitly declared* they get defined right
//     there, and their definitions reference std::vector<RecordField>'s copy,
//     move and destroy members while RecordField is still incomplete. That is
//     ill-formed (no diagnostic required). libstdc++ under g++ happens to
//     accept it; clang rejects it with 13 errors — see ENC-1073.
//
// The fix is to declare Record's special members here and default them below,
// once RecordField is complete. variant then has real declarations to reason
// about and instantiates nothing early, so no vector<RecordField> member is
// referenced before its element type is complete.
struct ArgValue;
struct RecordField;

// Keyed record/map value (ENC-642): an insertion-ordered set of named fields —
// the structured value type that lets one pipeline carry e.g. an OHLC candle
// instead of N parallel scalar pipelines re-joined downstream. Records are
// small by construction (a handful of fields), so lookup is linear. Insertion
// order is preserved so serialization is deterministic and mirrors the order
// the fields were packed.
struct Record {
  std::vector<RecordField> fields;

  // Declared, not defined: the definitions are further down, after RecordField
  // is complete. Do not replace these with implicit or in-class-defaulted
  // members — that reintroduces the ENC-1073 clang failure described above.
  Record();
  Record(const Record&);
  Record(Record&&) noexcept;
  Record& operator=(const Record&);
  Record& operator=(Record&&) noexcept;
  ~Record();
};

// ArgType: the value carried on every pipeline edge. `std::vector<ArgValue>` is
// a positional (heterogeneous) array; `Record` is a keyed object.
using ArgType = std::variant<
  bool,
  int,
  double,
  std::string,
  std::vector<int>,
  std::vector<double>,
  std::vector<ArgValue>,
  Record
>;

// Wrapper that closes the recursion: an ArgValue *is* an ArgType, letting
// arrays/records nest arbitrarily.
struct ArgValue {
  ArgType value;

  ArgValue() = default;
  ArgValue(const ArgType& val) : value(val) {}
  ArgValue(ArgType&& val) : value(std::move(val)) {}

  // Enable implicit conversion from any ArgType alternative.
  template <typename T,
            typename = std::enable_if_t<!std::is_same_v<std::decay_t<T>, ArgValue>>>
  ArgValue(T&& val) : value(std::forward<T>(val)) {}
};

// One named field of a Record. Defined after ArgValue so its ArgValue member is
// complete here.
struct RecordField {
  std::string name;
  ArgValue    value;
};

// ----- Record special members (RecordField is complete from here on) -----
//
// std::vector<RecordField>'s members are first referenced here, which is
// exactly what [vector.overview] requires.
inline Record::Record() = default;
inline Record::Record(const Record&) = default;
inline Record::Record(Record&&) noexcept = default;
inline Record& Record::operator=(const Record&) = default;
inline Record& Record::operator=(Record&&) noexcept = default;
inline Record::~Record() = default;

// ----- Record helpers (ArgValue/RecordField are complete from here on) -----

// Returns a pointer to the named field's value, or nullptr if absent.
inline const ArgType* recordFind(const Record& r, const std::string& key) {
  for (const auto& f : r.fields)
    if (f.name == key) return &f.value.value;
  return nullptr;
}

// Inserts or overwrites a field. On overwrite the field keeps its original
// position; new fields are appended (insertion order preserved).
inline void recordSet(Record& r, const std::string& key, ArgType val) {
  for (auto& f : r.fields)
    if (f.name == key) { f.value.value = std::move(val); return; }
  r.fields.push_back(RecordField{key, ArgValue{std::move(val)}});
}

// Core value for computation — carries a stream-key + computed value through the
// node pipeline.
//
// `bucketStartMs` (ENC-1280, SPEC specs/2026-09-20-timestamps-on-the-wire D9/D10)
// carries the *identity of the bar this value belongs to*: the epoch-ms start of
// the epoch-aligned bucket that closed when the value was produced. It is
// stamped by the two bucketing window nodes (`TumblingWindow` and
// `BucketTime`) from the bucket of EVENT time the data closed (ENC-1761,
// `krn/nodes/EventTimeGrid.hpp`; it was the wall clock before), and every
// value-transforming node copies it through so it survives to the responder.
//
// **0 means "no bucket identity"** — the stream is not bucketed (the raw
// `Listener`→`Responder` path, `Interval`, a `Dispatcher` push) and therefore
// declares no time basis at all (D7's corollary). It is never a 1970 epoch, and
// `ClientSession` omits the wire key entirely when it is 0 rather than sending a
// meaningless zero.
//
// StreamValue stays an **aggregate** — a default member initializer does not
// change that in C++20 — so every existing `StreamValue{sym, val}` braced-init
// site compiles unchanged and value-initialises this member to 0.
//
// `eventTimeNs` (ENC-1760, SPEC specs/2026-12-01-chart-fill D-f) is the
// DATA's own time for this value: epoch nanoseconds of the event that produced
// it, never a reading of any clock. It is set once, at ingress, from the
// caller-supplied event timestamp (`Event::eventTimeNs` on `onTick`, the
// `eventTimeNs` argument of `onRecord`) and every node that derives a value
// carries it forward:
//
//   * a value derived from ONE input (Worker, Expr, Field, VectorReducer, a
//     pass-through) carries that input's event time;
//   * a value emitted because an input ARRIVED (Aggregate, Pack) carries the
//     arriving input's event time — the same rule `bucketStartMs` follows;
//   * a value sampled on a clock (AtomicAccessor) carries the clock's;
//   * a window (TumblingWindow) carries the latest event time it buffered.
//
// A pulse from `BucketTime` / `Interval` carries the latest event time of the
// bucket it reports — the data it sampled, not the later value that closed it
// (ENC-1761).
//
// **0 means "no event time"** — an ingress that supplied none. The engine names no timestamp field and reads no
// payload to find one: the connector that knows its feed hands the time over.
//
// `watermarkNs` (ENC-1762, SPEC specs/2026-12-01-chart-fill D-g, D-h) is how
// far into the data the OUTPUT STREAM has seen when this value left it, in
// epoch nanoseconds of event time. It is an output property, not a datum's:
// no node sets or reads it. The `Responder` — the one point every output
// passes — stamps it per (request, streamKey) just before sending, so a value
// travelling inside the DAG always carries 0 here. The rule and its reasons
// are on `nodes::Responder`. A consumer merges per key, and the record with
// the higher watermark wins (D-g), so it never has to trust arrival order.
//
// **0 means "no watermark"** — the stream has never seen a value with event
// time, so it has no position in the data to report.
//
// `keys` (ENC-1834, SPEC specs/2026-12-01-chart-fill D-h, D-k, D-m) carries the
// values of this value's output keys OTHER than what `bucketStartMs` already
// carries: a key a plugin's bucketing node declares (a depth heat map's
// `price`), each named by its `OutputKey::name`, in the key's own units and
// dtype. The node that declares a key stamps its value; a node that only
// transforms one value (Expr, Field, VectorReducer, a pass-through) carries its
// input's `keys` on, and a node sampled on a clock (AtomicAccessor) carries the
// clock's. A bucketing builtin (TumblingWindow, BucketTime) starts a fresh key
// set, so it emits none here (SPEC M2: the last bucketing step decides the key).
// The joins (Pack, Aggregate) and Worker key their state by `bucketStartMs`
// alone and carry none, so a tree that routes a non-event-time key into one is
// refused at build (`KeyFlowContext::refuseNonTimeKeys`); a value that still
// arrives without a declared key is refused at the `Responder`, loudly.
// A plugin bucketing node that builds its output by copying its input
// (`StreamValue out = sv;`) must reset `keys` too: a stale upstream entry
// named like one of its own keys would be taken as that key's value.
//
// The event-time key needs no entry: the `Responder` derives its value from
// `bucketStartMs`. At the `Responder` this member is REWRITTEN, like
// `watermarkNs`: what the send callback receives is the full key tuple in the
// order the `subscribed` ack declared it, or empty (the rule is on
// `nodes::Responder`). An empty vector costs no allocation, so an unkeyed
// value pays nothing for it.
//
// `warm` (ENC-1839, SPEC specs/2026-12-01-chart-fill D-p, M4) says whether
// this value is the one a run started infinitely early (live) would produce.
// It is propagated exactly as event time is:
//
//   * a raw value from ingress is warm (the Dispatcher sets it);
//   * a pass-through or one-input node (Expr, Field, VectorReducer, Filter,
//     the clock hops) carries its input's bit;
//   * a window marks its first bucket cold (it may have started part-way
//     through, before the replay's first record), and a bucket holding any
//     cold value cold;
//   * a history node (Worker) emits cold until its whole declared history was
//     built from warm inputs;
//   * a join (Pack) is warm only when every value it joined is;
//   * a pulled sample (AtomicAccessor) carries its clock's bit.
//
// **The default is COLD, on purpose.** A node that builds a fresh value and
// forgets the bit emits cold, so a fill answers its buckets as no data rather
// than as a guess (D-o: never approximately). Live ignores the bit: it changes
// no value, no cadence and nothing on the wire. The region evaluator keeps
// only warm outputs and widens its replay backward while a region bucket is
// cold (krn-data, ENC-1901).
struct StreamValue {
  std::string symbol;
  ArgType value;
  std::int64_t bucketStartMs{0};
  std::int64_t eventTimeNs{0};
  std::int64_t watermarkNs{0};
  std::vector<KeyValue> keys;
  bool warm{false};
};

} // namespace krn
