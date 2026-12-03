#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "krn/AtomicStore.hpp"
#include "krn/StreamValue.hpp"
#include "krn/engine/FieldSource.hpp"

namespace krn {
struct Event;         // krn/Event.hpp
class Dispatcher;     // krn/Dispatcher.hpp
namespace rt { class ThreadPool; }
}

namespace krn::engine {

// Invocation context passed to every IEventComputer::compute() call.
// ComputeContext is deliberately lightweight so connectors can mock it in unit tests.
//
// `eventTimeNs` (ENC-1760) is the event time of the tick being computed — the
// value the Dispatcher stamps on every StreamValue this tick produces, 0 when
// the ingress supplied none. A computer that calls
// `Dispatcher::notifyListeners` synchronously from `compute()` gets it stamped
// on its value automatically; one that delivers later, off the ingress call,
// passes it to the four-argument overload.
//
// WRITING THE STORE (ENC-1843, chart-fill SPEC M6: a bar reads each field as
// of its own last event time, so live equals the fill). Write through `setAt`
// and `setVersions` below, never through `store->set`. They time each write
// at this tick's event time, so a key a bucketing clock declared a lookback on
// keeps the value in force at every kept time, and a late tick's value lands
// at its own time instead of becoming what the open bar reads. A plain
// `store->set` is UNTIMED: it collapses such a key to one value in force at
// every time, which is exactly the leak this contract closes. A computer
// declares that it keeps the contract with `FillDeclaration::asOfWrites`;
// one that does not is refused for fill and for a live tree whose clock
// re-reads bars, never approximated.
//
//   * Value from this tick alone (sin of a counter, a field renamed): `setAt`.
//   * Value from earlier ticks too (a running sum, a moving average): a late
//     tick changes the value as of its own time AND every later one. Keep the
//     inputs in event-time order (a late tick is inserted at its own time,
//     after equal times), recompute, and write every changed later version
//     with `setVersions`, back as far as `retention` says a reader keeps
//     (see `krn::synthetic::ReferenceComputer`).
//
// Event time 0 (the ingress supplied none) makes both untimed, as for raw
// fields. Watchers (bucketing clocks) are told once per tick, after every
// computer and builtin of that tick is written (`deferredWatchers`, set by
// the Dispatcher); with it null, as in a unit test's context, each write
// tells them itself. `deferredWatchers` points into the Dispatcher's ingest
// frame, so a context is valid only during `compute()`: a computer that
// writes later (from a pool task) copies the context with that pointer set
// to null, and its writes then tell the watchers themselves.
struct ComputeContext {
  AtomicStore*    store       { nullptr };
  Dispatcher*     dispatcher  { nullptr };
  rt::ThreadPool* pool        { nullptr };
  std::int64_t    eventTimeNs { 0 };
  std::vector<std::shared_ptr<AsOfWatcher>>* deferredWatchers { nullptr };

  // `value` in force from this tick's event time. No-op without a store.
  void setAt(const std::string& streamKey, const std::string& field,
             ArgType value) const;

  // Replace the versions of `(streamKey, field)` at each given event time
  // (ascending, every time non-zero); an empty value removes the version at
  // that time (no value then, so the one before it is in force). The last
  // value is what a latest read returns. Marks the key as one whose change at
  // a time changes every later time too, so a bucketing clock re-reads every
  // later kept bar. With event time 0 (untimed) only the last value is
  // written, untimed. No-op without a store or with no versions.
  void setVersions(const std::string& streamKey, const std::string& field,
                   const std::vector<std::pair<std::int64_t, std::optional<ArgType>>>& versions) const;

  // How far back the store keeps `(streamKey, field)`'s versions (ENC-1871:
  // back to the reading clock's floor). Not `declared()` when no reader
  // declared one: then only the latest value is read, and a computer need
  // keep no versions for it. `cutoffNs(newest)` is the oldest time a reader
  // may still ask about (INT64_MIN: keep everything).
  AsOfRetention retention(const std::string& streamKey, const std::string& field) const;

  // WHICH OUTPUTS ARE READ (ENC-1900, chart-fill SPEC D-y). A computer that
  // can produce many keys may compute only the ones something reads. The
  // engine reads a stored key in exactly three ways, and `isRead` is true when
  // any of them holds for `(streamKey, field)`:
  //
  //   * a Listener is registered on it (push; `Dispatcher::hasListener`);
  //   * a pull read of it is declared (`AtomicStore::declareRead`, which
  //     every `AtomicAccessor` makes at build);
  //   * a clock declared a lookback on it (`AtomicStore::declareLookback`).
  //
  // It is a per-key lookup with no copy, but do not call it per output per
  // tick: keep a per-stream mask and re-derive it only when
  // `readInterestGeneration()` differs from the value you derived it at. That
  // moves on every register / unregister of a Listener, every NEW pull read,
  // and every lookback declaration and withdrawal, and never on a tick; it is
  // three acquire loads and no lock. LOAD THE GENERATION FIRST, then
  // call `isRead`: each source bumps its counter after its change is visible,
  // so a change racing the re-derive either shows in it or moves the
  // generation again.
  //
  // A reader that appears mid-stream is seen at the next compute that checks
  // the generation. A push (`Dispatcher::notifyListeners`) made inside the
  // Dispatcher's computer loops is delivered AFTER the loops (ENC-1931), so
  // no reader is built while a computer computes and the generation does not
  // move under a compute because of its own push (another thread can move it).
  //
  // A reader built LATER IN THE SAME TICK is not seen by it: computers run
  // before the Dispatcher delivers the tick's pushes and raw fields, so a
  // `GroupSplit` child built by that delivery (a new key's first value) that
  // pulls or clocks an output this compute skipped finds it missing or stale
  // on that first tick, and gets it from the stream's next compute — unless
  // the computer implements `IEventComputer::onLateRead` (ENC-1920), which the
  // Dispatcher calls before that reader's first read. The fill walk refuses a
  // tree whose lazily built node reads a key of a computer that does not
  // declare it (`FillDeclaration::answersLateReads`).
  //
  // Another COMPUTER that reads this one's outputs through `ctx.store` is not
  // one of the three ways unless it calls `declareRead` for them (before the
  // first tick, as store-write elision already requires); undeclared, it is
  // invisible here and the output may be skipped.
  //
  // Without a dispatcher the Listener half is absent (false, and a constant
  // generation); without a store the store half is.
  bool isRead(const std::string& streamKey, const std::string& field) const;
  std::uint64_t readInterestGeneration() const noexcept;
};

// ENC-1920 — A READ DECLARED AFTER DATA STARTED FLOWING (chart-fill SPEC D-g:
// history = live; refuse, never approximate). See `IEventComputer::onLateRead`.
struct LateRead {
  std::string   streamKey;
  std::string   field;
  // How far back the reader can look: the store's retention for the key as
  // it stands now (`AtomicStore::retention`). Not `declared()`: the reader
  // reads only the latest value.
  AsOfRetention retention;
  // The newest event time this stream has ingested of the computer's event
  // type (also `ctx.eventTimeNs` for the call; 0 when the stream is untimed).
  std::int64_t  newestNs { 0 };

  // The oldest event time the reader may read the key as of: `newestNs` when
  // it reads only the latest, else the retention's cutoff (INT64_MIN: every
  // version kept).
  std::int64_t fromNs() const noexcept {
    return retention.declared() ? retention.cutoffNs(newestNs) : newestNs;
  }
};

// Computers materialize derived values (TA, aggregates, etc.) from an inbound
// event. They may write to AtomicStore and/or notify listeners via the
// dispatcher.
//
// COMPUTE TAKES A FieldSource, NOT AN Event (ENC-1486).
// The Dispatcher has two ingress entry points — `onTick` (JSON DOM) and
// `onRecord` (a resolved `FieldSource`, no DOM) — and SPEC
// specs/2026-10-14-krn-data-layer/SPEC.md D1 requires ONE implementation of
// every operator, computers included. A second `compute` overload taking a
// record would be a second implementation of every connector's field
// extraction, and the two would diverge: a graph could then tell which entry
// point fed it, which is exactly what the record path must never let it do.
//
// So there is one virtual, both entry points call it, and what differs is the
// three-line adapter in front of it. A computer written against a FieldSource
// works identically on JSON and on records with no further work — and cannot
// accidentally support only one.
//
// CONCURRENCY: unchanged. See the CONCURRENCY CONTRACT on
// `Dispatcher::onTick()` — compute() runs outside the dispatcher's computer
// cache lock and may be entered concurrently for the same event type, so
// implementations must be stateless or internally synchronised.
class IEventComputer {
public:
  virtual ~IEventComputer() = default;

  // Name of the event type this computer responds to (e.g. "tick").
  virtual std::string_view eventType() const = 0;

  // THE computer entry point. `symbol` is the stream key — a
  // `const std::string&` and not a `string_view` because every consumer
  // immediately uses it as an `AtomicStore` / `StreamValue` key, both of
  // which take a `std::string`; narrowing it here would only move the copy.
  virtual void compute(const std::string& symbol,
                       const FieldSource& fields,
                       ComputeContext& ctx) = 0;

  // Convenience for a caller that has a JSON `Event` in hand: wraps its
  // payload in a `JsonFieldSource` and calls `compute` above. NOT virtual and
  // NOT what the Dispatcher calls — `onTick` wraps once per tick rather than
  // once per computer. Used by connector unit tests.
  //
  // A null or non-object payload is an EMPTY FIELD SET, not a skipped call:
  // the computer is still entered, exactly as it was before this type took a
  // FieldSource, and decides for itself what to do with no fields.
  void computeEvent(const Event& e, ComputeContext& ctx);

  // ENC-1920 — THE LATE-READ HOOK. A computer that computes only the outputs
  // something reads (`ComputeContext::isRead`, ENC-1900) has not computed a
  // key nobody read. When a reader of such a key appears AFTER the stream's
  // data started flowing — a `GroupSplit` child built by a value, a request
  // subscribed mid-stream — its first read happens before the computer's next
  // compute, and would find nothing (or a stale value) unless some other
  // request happened to read the same key: output that depends on co-tenancy,
  // so live != fill.
  //
  // So the Dispatcher calls this, synchronously, when a NEW pull read
  // (`AtomicStore::declareRead`) or a lookback (`declareLookback`) is declared
  // on a key of a stream that has already ingested records of this
  // computer's event type — before the reader's first read. `read` says how
  // far back the reader can look (`read.fromNs()`). A key the computer does
  // not produce: return nullopt.
  //
  // To answer, write the key through `ctx.setAt` / `ctx.setVersions` (as of
  // `ctx.eventTimeNs`, the stream's newest event time; versions back to
  // `read.fromNs()` when the reader looks back) and return the OLDEST EVENT
  // TIME FROM WHICH WHAT YOU WROTE IS EXACT — what live would hold had the key
  // been read all along, your declared warm-up included (INT64_MIN: every
  // time the reader can ask). The engine marks the key cold before that time,
  // and cold altogether when your declared warm-up is not met for the stream
  // yet: a time you cannot answer is never guessed. If the call throws, the
  // key is marked cold. A key some computer wrote before (another request
  // read it all along) keeps the warmth its real computes gave it: one
  // request's late read never changes what another reads.
  //
  // A computer is never re-entered from inside its `compute` (ENC-1920,
  // ENC-1931). Its pushes made there are delivered after the Dispatcher's
  // computer loops, so a reader such a push builds inline (a split headed on
  // one of your own outputs) declares its read outside every compute and is
  // answered before its first read, exactly like a reader built by a raw
  // value. A read declared from inside a compute by other means is answered
  // right after the loops. A push made OUTSIDE `compute` (after it returned,
  // with the 4-argument `notifyListeners`) is delivered at once, so a reader
  // it builds is answered synchronously inside that push: do not hold the
  // lock `onLateRead` takes across such a push.
  //
  // Write the store only. A `notifyListeners` made from here is dropped (it
  // would deliver a value no tick produced), and the writes tell no bucketing
  // clock (a key nobody read had none; a key somebody read was computed all
  // along, so an exact answer changes no version a clock saw).
  //
  // CONCURRENCY: as `compute` — it may run on a build thread while `compute`
  // runs on an ingress thread, so it must be internally synchronised. Answer
  // from your OWN state, under your lock: `read.newestNs` and
  // `ctx.eventTimeNs` are a snapshot, and a concurrent compute may already
  // have written a newer value, which a write timed at the snapshot must not
  // replace as the latest. (The warm-up judged from that snapshot can only
  // be colder than the truth.)
  //
  // DEFAULT: nullopt, so a computer that does not implement it needs no
  // change and behaves exactly as before. Such a computer is refused for a
  // history fill of any tree in which a lazily built node's subtree reads one
  // of its keys (`FillDeclaration::answersLateReads`).
  virtual std::optional<std::int64_t> onLateRead(const LateRead& read,
                                                 ComputeContext& ctx) {
    (void)read; (void)ctx;
    return std::nullopt;
  }
};

} // namespace krn::engine
