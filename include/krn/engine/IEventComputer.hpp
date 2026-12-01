#pragma once
#include <cstdint>
#include <string>
#include <string_view>

#include "krn/engine/FieldSource.hpp"

namespace krn {
struct Event;         // krn/Event.hpp
class AtomicStore;    // krn/AtomicStore.hpp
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
struct ComputeContext {
  AtomicStore*    store       { nullptr };
  Dispatcher*     dispatcher  { nullptr };
  rt::ThreadPool* pool        { nullptr };
  std::int64_t    eventTimeNs { 0 };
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
};

} // namespace krn::engine
