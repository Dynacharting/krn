#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "krn/engine/IEventComputer.hpp"

namespace krn::synthetic {

// ENC-1555 (SPEC specs/2026-10-15-gma-engine-purity D13, the Q6 ruling).
//
// A deterministic, history-dependent computer whose OUTPUT SHAPE IS DECLARED
// HERE, so a test can assert the shape by name instead of copying it from
// another computer. Per stream key, for the n-th event of type `kEventType`
// that carries a numeric `kInputField` x (n counted from 0):
//
//     S_n = x_0 + x_1 + ... + x_n            written to `kSumKey`
//     Q_n = x_0*x_0 + ... + x_n*x_n          written to `kSumSqKey`
//
//   n == 0                  nothing is written: both keys are ABSENT
//   1 <= n <= kWarmupTicks  both keys are NaN
//   n >  kWarmupTicks       both keys are S_n / Q_n, finite
//
// For x > 1 on every event, S_n, Q_n and Q_n - S_n are each strictly
// increasing in n, so each takes a DISTINCT value on every post-warm-up event:
// a value read on any other event than its own differs from the right one.
//
// Plain sequential accumulation in EVENT-TIME order (ENC-1843), in double.
// Integer inputs below 2^26 sum exactly, so the output is identical on every
// run. An event without a numeric `kInputField` is ignored and does not
// advance n. Events at equal event times keep their arrival order; an event
// with no event time (0) is taken as at the newest time seen so far.
//
// AS OF EVENT TIME (ENC-1843, chart-fill SPEC M6: live equals the fill). The
// value as of time T is S/Q over the events at or before T, which is what an
// event-time-ordered replay writes at T. So the computer writes each value as
// a version at its event's time (`ComputeContext::setVersions`), and a LATE
// event — older than one already seen — is inserted at its own time and every
// later version is recomputed and rewritten: a running sum changes as of the
// late event's time and every time after it. The events kept are those inside
// the store's retention of either key (ENC-1871: back to the reading clock's
// floor), plus the newest one before it (the version in force at the cutoff);
// older ones are folded into a base. Every version AFTER the folded events stays exact, because a sum does
// not care where in the folded part a late event falls; the late event's own
// value is not known when it falls below the newest folded event (the base
// holds events from after it), so no version is written at its time rather
// than an invented one. That happens only when a reader's retention reaches
// further back than what was kept before it was declared (a reader declared
// mid-stream, or a wider second reader); the store then answers that time as
// it answers any time older than its kept versions (unknown, ENC-1871). With
// no retention declared only the newest event is kept (a latest read needs no
// versions). This is the shape a history-dependent computer follows; it is
// declared `FillDeclaration::asOfWrites`.
class ReferenceComputer final : public engine::IEventComputer {
public:
  static constexpr std::string_view kEventType   = "reference.tick";
  static constexpr std::string_view kInputField  = "sample";
  static constexpr std::string_view kSumKey      = "reference.sum";
  static constexpr std::string_view kSumSqKey    = "reference.sumsq";
  static constexpr std::size_t      kWarmupTicks = 3;
  // A safety cap on kept events per stream (an untimed stream or one repeating
  // one event time never ages out of a retention). Past it the oldest event is
  // folded into the base: later values stay exact, and the store's own version
  // cap (`kMaxAsOfVersions`, the same size) has already dropped its version.
  static constexpr std::size_t      kMaxKeptEvents = 100'000;

  std::string_view eventType() const override { return kEventType; }
  void compute(const std::string& symbol,
               const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override;

private:
  struct Totals {
    std::size_t events { 0 };
    double      sum    { 0.0 };
    double      sumSq  { 0.0 };
  };
  struct Entry {
    std::int64_t timeNs { 0 };
    double       x      { 0.0 };
    Totals       after  {};      // the totals including this event
  };
  struct History {
    Totals             base {};   // events folded out of `kept`
    // The newest event time among the folded events. An event kept at an
    // older time (a late one inserted below what was folded) has totals that
    // include folded events from AFTER it, so its own value is unknown: no
    // version is written at such a time (later versions are exact).
    std::int64_t       foldedMaxNs { std::numeric_limits<std::int64_t>::min() };
    std::deque<Entry>  kept;      // event-time order
    bool               written { false };   // a key was ever written
  };
  // compute() may be entered concurrently (IEventComputer's contract). Held
  // across the store writes too, so one stream's versions land in order.
  std::mutex                               mx_;
  std::unordered_map<std::string, History> byStream_;
};

} // namespace krn::synthetic
