#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include "krn/FunctionMap.hpp"   // for krn::Func = double(const vector<double>&)
#include "krn/nodes/INode.hpp"

namespace krn {

// Receives one `StreamValue{symbol, vector<double>}` per upstream emit,
// applies `fn_` to the held vector, and forwards one
// `StreamValue{symbol, double}` downstream. The companion to
// `TumblingWindow` (which emits the vector); together they express
// "reduce a stream over an event-time period" (ENC-1761).
//
// `fn_` is a `krn::Func = std::function<double(const std::vector<double>&)>`
// resolved at build time from the shared `FunctionMap` registry — the same
// registry `Worker` uses (Worker just adapts the variant signature in its
// builder; `VectorReducer` consumes the native shape directly).
//
// Inputs whose `StreamValue::value` variant does not hold a
// `std::vector<double>` are silently dropped with a single `Warn` log.
// Reducer exceptions are caught and logged at `Error`; the value is
// dropped and state stays consistent (mirror of `Worker.cpp`'s pattern).
class VectorReducer final : public INode {
public:
  VectorReducer(Func fn, std::shared_ptr<INode> downstream);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

private:
  Func fn_;
  std::shared_ptr<INode> downstream_;

  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
};

} // namespace krn
