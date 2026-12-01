#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include <boost/asio/steady_timer.hpp>
#include <boost/system/error_code.hpp>

#include "krn/engine/IConnector.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/reference/LogicalClock.hpp"

namespace krn {
class Dispatcher;
}

namespace krn::synthetic {

// Demo connector that proves the engine/connector boundary: it lives entirely
// under plugins/reference/ and touches zero files outside this directory.
// Emits synthetic events of type "synthetic.tick" every tickMs milliseconds
// carrying a monotonic counter; installs a computer that writes sin()/cos() of
// the counter to AtomicStore under keys "synthetic.sin" and "synthetic.cos".
// ENC-1803: tick n carries eventTimeNs = originNs + n * tickMs (LogicalClock),
// so windows over SYN fire and a run is reproducible tick for tick.
class SyntheticConnector final : public engine::IConnector {
public:
  struct Options {
    std::string  streamKey = "SYN";
    int          tickMs    = 100;
    int          maxTicks  = 0;    // 0 = unbounded
    std::int64_t originNs  = LogicalClock::kDefaultOriginNs;  // tick 0's event time
  };

  SyntheticConnector();
  explicit SyntheticConnector(Options opts);
  ~SyntheticConnector() override;

  std::string_view name() const override { return "synthetic"; }
  void registerWith(engine::EngineRegistries& reg) override;
  void start() override;
  void stop() noexcept override;

private:
  Options                               _opts;
  std::unique_ptr<boost::asio::steady_timer> _timer;
  Dispatcher*                           _dispatcher { nullptr };
  std::uint64_t                         _counter { 0 };
  // L4/ENC-805: the connector owns the recurring timer handler; the handler
  // captures a weak_ptr to itself (not a strong one), so there is no
  // self-referential shared_ptr cycle — it is released when the connector dies.
  std::shared_ptr<std::function<void(const boost::system::error_code&)>> _tickHandler;
};

// The computer is also useful in isolation (unit tests), so it's public.
class SyntheticEventComputer final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return "synthetic.tick"; }
  // ENC-1486: a FieldSource, not an Event — one implementation reachable from
  // both Dispatcher ingress paths. See krn/engine/IEventComputer.hpp.
  void compute(const std::string& symbol,
               const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override;
};

} // namespace krn::synthetic
