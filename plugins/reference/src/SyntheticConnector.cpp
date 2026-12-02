#include "krn/reference/SyntheticConnector.hpp"

#include <chrono>
#include <cmath>
#include <functional>
#include <memory>
#include <stdexcept>

#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <rapidjson/document.h>

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/engine/EventComputerRegistry.hpp"

namespace krn::synthetic {

// ---------- SyntheticEventComputer ----------

// ENC-1486: reads `counter` through the FieldSource. Behaviour is unchanged —
// `tryGetNumber` is exactly the old `HasMember(...) && IsNumber()` pair, and a
// field that is present but not a number is still a no-op.
void SyntheticEventComputer::compute(const std::string& symbol,
                                     const engine::FieldSource& fields,
                                     engine::ComputeContext& ctx) {
  if (!ctx.store) return;
  static const std::string kCounter = "counter";
  double n = 0.0;
  if (!fields.tryGetNumber(kCounter, n)) return;
  // ENC-1843: each value depends on this tick alone, so a timed write at the
  // tick's event time is exact as of every time (a late tick lands at its own
  // time and changes no later value).
  static const std::string kSin = "synthetic.sin";
  static const std::string kCos = "synthetic.cos";
  ctx.store->set(symbol, kSin, std::sin(n * 0.1));
  ctx.store->set(symbol, kCos, std::cos(n * 0.1));
}

// ---------- SyntheticConnector ----------

SyntheticConnector::SyntheticConnector() = default;
SyntheticConnector::SyntheticConnector(Options opts) : _opts(std::move(opts)) {}
SyntheticConnector::~SyntheticConnector() = default;

void SyntheticConnector::registerWith(engine::EngineRegistries& reg) {
  if (!reg.dispatcher || !reg.io || !reg.computers) {
    throw std::runtime_error("SyntheticConnector: incomplete EngineRegistries");
  }
  // Validate the logical clock before anything is registered (ENC-1803).
  (void)LogicalClock::make(_opts.originNs, _opts.tickMs, "SyntheticConnector");

  // Register the synthetic.tick computer factory. Each Dispatcher's onTick
  // lazily instantiates one fresh SyntheticEventComputer per type.
  // ENC-1843: declared, so a host running it can re-read bars as of event
  // time. A pure function of the tick's own `counter`: replayable, no
  // history, written by event time.
  reg.computers->registerFactory("synthetic.tick", "synthetic.sincos", [] {
    return std::make_unique<SyntheticEventComputer>();
  }, engine::FillDeclaration::replayableWith().writingAsOf());

  // Allocate the timer here; arming happens in start(), cancel in stop().
  _timer = std::make_unique<boost::asio::steady_timer>(*reg.io);
  _dispatcher = reg.dispatcher;
}

void SyntheticConnector::start() {
  if (!_timer || !_dispatcher) return;

  auto* timer        = _timer.get();
  auto  streamKey    = _opts.streamKey;
  auto  period       = std::chrono::milliseconds(std::max(1, _opts.tickMs));
  int   maxTicks     = _opts.maxTicks;
  auto  counter      = std::make_shared<std::uint64_t>(0);
  auto* dispatcher   = _dispatcher;
  // ENC-1803: event time comes from this logical clock, not from the timer.
  const LogicalClock clock = LogicalClock::make(_opts.originNs, _opts.tickMs,
                                                "SyntheticConnector");

  // The connector owns the handler (_tickHandler); the lambda captures a
  // weak_ptr to it so the handler does not keep itself alive (L4/ENC-805).
  _tickHandler = std::make_shared<std::function<void(const boost::system::error_code&)>>();
  std::weak_ptr<std::function<void(const boost::system::error_code&)>> weakSelf = _tickHandler;
  *_tickHandler = [timer, streamKey, period, maxTicks, counter, dispatcher, clock, weakSelf]
             (const boost::system::error_code& ec) {
    if (ec) return;
    if (maxTicks > 0 && *counter >= static_cast<std::uint64_t>(maxTicks)) return;
    if (!clock.fits(*counter)) return;   // the logical clock would overflow

    auto doc = std::make_shared<rapidjson::Document>();
    doc->SetObject();
    doc->AddMember("counter",
                   rapidjson::Value(static_cast<double>(*counter)),
                   doc->GetAllocator());

    Event ev;
    ev.type        = "synthetic.tick";
    ev.symbol      = streamKey;
    ev.payload     = std::move(doc);
    ev.eventTimeNs = clock.at(*counter);
    ++*counter;
    dispatcher->onTick(ev);

    // Re-arm only while the connector (and thus the handler) is still alive.
    if (auto self = weakSelf.lock()) {
      timer->expires_after(period);
      timer->async_wait(*self);
    }
  };

  timer->expires_after(period);
  timer->async_wait(*_tickHandler);
}

void SyntheticConnector::stop() noexcept {
  if (!_timer) return;
  try { _timer->cancel(); } catch (...) {}
  // Drop the recurring handler so its captured state is released promptly.
  _tickHandler.reset();
}

} // namespace krn::synthetic
