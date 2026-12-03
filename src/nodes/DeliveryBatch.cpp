#include "krn/nodes/DeliveryBatch.hpp"
#include "krn/util/Logger.hpp"

#include <exception>
#include <utility>
#include <vector>

namespace krn {

namespace {
thread_local int                                tDepth = 0;
thread_local std::vector<std::function<void()>> tFlushes;
} // namespace

DeliveryBatch::DeliveryBatch() noexcept { ++tDepth; }

DeliveryBatch::~DeliveryBatch() {
  if (--tDepth != 0) return;
  // Outermost: swap the list out first, so a flush runs with no batch open
  // and the next batch on this thread starts empty.
  std::vector<std::function<void()>> flushes;
  flushes.swap(tFlushes);
  for (auto& f : flushes) {
    try {
      f();
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "DeliveryBatch: flush threw", {{"err", ex.what()}});
    } catch (...) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "DeliveryBatch: flush threw", {{"err", "unknown"}});
    }
  }
}

bool DeliveryBatch::open() noexcept { return tDepth > 0; }

bool DeliveryBatch::defer(std::function<void()> flush) {
  if (tDepth <= 0) return false;
  tFlushes.push_back(std::move(flush));
  return true;
}

} // namespace krn
