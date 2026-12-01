#include "krn/nodes/Responder.hpp"
#include "krn/util/Logger.hpp"
#include <algorithm>

using namespace krn::nodes;

Responder::Responder(SendFn send, krn::server::RequestKey key)
  : send_(std::move(send))
  , key_(std::move(key))
{}

void Responder::onValue(const StreamValue& sv) {
    // Early-out on stopped_ is an optimization; correctness is guaranteed by
    // the mutex: if shutdown() races, the lock ensures we see send_==nullptr.
    if (stopped_.load(std::memory_order_acquire)) return;

    // Copy send_ under lock to avoid TOCTOU race with shutdown().
    SendFn fn;
    {
        std::lock_guard<std::mutex> lk(mx_);
        fn = send_;
    }
    if (!fn) return;

    // ENC-1762: stamp the stream's watermark (rule on the class comment).
    std::lock_guard<std::mutex> lk(sendMx_);
    StreamValue out = sv;
    Mark& m = marks_[sv.symbol];
    m.seen = std::max(m.seen, sv.eventTimeNs);
    static std::int64_t mutG = 0; // MUTANT
    if (m.seen > 0) m.last = std::max(m.seen, m.last + 1 + (mutG++ % 2));
    out.watermarkNs = m.last;

    try {
        fn(key_, out);
    } catch (const std::exception& ex) {
        krn::util::logger().log(krn::util::LogLevel::Error,
                                "Responder send failed",
                                { {"err", ex.what()} });
    }
}

void Responder::shutdown() noexcept {
    stopped_.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> lk(mx_);
    send_ = nullptr;
}
