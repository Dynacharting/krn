#pragma once

#include "krn/nodes/INode.hpp"
#include "krn/OutputKey.hpp"
#include "krn/server/RequestKey.hpp"
#include "krn/StreamValue.hpp"
#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace krn::nodes {

/// Sends each StreamValue back to the client via a callback.
///
/// The request key is a `krn::server::RequestKey` (variant<int,
/// std::string>) so smoke.js's int-keyed wire and embassy's string-id
/// wire are both supported. The callback is responsible for rendering
/// the appropriate JSON field per variant alternative
/// (`writeRequestKeyJSON` is the canonical helper).
///
/// WATERMARK (ENC-1762, SPEC specs/2026-12-01-chart-fill D-g, D-h). Every
/// value the callback receives carries `watermarkNs`: how far into the data
/// its output stream has seen. A stream is one `streamKey` of this request —
/// a fan-out request has one per symbol, and each is independent. The rule:
///
///   seen = max(event time of every value this stream has sent, this one's)
///   watermark = max(seen, previous watermark + 1)     — 0 while seen == 0
///
///   * It is EVENT TIME, so live krn and krn_fill, replaying the same data,
///     agree on it (D-f: no clock anywhere).
///   * It is STRICTLY RISING per stream. A consumer keeps, per key, the
///     record with the HIGHER watermark and ignores an equal one
///     (DynaCharting ENC-1784), so two emissions at the same event-time
///     nanosecond — or a late straggler that re-emits an old bucket (Pack's
///     onBucketClose, D-g) — must still be told apart, or the newer view is
///     lost. The `+ 1` only ever applies inside such a burst: the next value
///     with a later event time brings the watermark back onto event time.
///   * A value with no event time does not move `seen`; a stream that has
///     never seen event time reports 0 ("no watermark") and the wire omits it.
///
/// Computing it here, at the one point every output passes, means no node
/// carries or merges it: a new node type needs no watermark code (P0).
///
/// KEY VALUES (ENC-1834, SPEC D-h, D-k, D-m, M8). `buildForRequest` hands the
/// Responder the request's resolved output keys (`setOutputKeys`) — the list
/// the `subscribed` ack reports — before any value can reach it. Every value
/// the callback receives then carries in `keys` either
///
///   * the FULL key tuple: one entry per declared key, in the ack's order, each
///     in the key's own units and dtype — the event-time key as INT64
///     nanoseconds of event time, the others as their own nodes stamped them;
///   * or nothing, when the tree declares no keys, or when a declared key has
///     no valid value on this value. The second is a defect in the tree (a
///     join or Worker that cannot carry a plugin's key, see `StreamValue`),
///     never a silent wrong key: it is counted (`responder.key_missing`) and
///     logged once per Responder naming the key, and the value still goes out
///     with no `keyValues`, so a consumer that needs them refuses it loudly.
///
/// A key's value is found by name on `StreamValue::keys`. The event-time key
/// falls back to `bucketStartMs * 1'000'000`, which is how the builtin windows
/// stamp it (exact: their grids are whole milliseconds). A value whose arm does
/// not match its key's dtype, or a non-finite FLOAT64, counts as missing. The
/// values are always the FULL form: a COMPACT encoding is applied by the agent
/// that packs records, from the declaration (SPEC D-m).
class Responder : public INode {
public:
    using SendFn = std::function<void(const krn::server::RequestKey&,
                                      const StreamValue&)>;

    /// \param send  callback (RequestKey, StreamValue) -> void
    /// \param key   the request key to correlate responses
    Responder(SendFn send, krn::server::RequestKey key);

    void onValue(const StreamValue& sv) override;
    void shutdown() noexcept override;

    /// The request's resolved output keys, in the ack's order. Call before
    /// any value reaches this Responder (`buildForRequest` does, before it
    /// builds a node); it is not synchronised against `onValue`.
    void setOutputKeys(std::vector<OutputKey> keys);

private:
    std::atomic<bool> stopped_{false};
    std::mutex mx_;
    SendFn send_;
    krn::server::RequestKey key_;
    std::vector<OutputKey> outKeys_;
    std::atomic<bool> warnedMissing_{false};

    // Per-stream watermark state. `sendMx_` is held across the stamp AND the
    // send, so a stream's values reach the callback in watermark order even
    // if two threads ever deliver to one Responder. It is never taken by
    // shutdown(), and the callback never re-enters this Responder.
    struct Mark { std::int64_t seen = 0; std::int64_t last = 0; };
    std::mutex sendMx_;
    std::unordered_map<std::string, Mark> marks_;
};

} // namespace krn::nodes
