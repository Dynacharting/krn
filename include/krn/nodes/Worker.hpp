#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>
#include "krn/nodes/HistoryBound.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/Span.hpp"

namespace krn {

// Applies fn to accumulated per-symbol values and forwards the result.
// Computes on every incoming value.
//
// READ THIS BEFORE REASONING ABOUT THE ACCUMULATOR. The two sentences that used
// to stand here were both false, and SPEC
// specs/2026-09-20-krn-join-correctness/SPEC.md section 1.3 lists them as one
// of the three places the engine's own documentation described semantics it
// does not implement:
//
//   * "the accumulator contains all values seen so far for that symbol SINCE
//     LAST CLEAR" — there is no clear. `acc_` is emptied only in `shutdown()`
//     (src/nodes/Worker.cpp). It grows to MAX_ACC and is then trimmed, never
//     reset on any semantic boundary. So `fn_` runs over every value the symbol
//     has ever produced, and e.g. `diff` computes newest-minus-oldest-retained
//     rather than this batch's difference.
//   * "For deterministic N-ary batching, wire Aggregate(N) upstream" —
//     `Aggregate` forwards a completed tuple MEMBER BY MEMBER, one `onValue`
//     per value (src/nodes/Aggregate.cpp). It delivers no batch, so wiring one
//     upstream does not give this node an N-ary batch to reduce. ENC-1291
//     (SPEC D2) fixed WHICH values form a tuple; it deliberately did not change
//     the member-by-member delivery, because doing so changes what every
//     `Worker` in the corpus sees.
//
// The gap between the two bullets is SPEC section 5 **Q5**, open, and it is why
// `corpus_id 86` still does not report a 0.02 spread on a fully composed chain.
// Whoever closes Q5 owns this comment.
//
// ONE CONTRIBUTION PER BUCKET KEY (ENC-1840, chart-fill SPEC D-g: "the newer
// view of a key wins"; a closed bucket is only logical). A window re-sends a
// bucket when a late value updates it (ENC-1762, ENC-1823). A value carrying a
// bucket key (`bucketStartMs` != 0) therefore REPLACES the accumulator entry
// that holds the same key instead of being appended; a key the accumulator has
// not seen is placed in key order. Because every later output's input prefix
// changed with it, the Worker recomputes and re-emits that key AND every later
// keyed entry it holds, each under its own key and event time (the Responder
// stamps each with a strictly higher watermark, so the consumer's per-key
// merge keeps the newer view). The result is exactly what the Worker emits for
// those keys had it seen only the newer copy. Unkeyed values (0) append as
// before. Re-sends are bounded by the upstream window's declared lateness
// (`latenessMs`): only a window re-sends, and only within that span.
//
// This rule cannot tell a re-sent key from SEVERAL DIFFERENT values that share
// one key — which is what an `Aggregate` (member by member, Q5 above) or a
// multi-output `Tee` delivers. So such a tree is refused at build, by the key
// flow (src/core/KeyFlow.cpp, "member-wise"), never approximated.
class Worker final : public INode {
public:
  using Fn = std::function<ArgType(Span<const ArgType>)>;

  // `resendKeys` (ENC-1851): how many trailing keyed entries a re-send may
  // reach, set by the builder from the declared lateness upstream
  // (`KeyFlowContext::boundHistory`; at most `kMaxHistoryKeys`).
  Worker(Fn fn, std::shared_ptr<INode> downstream,
         std::size_t resendKeys = kMaxHistoryKeys);

  // ENC-1851: entries held per symbol (MAX_ACC + resendKeys), and how many
  // `symbol` holds now.
  std::size_t hold() const noexcept { return hold_; }
  std::size_t held(const std::string& symbol) const;

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // How many input values `fn_` can see per symbol — the Worker's history
  // depth for chart fill (ENC-1764, SPEC D-p).
  static constexpr std::size_t kMaxAccumulated = 1000;

  // ENC-1764, ENC-1839: warmed up once every symbol's newest MAX_ACC - 1
  // entries are held AND warm — only then does `fn_`'s next window equal the
  // one live would see. An output is warm by the same rule over its own
  // window (MAX_ACC entries, all warm), so a Worker fed by a cold Worker or by
  // a window's partial first bucket stays cold until those values age out.
  std::optional<bool> warmupSatisfied() const noexcept override;
  // ENC-1840: re-sent buckets dropped because their output window reached
  // back past the held history (see hold_).
  std::uint64_t lateDropped() const noexcept {
    return lateDropped_.load(std::memory_order_relaxed);
  }

private:
  Fn fn_;
  std::shared_ptr<INode> downstream_;

  static constexpr std::size_t MAX_ACC     = kMaxAccumulated;
  static constexpr std::size_t MAX_SYMBOLS = 10000;
  // ENC-1840: entries HELD per symbol. `fn_` still sees at most MAX_ACC (the
  // window ending at each output's entry); the extra is the history a re-sent
  // older entry's window, and every later window, needs to be recomputed
  // exactly. ENC-1851: that extra is the re-send reach the upstream windows
  // declare (`resendKeys`), no longer a fixed MAX_ACC. A re-send further back
  // than that is one its window already dropped; it is dropped and counted,
  // never miscounted.
  const std::size_t hold_;

  std::atomic<bool> warnedLate_{false};
  std::atomic<std::uint64_t> lateDropped_{0};

  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
  // One symbol's accumulator: values with their bucket key (0 = none) and
  // event time, parallel. `vals` stays contiguous because `fn_` takes a Span.
  struct Acc {
    std::vector<ArgType>      vals;
    std::vector<std::int64_t> keys;
    std::vector<std::int64_t> ets;
    std::vector<char>         warm;   // ENC-1839: each entry's warm bit, parallel
    bool                      trimmed = false;   // anything ever dropped off the front
  };
  // ENC-1839: true when [from, to) is a full MAX_ACC window of warm entries.
  static bool windowWarm(const Acc& a, std::size_t from, std::size_t to);
  std::unordered_map<std::string, Acc> acc_;
};

} // namespace krn
