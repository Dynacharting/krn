#include "krn/reference/ReferenceComputer.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "krn/AtomicStore.hpp"

namespace krn::synthetic {

namespace {

using Versions = std::vector<std::pair<std::int64_t, std::optional<ArgType>>>;

// The declared output shape for the n-th event (n counted from 0): absent,
// NaN through the warm-up, then the total.
std::optional<ArgType> outputFor(std::size_t events, double total) {
  if (events == 0) return std::nullopt;   // unreachable: an entry counts itself
  const std::size_t n = events - 1;
  if (n == 0) return std::nullopt;
  if (n <= ReferenceComputer::kWarmupTicks)
    return ArgType{std::numeric_limits<double>::quiet_NaN()};
  return ArgType{total};
}

// A key never written has nothing to remove: leading "no value" versions are
// dropped, so the first event leaves both keys absent, as declared.
void dropLeadingEmpty(Versions& v) {
  auto first = std::find_if(v.begin(), v.end(),
                            [](const auto& e) { return e.second.has_value(); });
  v.erase(v.begin(), first);
}

} // namespace

void ReferenceComputer::compute(const std::string& symbol,
                                const engine::FieldSource& fields,
                                engine::ComputeContext& ctx) {
  if (!ctx.store) return;
  static const std::string kIn(kInputField);
  static const std::string kSum(kSumKey);
  static const std::string kSumSq(kSumSqKey);

  double x = 0.0;
  if (!fields.tryGetNumber(kIn, x)) return;

  // How far back the store keeps either key (ENC-1871: back to the reading
  // clock's floor); not declared when nobody re-reads them by event time.
  AsOfRetention retention = ctx.retention(symbol, kSum);
  retention.merge(ctx.retention(symbol, kSumSq));

  std::lock_guard<std::mutex> lk(mx_);
  History& h = byStream_[symbol];
  auto& kept = h.kept;

  // Insert after every event at or before its time: in order, an append; an
  // untimed event joins the newest time.
  const std::int64_t t = ctx.eventTimeNs != 0
      ? ctx.eventTimeNs
      : (kept.empty() ? 0 : kept.back().timeNs);
  const auto pos = std::upper_bound(kept.begin(), kept.end(), t,
      [](std::int64_t tt, const Entry& e) { return tt < e.timeNs; });
  const auto idx = static_cast<std::size_t>(pos - kept.begin());
  kept.insert(pos, Entry{t, x, {}});

  // Recompute the totals from the inserted event on, in event-time order.
  for (std::size_t i = idx; i < kept.size(); ++i) {
    const Totals& prev = i == 0 ? h.base : kept[i - 1].after;
    const double xi = kept[i].x;
    kept[i].after = Totals{prev.events + 1, prev.sum + xi, prev.sumSq + xi * xi};
  }

  // One version per event time from the inserted event's on: the value after
  // the last event at that time (equal times: the later arrival wins, as in
  // an event-time-ordered replay).
  Versions sums, sumSqs;
  for (std::size_t i = idx; i < kept.size(); ++i) {
    if (i + 1 < kept.size() && kept[i + 1].timeNs == kept[i].timeNs) continue;
    if (kept[i].timeNs < h.foldedMaxNs) continue;   // its own value is unknown
    const Totals& a = kept[i].after;
    sums.emplace_back(kept[i].timeNs, outputFor(a.events, a.sum));
    sumSqs.emplace_back(kept[i].timeNs, outputFor(a.events, a.sumSq));
  }
  if (!h.written) {
    dropLeadingEmpty(sums);
    dropLeadingEmpty(sumSqs);
  }
  if (!sums.empty()) {
    ctx.setVersions(symbol, kSum, sums);
    ctx.setVersions(symbol, kSumSq, sumSqs);
    h.written = true;
  }

  // Keep what a reader can still ask about: the events at or after the
  // retention's cutoff and the newest one before it. Fold the rest.
  auto fold = [&h, &kept] {
    h.base = kept.front().after;
    h.foldedMaxNs = std::max(h.foldedMaxNs, kept.front().timeNs);
    kept.pop_front();
  };
  if (!retention.declared()) {
    while (kept.size() > 1) fold();
  } else {
    const std::int64_t cutoff = retention.cutoffNs(kept.back().timeNs);
    // INT64_MIN (a clock that has seen no data yet) keeps everything, up to
    // the cap below.
    if (cutoff != std::numeric_limits<std::int64_t>::min())
      while (kept.size() > 1 && kept[1].timeNs < cutoff) fold();
  }
  while (kept.size() > kMaxKeptEvents) fold();
}

} // namespace krn::synthetic
