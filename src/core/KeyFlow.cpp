// ENC-1763 — output keys followed along the data path. The rule is in
// include/krn/KeyFlow.hpp.
#include "krn/KeyFlow.hpp"

#include <algorithm>
#include <stdexcept>
#include <string>

#include "krn/TreeBuilder.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/nodes/EventTimeGrid.hpp"

namespace krn {

namespace {

// Deeper than any request the session's validator admits; past it the flow is
// refused rather than truncated, since an unreported key is a silent wrong
// schema. It also stops a Ref cycle.
constexpr int kMaxKeyFlowDepth = 128;

std::string describe(const OutputKey& k) {
  std::string s = "'" + k.name + "'";
  if (k.eventTime) s += " (event time)";
  if (k.grid) {
    s += " grid ";
    s += k.grid->arm == OutputKeyScalar::Arm::Int64 ? std::to_string(k.grid->i64)
                                                    : std::to_string(k.grid->f64);
    if (k.eventTime) s += " ns";
    if (k.gridOffsetNs != 0) s += " offset " + std::to_string(k.gridOffsetNs) + " ns";
  } else {
    s += " no grid";
  }
  return s;
}

std::string describe(const KeyFlowState& st) {
  std::string s;
  for (std::size_t i = 0; i < st.keys.size(); ++i) {
    if (i) s += ", ";
    s += describe(st.keys[i]);
  }
  return s.empty() ? "no keys" : s;
}

const OutputKey* eventTimeKey(const KeyFlowState& st) {
  for (const auto& k : st.keys)
    if (k.eventTime) return &k;
  return nullptr;
}

// ENC-1840: how many Refs in `v` resolve to the binding `name` of the scope
// `v` is the body of. A nested Let that binds the same name shadows it in its
// body, but its bindings are built in the enclosing scope, so Refs there count.
// Over-counting only refuses more; the walk never under-counts.
int countRefs(const rapidjson::Value& v, const std::string& name, int depth = 0) {
  if (depth > kMaxKeyFlowDepth) return 2;   // too deep to tell: assume shared
  int n = 0;
  if (v.IsArray()) {
    for (const auto& e : v.GetArray()) n += countRefs(e, name, depth + 1);
    return n;
  }
  if (!v.IsObject()) return 0;
  auto t = v.FindMember("type");
  const std::string type = (t != v.MemberEnd() && t->value.IsString()) ? t->value.GetString() : "";
  if (type == "Ref") {
    auto nm = v.FindMember("name");
    return (nm != v.MemberEnd() && nm->value.IsString() && name == nm->value.GetString()) ? 1 : 0;
  }
  if (type == "Let") {
    auto b = v.FindMember("bindings");
    if (b != v.MemberEnd() && b->value.IsObject() && b->value.HasMember(name.c_str())) {
      for (auto it = b->value.MemberBegin(); it != b->value.MemberEnd(); ++it)
        n += countRefs(it->value, name, depth + 1);
      return n;
    }
  }
  for (auto it = v.MemberBegin(); it != v.MemberEnd(); ++it)
    n += countRefs(it->value, name, depth + 1);
  return n;
}

void addUnique(std::vector<OutputKey>& to, const std::vector<OutputKey>& from) {
  for (const auto& k : from) {
    bool have = false;
    for (const auto& h : to) if (h == k) { have = true; break; }
    if (!have) to.push_back(k);
  }
}

// ENC-1851: merge `from` into `to`, one entry per grid at its largest lateness.
void addReach(std::vector<KeyFlowState::Reach>& to,
              const std::vector<KeyFlowState::Reach>& from) {
  for (const auto& r : from) {
    bool have = false;
    for (auto& h : to)
      if (h.gridNs == r.gridNs) {
        h.latenessNs = std::max(h.latenessNs, r.latenessNs);
        have = true;
        break;
      }
    if (!have) to.push_back(r);
  }
}

// ENC-1851: the lateness span a bucketing node declares, in ns: its
// `latenessMs`, or one period (`gridNs`) when absent — the window builders'
// own default (ENC-1823). A malformed value is the builder's to refuse; here
// it reads as the largest bound the builder could accept, so the flow never
// under-reaches.
std::int64_t declaredLatenessNs(const rapidjson::Value& spec, std::int64_t gridNs) {
  auto l = spec.FindMember("latenessMs");
  if (l == spec.MemberEnd()) return gridNs;
  if (!l->value.IsInt64() || l->value.GetInt64() < 0 ||
      l->value.GetInt64() > eventtime::kMaxLatenessMs)
    return eventtime::kMaxLatenessMs * 1'000'000;
  return l->value.GetInt64() * 1'000'000;
}

struct DepthGuard {
  int& d;
  DepthGuard(int& depth, const std::string& path) : d(depth) {
    if (++d > kMaxKeyFlowDepth) {
      --d;
      throw std::runtime_error(
        "buildForRequest: request nests deeper than " +
        std::to_string(kMaxKeyFlowDepth) + " levels at " + path +
        "; its output keys cannot be resolved");
    }
  }
  ~DepthGuard() { --d; }
};

} // namespace

KeyFlowState KeyFlowContext::declared(const rapidjson::Value& spec,
                                      const std::string& path) {
  KeyFlowState out;
  if (!spec.IsObject()) return out;
  auto t = spec.FindMember("type");
  if (t == spec.MemberEnd() || !t->value.IsString()) return out;
  const std::string type = t->value.GetString();
  auto decl = engine::NodeTypeRegistry::outputKeysDeclaration(type);
  if (!decl) return out;

  const std::string where = "buildForRequest: node type '" + type + "' at " + path;
  std::vector<OutputKey> keys;
  try {
    keys = decl(spec);
  } catch (const std::exception& ex) {
    throw std::runtime_error(where + ": its output-key declaration failed: " + ex.what());
  }
  for (const auto& k : keys) {
    validateOutputKey(k, where);
    bool dup = false;
    for (const auto& have : out.keys) {
      if (have == k) { dup = true; break; }
      if (have.name == k.name)
        throw std::runtime_error(where + ": declares output key '" + k.name + "' twice, differently");
      if (have.eventTime && k.eventTime)
        throw std::runtime_error(where + ": declares two event-time output keys, " +
                                 describe(have) + " and " + describe(k) +
                                 " (chart-fill SPEC D-k: at most one)");
    }
    if (!dup) out.keys.push_back(k);
  }
  out.declaredAt = path;
  out.mayKeys    = out.keys;   // a bucketing node re-keys: no tag, no member
  // ENC-1851: and it re-sends its own buckets within its own lateness — what
  // reached it from upstream is bounded by that lateness from here on.
  for (const auto& k : out.keys) {
    if (!k.eventTime) continue;
    if (!k.grid || k.grid->arm != OutputKeyScalar::Arm::Int64 || k.grid->i64 <= 0) {
      out.reachUnknown = true;
      continue;
    }
    addReach(out.reach, {{k.grid->i64, declaredLatenessNs(spec, k.grid->i64)}});
  }
  if (!out.reach.empty() || out.reachUnknown) out.reachFrom = {path};
  return out;
}

KeyFlowState KeyFlowContext::flow(const rapidjson::Value& spec,
                                  const KeyFlowState& in,
                                  const std::string& path) {
  DepthGuard guard(depth_, path);
  if (!spec.IsObject()) return in;
  auto t = spec.FindMember("type");
  if (t == spec.MemberEnd() || !t->value.IsString()) return in;
  const std::string type = t->value.GetString();

  if (auto fn = engine::NodeTypeRegistry::keyFlow(type))
    return fn(spec, in, *this, path);
  if (engine::NodeTypeRegistry::outputKeysDeclaration(type))
    return declared(spec, path);   // a bucketing node replaces its input's keys
  return in;                       // neither buckets nor combines
}

void KeyFlowContext::refuseNonTimeKeys(const KeyFlowState& in, const std::string& type,
                                       const std::string& path) {
  for (const auto& k : in.mayKeys) {
    if (k.eventTime) continue;
    throw std::runtime_error(
      "buildForRequest: " + type + " at " + path + " receives values keyed on '" +
      k.name + "', which is not the event-time key. " + type + " keys its state by "
      "the event-time bucket alone and its outputs carry no other key, so the "
      "update frame could never carry '" + k.name + "' (ENC-1834, chart-fill SPEC "
      "D-m). Refused rather than paired by the wrong key: bucket on '" + k.name +
      "' after the " + type + ", not before it");
  }
}

void KeyFlowContext::refuseMemberwise(const KeyFlowState& in, const std::string& type,
                                      const std::string& path) {
  if (in.memberwiseAt.empty()) return;
  throw std::runtime_error(
    "buildForRequest: " + type + " at " + path + " receives the output of " +
    in.memberwiseAt + ", which forwards several different values under one bucket "
    "key, one at a time. " + type + " keeps one value per bucket key and replaces "
    "it when the bucket is re-sent (chart-fill SPEC D-g), so it cannot tell those "
    "values from a re-send and would drop all but the last. Refused rather than "
    "approximated (ENC-1840): join with Pack (one record per bucket) instead, or "
    "roll up inside each input, before the join (a window below a join of "
    "windows is refused too, ENC-1855). Liftable once join-correctness SPEC Q5 "
    "delivers a tuple as one unit");
}

KeyFlowState KeyFlowContext::merge(
    const std::vector<std::pair<std::string, KeyFlowState>>& branches, bool refsMeet) {
  const std::pair<std::string, KeyFlowState>* first = nullptr;
  bool anyKeyless = false;
  for (const auto& b : branches) {
    if (b.second.keys.empty()) { anyKeyless = true; continue; }
    if (!first) { first = &b; continue; }
    if (b.second.keys == first->second.keys) continue;

    const OutputKey* ta = eventTimeKey(first->second);
    const OutputKey* tb = eventTimeKey(b.second);
    const std::string branchA = "branch " + first->first + " carries " +
                                describe(first->second) + " (declared at " +
                                first->second.declaredAt + ")";
    const std::string branchB = "branch " + b.first + " carries " +
                                describe(b.second) + " (declared at " +
                                b.second.declaredAt + ")";
    if (ta && tb && !(*ta == *tb))
      throw std::runtime_error(
        "buildForRequest: two event-time output keys merge into one output: " +
        branchA + "; " + branchB + ". An output has at most one event-time key "
        "(chart-fill SPEC D-k, D-l): bucket both branches on the same grid");
    throw std::runtime_error(
      "buildForRequest: branches merging into one output carry different keys: " +
      branchA + "; " + branchB + " (chart-fill SPEC D-k: one output, one key list)");
  }
  // Every merge stamps its output with the bucket of the value that ARRIVED
  // (Tee/Switch forward it; Pack and Aggregate date the record by the field
  // that completed it). So a keyed branch beside a keyless one gives outputs
  // that only sometimes carry the key: not a keyed stream, so no keys are
  // reported. The tree is not refused — it works live as it always has, and
  // with no event-time key it is simply unfillable (SPEC D-l).
  // ENC-1840: a member-wise branch stays member-wise after the merge, and
  // whatever key any branch may carry, the merged output may carry.
  // Two branches carrying one binding's Ref tag are that binding's copies
  // meeting again (a Tee fed them both): member-wise from here.
  std::string memberwiseAt;
  std::vector<OutputKey> mayKeys;
  std::vector<KeyFlowState::Reach> reach;
  bool reachUnknown = false;
  bool skewed = false;
  bool perSymbolClocks = false;
  std::vector<std::string> reachFrom;
  std::vector<std::string> refTags;
  for (const auto& b : branches) {
    if (memberwiseAt.empty()) memberwiseAt = b.second.memberwiseAt;
    addUnique(mayKeys, b.second.mayKeys);
    addReach(reach, b.second.reach);             // ENC-1851
    reachUnknown = reachUnknown || b.second.reachUnknown;
    skewed       = skewed || b.second.skewed;
    perSymbolClocks = perSymbolClocks || b.second.perSymbolClocks;
    for (const auto& f : b.second.reachFrom)
      if (std::find(reachFrom.begin(), reachFrom.end(), f) == reachFrom.end())
        reachFrom.push_back(f);
    for (const auto& t : b.second.refTags) {
      if (std::find(refTags.begin(), refTags.end(), t) == refTags.end()) {
        refTags.push_back(t);
      } else if (refsMeet && memberwiseAt.empty()) {
        memberwiseAt = t + ", whose Refs meet again at " + b.first;
      }
    }
  }
  KeyFlowState out = (anyKeyless || !first) ? KeyFlowState{} : first->second;
  out.memberwiseAt = std::move(memberwiseAt);
  out.mayKeys      = std::move(mayKeys);
  out.reach        = std::move(reach);
  out.reachUnknown = reachUnknown;
  // Two different bucketing nodes reach one output: they advance separately.
  out.skewed       = skewed || reachFrom.size() > 1;
  out.reachFrom    = std::move(reachFrom);
  out.perSymbolClocks = perSymbolClocks;
  out.refTags      = std::move(refTags);
  return out;
}

namespace {

// ENC-1851: one input's reach in ms of event time (lateness + period, the
// widest over its grids), or kNeverKeyed / kReachUnknown.
std::int64_t inputReachMs(const KeyFlowState& in) {
  if (in.reachUnknown || in.skewed) return kReachUnknown;
  if (in.reach.empty()) return in.mayKeys.empty() ? kNeverKeyed : kReachUnknown;
  std::int64_t ms = 0;
  for (const auto& r : in.reach)
    ms = std::max(ms, (r.latenessNs + r.gridNs + 999'999) / 1'000'000);
  return ms;
}

} // namespace

void KeyFlowContext::boundHistory(const rapidjson::Value& spec,
                                  const KeyFlowState& in,
                                  const std::vector<KeyFlowState>& inputs,
                                  const std::string& type,
                                  const std::string& path) {
  // The refusal: what the declared lateness alone needs, in buckets.
  std::size_t keys = 0;
  for (const auto& r : in.reach) {
    // The grid slots from the bucket of (latest - lateness) to the bucket of
    // the latest event time, inclusive: at most ceil(lateness/period) + 1.
    const std::int64_t slots = (r.latenessNs + r.gridNs - 1) / r.gridNs + 1;
    if (slots > static_cast<std::int64_t>(kMaxHistoryKeys - keys))
      throw std::runtime_error(
        "buildForRequest: " + type + " at " + path + " keeps per-bucket history "
        "for re-sent buckets, and the declared lateness upstream of it (" +
        std::to_string(r.latenessNs / 1'000'000) + " ms on a " +
        std::to_string(r.gridNs / 1'000'000) + " ms grid" +
        (keys ? ", plus the other grids reaching it" : "") +
        ") needs more than " + std::to_string(kMaxHistoryKeys) + " buckets of it "
        "(ceil(latenessMs / period) + 1 per grid). Live would have to drop late "
        "values a history fill keeps (chart-fill SPEC: history = live), so the "
        "tree is refused rather than approximated (ENC-1851): declare a smaller "
        "'latenessMs' or a longer period");
    keys += static_cast<std::size_t>(slots);
  }

  HistoryBound b;
  if (inputs.empty()) {
    // A Worker: a bound in keyed entries exists only for an input that is
    // reliably keyed, of known reach, and from inputs that move together.
    const bool sometimesKeyed = in.keys.empty() && !in.mayKeys.empty();
    b.maxKeys = (in.reachUnknown || in.skewed || sometimesKeyed)
                  ? kMaxHistoryKeys : std::max<std::size_t>(keys, 1);
  } else {
    b.maxKeys = std::max<std::size_t>(keys, 1);
    b.inputReachMs.reserve(inputs.size());
    for (const auto& i : inputs) b.inputReachMs.push_back(inputReachMs(i));
  }

  auto [it, inserted] = bounds_.try_emplace(&spec, b);
  if (!inserted) {   // flowed twice: keep the wider of each
    auto& h = it->second;
    h.maxKeys = std::max(h.maxKeys, b.maxKeys);
    if (h.inputReachMs.size() != b.inputReachMs.size()) {
      h.inputReachMs.assign(b.inputReachMs.size(), kReachUnknown);
    } else {
      for (std::size_t i = 0; i < b.inputReachMs.size(); ++i)
        h.inputReachMs[i] = std::max(h.inputReachMs[i], b.inputReachMs[i]);
    }
  }
}

void KeyFlowContext::enterScope(const rapidjson::Value& bindings,
                                const KeyFlowState& in, const std::string& path,
                                const rapidjson::Value* body) {
  scopes_.push_back(Scope{&bindings, in, path, body});
}

void KeyFlowContext::refuseMisalignedRollup(const KeyFlowState& in, std::int64_t periodNs,
                                            const std::string& type,
                                            const std::string& path,
                                            std::int64_t offsetNs) {
  if (periodNs <= 0) return;   // the builder refuses a bad period itself
  for (const auto& k : in.mayKeys) {
    if (!k.eventTime || !k.grid || k.grid->arm != OutputKeyScalar::Arm::Int64) continue;
    const std::int64_t g = k.grid->i64;
    // ENC-1911: the width divides AND the lattices line up (every boundary of
    // this window is a boundary of the upstream grid). Offsets are in [0, g)
    // and [0, period), so the difference cannot overflow.
    if (g > 0 && periodNs % g == 0 && (offsetNs - k.gridOffsetNs) % g == 0) continue;
    if (g > 0 && periodNs % g == 0)
      throw std::runtime_error(
        "buildForRequest: " + type + " at " + path + " re-buckets values keyed " +
        describe(k) + (in.declaredAt.empty() ? "" : " (declared at " + in.declaredAt + ")") +
        " into buckets of " + std::to_string(periodNs) + " ns offset " +
        std::to_string(offsetNs) + " ns, whose boundaries do not fall on that grid's "
        "(the declared offsets differ by a part of one upstream bucket). An upstream "
        "bucket is placed by the event time of its latest value, so a re-sent copy "
        "(chart-fill SPEC D-g) could land in a different bucket than its first copy "
        "and be counted twice. Refused rather than approximated (ENC-1911): declare "
        "offsets that differ by a whole number of upstream buckets");
    throw std::runtime_error(
      "buildForRequest: " + type + " at " + path + " re-buckets values keyed " +
      describe(k) + (in.declaredAt.empty() ? "" : " (declared at " + in.declaredAt + ")") +
      " into buckets of " + std::to_string(periodNs) + " ns, which is not a whole "
      "multiple of that grid. An upstream bucket is placed by the event time of its "
      "latest value, so a re-sent copy (chart-fill SPEC D-g) could land in a "
      "different bucket than its first copy and be counted twice. Refused rather "
      "than approximated (ENC-1840): make the period a whole multiple of the "
      "upstream one");
  }
}

void KeyFlowContext::refuseShortLateness(const KeyFlowState& in,
                                         const rapidjson::Value& spec,
                                         std::int64_t periodNs,
                                         const std::string& type,
                                         const std::string& path) {
  if (periodNs <= 0) return;   // the builder refuses a bad period itself
  const std::int64_t ownNs = declaredLatenessNs(spec, periodNs);
  const std::string fix =
    " Live would drop that re-send (window.late_dropped) while a history fill, "
    "which has no stragglers, keeps it (chart-fill SPEC: history = live). Refused "
    "rather than approximated (ENC-1853): declare a 'latenessMs' on this window "
    "at least as long as every window upstream of it, or shorten theirs";
  if (in.reachUnknown)
    throw std::runtime_error(
      "buildForRequest: " + type + " at " + path + " receives re-sent buckets from "
      "an upstream bucketing node whose re-send reach is unknown (an event-time key "
      "with no int64 grid), so its own lateness (" + std::to_string(ownNs / 1'000'000) +
      " ms) cannot be shown to accept them." + fix);
  // The bound above assumes every value reaching this window came through the
  // re-sending window's own clock. A window keeps ONE event-time clock for all
  // symbols, so values that advanced separately — a GroupSplit's per-symbol
  // windows, or a raw source merged beside the re-sends (a mid-chain Listener,
  // a keyless branch) — can carry it ahead of the re-sending window by a gap
  // nothing declares. Then no lateness here provably accepts the re-send
  // (ENC-1853 review): refuse.
  //
  // A rollup below a JOIN of windows (`skewed`, e.g. Pack -> Field ->
  // TumblingWindow) is refused the same way (ENC-1855): the join's inputs
  // advance separately, so one input's clock carries this window ahead of the
  // other's re-sends by a gap nothing declares. Reproduced: a sparse field's
  // straggler, inside its own window's lateness, is dropped here live while a
  // fill keeps it. A declared maximum gap between join inputs could lift this
  // later; until then, refused. Structural, so it also refuses a Pack of two
  // windows over ONE stream (no real gap): window once in a Let and read it
  // through Refs instead, which is one origin and builds.
  if (!in.reach.empty()) {
    const char* why = in.perSymbolClocks
        ? "a GroupSplit whose child buckets, one window and one event-time clock per symbol"
        : in.keys.empty()
        ? "a raw source merged beside it (a mid-chain Listener or a keyless branch)"
        : in.skewed
        ? "another bucketing node merged with it (a join such as Pack or Aggregate "
          "of separately-windowed inputs, or branches with windows of their own), "
          "whose event-time clock advances separately"
        : nullptr;
    if (why)
      throw std::runtime_error(
        "buildForRequest: " + type + " at " + path + " receives re-sent buckets "
        "together with values from " + why + ". This window keeps one event-time "
        "clock for all of them, so the others can carry it ahead of the re-sending "
        "window by a gap nothing declares, and no 'latenessMs' here is shown to "
        "accept the re-send. Live would drop it (window.late_dropped) while a history "
        "fill, which has no stragglers, keeps it (chart-fill SPEC: history = live). "
        "Refused rather than approximated (ENC-1853, ENC-1855): roll up inside each branch "
        "(e.g. inside the GroupSplit's child), before the merge, or merge the "
        "source upstream of the first window");
  }
  for (const auto& r : in.reach) {
    if (r.latenessNs <= ownNs) continue;
    throw std::runtime_error(
      "buildForRequest: " + type + " at " + path + " declares a lateness of " +
      std::to_string(ownNs / 1'000'000) + " ms, shorter than the " +
      std::to_string(r.latenessNs / 1'000'000) + " ms a window upstream of it (on a " +
      std::to_string(r.gridNs / 1'000'000) + " ms grid" +
      (in.reachFrom.size() == 1 ? ", at " + in.reachFrom.front() : std::string()) +
      ") declares: that window re-sends a bucket up to its lateness back in event "
      "time, past what this one accepts." + fix);
  }
}

void KeyFlowContext::leaveScope() {
  if (!scopes_.empty()) scopes_.pop_back();
}

KeyFlowState KeyFlowContext::ref(const std::string& name, const std::string& path) {
  for (std::size_t i = scopes_.size(); i > 0; --i) {
    const Scope& s = scopes_[i - 1];
    if (!s.bindings || !s.bindings->IsObject()) continue;
    auto b = s.bindings->FindMember(name.c_str());
    if (b == s.bindings->MemberEnd()) continue;
    // The binding is built in its Let's ENCLOSING scope and fed what the Let
    // receives, exactly as the Let builder builds it.
    const Scope self = s;
    std::vector<Scope> saved(scopes_.begin() + static_cast<std::ptrdiff_t>(i - 1),
                             scopes_.end());
    scopes_.resize(i - 1);
    KeyFlowState out;
    try {
      out = flow(b->value, self.in, self.path + ".bindings." + name);
    } catch (...) {
      scopes_.insert(scopes_.end(), saved.begin(), saved.end());
      throw;
    }
    scopes_.insert(scopes_.end(), saved.begin(), saved.end());
    // ENC-1840: the Let builds a binding ONCE and fans it out through a Tee
    // to every Ref that reads it. Two or more Refs, keyed: member-wise.
    if (!out.mayKeys.empty() && self.body) {
      const int refs = countRefs(*self.body, name);
      if (refs >= 2)
        out.refTags.push_back("Let binding '" + name + "' at " + self.path +
                              " (read by " + std::to_string(refs) + " Refs)");
    }
    return out;
  }
  (void)path;
  return {};   // unknown binding: the builder refuses it
}

namespace tree {

std::vector<OutputKey> resolveOutputKeys(const rapidjson::Value& request) {
  return resolveOutputKeys(request, nullptr);
}

std::vector<OutputKey> resolveOutputKeys(const rapidjson::Value& request,
                                         HistoryBounds* bounds) {
  if (!request.IsObject()) return {};
  KeyFlowContext ctx;
  struct Out {   // hand the bounds over on every return path
    KeyFlowContext& c; HistoryBounds* b;
    ~Out() { if (b) *b = c.historyBounds(); }
  } out{ctx, bounds};
  // The head Listener emits raw values: nothing is keyed yet. Then the `node`
  // subtree, then the pipeline stages in order — the composed chain of
  // ENC-1290 — reading the pipeline exactly as `buildForRequest` picks it: the
  // FIRST of `pipeline` / `stages` that is an array.
  KeyFlowState st;
  auto node = request.FindMember("node");
  if (node != request.MemberEnd() && node->value.IsObject())
    st = ctx.flow(node->value, st, "node");
  for (const char* k : {"pipeline", "stages"}) {
    auto it = request.FindMember(k);
    if (it == request.MemberEnd() || !it->value.IsArray()) continue;
    const auto arr = it->value.GetArray();
    for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
      st = ctx.flow(arr[i], st, std::string(k) + "[" + std::to_string(i) + "]");
    break;
  }
  return std::move(st.keys);
}

} // namespace tree
} // namespace krn
