// ENC-1763 — output keys followed along the data path. The rule is in
// include/krn/KeyFlow.hpp.
#include "krn/KeyFlow.hpp"

#include <stdexcept>
#include <string>

#include "krn/TreeBuilder.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"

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
    "move the bucketing below the join. Liftable once join-correctness SPEC Q5 "
    "delivers a tuple as one unit");
}

KeyFlowState KeyFlowContext::merge(
    const std::vector<std::pair<std::string, KeyFlowState>>& branches) {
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
  // ENC-1840: a member-wise branch stays member-wise after the merge.
  std::string memberwiseAt;
  for (const auto& b : branches)
    if (!b.second.memberwiseAt.empty()) { memberwiseAt = b.second.memberwiseAt; break; }
  KeyFlowState out = (anyKeyless || !first) ? KeyFlowState{} : first->second;
  out.memberwiseAt = std::move(memberwiseAt);
  return out;
}

void KeyFlowContext::enterScope(const rapidjson::Value& bindings,
                                const KeyFlowState& in, const std::string& path) {
  scopes_.push_back(Scope{&bindings, in, path});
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
    return out;
  }
  (void)path;
  return {};   // unknown binding: the builder refuses it
}

namespace tree {

std::vector<OutputKey> resolveOutputKeys(const rapidjson::Value& request) {
  if (!request.IsObject()) return {};
  KeyFlowContext ctx;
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
