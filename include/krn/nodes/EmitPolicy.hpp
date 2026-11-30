// include/krn/nodes/EmitPolicy.hpp
#pragma once

namespace krn {

// ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the emit policy a
// request declares for its Record (`Pack`) producers. It is MANIFEST
// SPECIFICATION, not a hard-coded fix: krn computes whichever policy the
// request asks for and stays consumer-agnostic (D11).
//
// Wire spelling: the optional top-level request member `"emit"`, one of
//   "onUpdate"       (OnUpdate)      — the default, and byte-identical to every
//                                     request before ENC-1720: a complete Pack
//                                     emits on EVERY field arrival
//                                     (combineLatest, ENC-643).
//   "onBucketClose"  (OnBucketClose) — a Pack emits exactly ONE record per
//                                     bucket, and only once every field's
//                                     latest value carries that same bucket's
//                                     `bucketStartMs`. The record therefore
//                                     never mixes two buckets' inputs, and it
//                                     goes out when the bucket's last field
//                                     arrives, i.e. when the bucket closes.
//
// Why it exists (ENC-1700's finding): under onUpdate, a Pack{o,h,l,c} over a
// TumblingWindow emits up to four records per later bucket; the first three
// mix the new bucket's leading fields with the previous bucket's trailing
// ones while already carrying the new bucket's stamp.
//
// The policy applies to EVERY `Pack` the request builds (nested ones and those
// inside `Let` bindings or `GroupSplit` children included). A request that
// declares onBucketClose and contains no `Pack` is refused at build time,
// naming `emit`, rather than silently behaving as onUpdate.
enum class EmitPolicy {
  OnUpdate,
  OnBucketClose,
};

} // namespace krn
