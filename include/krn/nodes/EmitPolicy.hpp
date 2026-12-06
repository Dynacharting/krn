// include/krn/nodes/EmitPolicy.hpp
#pragma once

namespace krn {

// ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the emit policy a
// request declares for its Record (`Pack`) producers. It is MANIFEST
// SPECIFICATION, not a hard-coded fix: krn computes whichever policy the
// request asks for and stays consumer-agnostic (D11).
//
// Wire spelling: the optional top-level request member `"emit"`, one of
//   "onUpdate"       (OnUpdate)      — the default: a complete Pack emits on
//                                     every UPDATE (combineLatest, ENC-643).
//                                     Fields one value reaches through a
//                                     fan-out (a Let's Tee) are one update:
//                                     one record per changed record, after
//                                     every field has its new value
//                                     (ENC-1988, revising D13's per-field
//                                     emission; krn/nodes/DeliveryBatch.hpp).
//                                     So are fields that separate Listeners
//                                     take from ONE input tick (ENC-1996).
//   "onBucketClose"  (OnBucketClose) — a Pack emits a record for a bucket
//                                     only once every field's latest value
//                                     carries that same bucket's
//                                     `bucketStartMs`. The record therefore
//                                     never mixes two buckets' inputs, and it
//                                     goes out when the bucket's last field
//                                     arrives, i.e. when the bucket closes.
//                                     A closed bucket is only LOGICAL
//                                     (ENC-1762, chart-fill SPEC D-g): a later
//                                     value that completes the set for an
//                                     already-emitted bucket, the same or an
//                                     older one, emits it AGAIN, and the
//                                     Responder gives it a strictly higher
//                                     watermark so the consumer's per-key
//                                     merge keeps the newer view.
//
// Why it exists (ENC-1700's finding): under onUpdate, a Pack{o,h,l,c} over a
// TumblingWindow emits up to four records per later bucket; the first three
// mix the new bucket's leading fields with the previous bucket's trailing
// ones while already carrying the new bucket's stamp. (Since ENC-1988 the
// shared-window form sends one record per tick under onUpdate, so those torn
// per-field copies are gone; onBucketClose still differs by sending a bar once,
// at its close, rather than on every tick that moves it.)
//
// The policy applies to EVERY `Pack` the request builds (nested ones and those
// inside `Let` bindings or `GroupSplit` children included). A request that
// declares onBucketClose and contains no `Pack` is refused at build time,
// naming `emit`, rather than silently behaving as onUpdate. That check is
// structural (it runs before any node or timer exists), so a Pack that is
// declared but never built — in an unreferenced `Let` binding, or a
// `GroupSplit` child no key ever reaches — satisfies it.
//
// WHAT "ONE BUCKET" MEANS, AND ITS LIMITS. A Pack compares the
// `bucketStartMs` stamps of its DIRECT inputs; it cannot see which ticks went
// into each one. So:
//   * Feed every field from ONE shared window (a `Let`-bound TumblingWindow
//     behind `Ref`s, as in the OHLC example). Each window divides ticks by its
//     own clock, so a Pack whose fields each own a TumblingWindow can get the
//     same stamp on two different tick sets — a tick near a boundary lands in
//     bucket N for one field and N+1 for another — and emit a torn record
//     (measured on ENC-1720's review: 71 of 201 at a 20 ms period, when the
//     clock was the wall clock; since ENC-1761 it is each window's own view of
//     event time, which still differs when the windows see different values).
//   * Fields from windows of different periods rarely share a stamp; such a
//     Pack emits almost nothing. A field with no stamp at all (0) never
//     completes a bucket; that case is logged once per Pack.
//   * Until ENC-1761, window output was posted to the pool from a timer
//     thread, so bucket N+1's flush could overtake N's. Windows now close
//     inline, on the thread delivering the closing value (the request strand),
//     so a window's buckets reach the Pack in order. If N+1 still arrives
//     first (two windows fed out of order), N's late fields are not refused
//     (ENC-1762 removed that lock), and since ENC-1847 a Pack keeps each
//     field's value PER BUCKET KEY: a field that has already moved on to N+1
//     still holds N's, so N completes when its last field arrives, and a
//     straggler that updates one field of N re-emits N with every other
//     field's value for N.
enum class EmitPolicy {
  OnUpdate,
  OnBucketClose,
};

} // namespace krn
