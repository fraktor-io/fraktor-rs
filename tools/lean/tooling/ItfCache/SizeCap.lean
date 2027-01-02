-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Which traces may be larger than the size cap, and how their frozen ceilings may change (#4084).

`SizeCapHolds` and `RatchetHolds` state for each verdict the situation that it reports, as the
acceptance criteria of #4084 name them: a trace above the cap needs a row, a row bounds its trace,
and a row goes when its trace is gone or within the cap. A trace that a manifest names is not gone
when its file is missing, but not fetched yet (#4205). `gate_bounds_every_trace` is what the gate is
for: a run without a fault leaves no trace above the larger of the cap and the size that the base
allowed.

The step from the file system, the manifests, the lockfile and Git to the arguments is not
extracted. `itf_cache_size_cap_boundary.qnt` is replayed on the whole command without manifests, and
`itf_cache_fetch_boundary.qnt` with them. `tests/itf_cache_size_cap.rs` covers malformed rows and a
missing base.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.SizeCap
open size_cap

/-- There is a file, and it is larger than `limit`. -/
def Exceeds (trace : Option Std.U64) (limit : Nat) : Prop :=
  ∃ bytes, trace = some bytes ∧ limit < bytes.val

/-- There is no file, but a manifest names one, which can be fetched. -/
def NotFetched (trace : Option Std.U64) (named : Bool) : Prop := trace = none ∧ named = true

/-- The situation that a verdict on a trace path reports. -/
def SizeCapHolds (trace : Option Std.U64) (named : Bool) (cap : Std.U64) (row : Option Std.U64) :
    SizeCapVerdict → Prop
  | .Within => row = none ∧ ¬ Exceeds trace cap.val
  | .Unlocked => row = none ∧ Exceeds trace cap.val
  | .NeedlessRow => ∃ ceiling, row = some ceiling ∧ ceiling.val ≤ cap.val
  | .StaleRow => ∃ ceiling, row = some ceiling ∧ cap.val < ceiling.val ∧ ¬ Exceeds trace cap.val ∧
      ¬ NotFetched trace named
  | .Unfetched => ∃ ceiling, row = some ceiling ∧ cap.val < ceiling.val ∧ NotFetched trace named
  | .CeilingExceeded => ∃ ceiling, row = some ceiling ∧ cap.val < ceiling.val ∧
      Exceeds trace ceiling.val
  | .Frozen => ∃ ceiling, row = some ceiling ∧ Exceeds trace cap.val ∧ ¬ Exceeds trace ceiling.val

/-- The verdict is `v` exactly in the situation that `v` reports, for every size, cap and ceiling,
with and without a file, a manifest and a row. -/
theorem size_cap_verdict_iff (trace : Option Std.U64) (named : Bool) (cap : Std.U64)
    (row : Option Std.U64) (v : SizeCapVerdict) :
    size_cap_verdict trace named cap row = ok v ↔ SizeCapHolds trace named cap row v := by
  unfold size_cap_verdict
  cases trace with
  | none =>
    cases row with
    | none => cases v <;> simp [SizeCapHolds, Exceeds]
    | some ceiling =>
      by_cases h : ceiling.val ≤ cap.val <;> cases named <;> cases v <;>
        simp [SizeCapHolds, Exceeds, NotFetched, h] <;> scalar_tac
  | some bytes =>
    cases row with
    | none =>
      by_cases h : cap.val < bytes.val <;> cases v <;> simp [SizeCapHolds, Exceeds, h]
    | some ceiling =>
      by_cases h1 : ceiling.val ≤ cap.val <;> by_cases h2 : bytes.val ≤ cap.val <;>
        by_cases h3 : ceiling.val < bytes.val <;> cases v <;>
        simp [SizeCapHolds, Exceeds, NotFetched, h1, h2, h3] <;> scalar_tac

/-- The situation that a verdict on a row reports against the base. -/
def RatchetHolds (ceiling : Std.U64) (base : Option Std.U64) : RatchetVerdict → Prop
  | .Held => ∃ allowed, base = some allowed ∧ ceiling.val ≤ allowed.val
  | .Added => base = none
  | .Raised => ∃ allowed, base = some allowed ∧ allowed.val < ceiling.val

/-- The verdict on a row is `v` exactly in the situation that `v` reports. -/
theorem ratchet_verdict_iff (ceiling : Std.U64) (base : Option Std.U64) (v : RatchetVerdict) :
    ratchet_verdict ceiling base = ok v ↔ RatchetHolds ceiling base v := by
  unfold ratchet_verdict
  cases base with
  | none => cases v <;> simp [RatchetHolds]
  | some allowed =>
    by_cases h : allowed.val < ceiling.val <;> cases v <;> simp [RatchetHolds, h]
    scalar_tac

/-- A trace that passes is within the cap, or within the size that the base allowed for it. -/
theorem gate_bounds_every_trace (bytes cap : Std.U64) (named : Bool) (row base : Option Std.U64)
    (size : size_cap_verdict (some bytes) named cap row = ok .Within ∨
      size_cap_verdict (some bytes) named cap row = ok .Frozen)
    (ratchet : ∀ ceiling, row = some ceiling → ratchet_verdict ceiling base = ok .Held) :
    bytes.val ≤ cap.val ∨ ∃ allowed, base = some allowed ∧ bytes.val ≤ allowed.val := by
  simp only [size_cap_verdict_iff] at size
  rcases size with ⟨_, within⟩ | ⟨ceiling, hrow, _, bounded⟩
  · left
    by_contra above
    exact within ⟨bytes, rfl, by scalar_tac⟩
  · right
    obtain ⟨allowed, hbase, held⟩ := (ratchet_verdict_iff ceiling base .Held).mp (ratchet ceiling hrow)
    refine ⟨allowed, hbase, ?_⟩
    by_contra above
    exact bounded ⟨bytes, rfl, by scalar_tac⟩

end itf_cache_domain.SizeCap
