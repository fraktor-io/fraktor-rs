/-
The definitions `combined` and `stacked` of
crates/stream/kernel/specs/interface/bidi_atop_identity_contract.qnt
for every pair of flows, every combiner and materialized values of any type.
The rules come from atopMat, BidiFlow.scala:71-113 of Apache Pekko v2.0.0.
-/
import BidiAtopIdentity.Funs

namespace BidiAtopIdentity.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.traversal
open bidi_atop_strategy (BidiAtopStrategy)
open keep_kind (KeepKind)

abbrev decide := bidi_atop_identity.BidiAtopIdentity.decide

/-- BidiFlow.scala:75-76. The identity on the left disappears when the right value is kept. -/
theorem left_identity_keep_right_returns_right (r : Bool) :
    decide true r (some .Right) = ok .ReturnRight := by
  cases r <;> rfl

/-- BidiFlow.scala:87-88. The identity on the right disappears when the left value is kept. -/
theorem right_identity_keep_left_returns_left :
    decide false true (some .Left) = ok .ReturnLeft := by
  rfl

/-- BidiFlow.scala:77-78. The value of the right flow is dropped. -/
theorem left_identity_keep_left_or_none_maps_right_to_not_used (r : Bool) (keep : KeepKind)
    (drops : keep = .Left ∨ keep = .None) :
    decide true r (some keep) = ok .MapRightToNotUsed := by
  rcases drops with rfl | rfl <;> cases r <;> rfl

/-- BidiFlow.scala:89-90. The value of the left flow is dropped. -/
theorem right_identity_keep_right_or_none_maps_left_to_not_used (keep : KeepKind)
    (drops : keep = .Right ∨ keep = .None) :
    decide false true (some keep) = ok .MapLeftToNotUsed := by
  rcases drops with rfl | rfl <;> rfl

/-- BidiFlow.scala:79-84. `Keep.both` and a function of the caller see `NotUsed` on the left. -/
theorem left_identity_other_combiner_maps_right (r : Bool) (keep : Option KeepKind)
    (other : keep = none ∨ keep = some .Both) :
    decide true r keep = ok .MapRightWithCombine := by
  rcases other with rfl | rfl <;> cases r <;> rfl

/-- BidiFlow.scala:91-95. `Keep.both` and a function of the caller see `NotUsed` on the right. -/
theorem right_identity_other_combiner_maps_left (keep : Option KeepKind)
    (other : keep = none ∨ keep = some .Both) :
    decide false true keep = ok .MapLeftWithCombine := by
  rcases other with rfl | rfl <;> rfl

/-- BidiFlow.scala:96-113. Without an identity the stages of both flows are wired. -/
theorem neither_identity_composes_both (keep : Option KeepKind) :
    decide false false keep = ok .ComposeBoth := by
  rfl

/-- BidiFlow.scala:73-95. An identity on either side is never wired in. -/
theorem identity_shortcut_never_composes_both (l r : Bool) (keep : Option KeepKind)
    (identity : l = true ∨ r = true) :
    decide l r keep ≠ ok .ComposeBoth := by
  rcases keep with _ | keep
  · cases l <;> cases r <;> simp_all [decide, bidi_atop_identity.BidiAtopIdentity.decide]
  · cases keep <;> cases l <;> cases r <;>
      simp_all [decide, bidi_atop_identity.BidiAtopIdentity.decide]

/-- Materialization.scala:23-32. `combine` is the function that `keep` names, or any function. -/
def Names {V : Type} (notUsed : V) (combine : V → V → V) : Option KeepKind → Prop
  | some .Left => ∀ a b, combine a b = a
  | some .Right => ∀ a b, combine a b = b
  | some .None => ∀ a b, combine a b = notUsed
  | some .Both | none => True

/-- The value that the flow built by a strategy materializes to. -/
def built {V : Type} (notUsed : V) (combine : V → V → V) (left right : V) : BidiAtopStrategy → V
  | .ReturnLeft => left
  | .ReturnRight => right
  | .MapLeftToNotUsed | .MapRightToNotUsed => notUsed
  | .MapLeftWithCombine => combine left notUsed
  | .MapRightWithCombine => combine notUsed right
  | .ComposeBoth => combine left right

/-- BidiFlow.scala:68-69,74,86. Leaving an identity out never changes the materialized value: it is
always `combine` of the values of both flows, and the value of an identity is `NotUsed`. -/
theorem every_strategy_materializes_to_the_combined_value {V : Type} (notUsed left right : V)
    (combine : V → V → V) (l r : Bool) (keep : Option KeepKind) (names : Names notUsed combine keep)
    (leftIdentity : l = true → left = notUsed) (rightIdentity : r = true → right = notUsed) :
    ∃ s, decide l r keep = ok s ∧ built notUsed combine left right s = combine left right := by
  rcases keep with _ | keep
  · cases l <;> cases r <;>
      simp_all [decide, bidi_atop_identity.BidiAtopIdentity.decide, built]
  · cases keep <;> cases l <;> cases r <;>
      simp_all [decide, bidi_atop_identity.BidiAtopIdentity.decide, built, Names]

end BidiAtopIdentity.Proofs
