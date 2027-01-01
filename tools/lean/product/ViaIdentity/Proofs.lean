/-
The definitions `combined`, `sourceVia`, `flowVia` and `flowTo` of
crates/stream/kernel/specs/interface/via_identity_contract.qnt
for every pair of sides, every combiner and materialized values of any type.
The rules come from Source.viaMat, Source.scala:70-88, Flow.viaMat, Flow.scala:85-115, and Flow.toMat,
Flow.scala:157-164, of Apache Pekko v2.0.0.
-/
import ViaIdentity.Funs

namespace ViaIdentity.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.traversal
open via_strategy (ViaStrategy)
open keep_kind (KeepKind)

abbrev source := via_identity.ViaIdentity.source
abbrev flow := via_identity.ViaIdentity.flow

/-- Source.scala:73-75. A source comes back itself when its value is kept. -/
theorem source_keep_left_returns_the_source :
    source true (some .Left) = ok .ReturnLeft := by
  rfl

/-- Source.scala:76-80. The source is reused and its value dropped. -/
theorem source_keep_right_or_none_reuses_the_source (keep : KeepKind)
    (drops : keep = .Right ∨ keep = .None) :
    source true (some keep) = ok .MapLeft := by
  rcases drops with rfl | rfl <;> rfl

/-- Source.scala:81-84. `Keep.both` and a function of the caller wire the identity in. -/
theorem source_other_combiner_wires_the_identity (keep : Option KeepKind)
    (other : keep = none ∨ keep = some .Both) :
    source true keep = ok .Compose := by
  rcases other with rfl | rfl <;> rfl

/-- Source.scala:85-88. Any other flow is wired in. -/
theorem source_wires_any_other_flow (keep : Option KeepKind) :
    source false keep = ok .Compose := by
  rfl

/-- Flow.scala:89 and Flow.scala:159. The right side comes back itself when its value is kept. -/
theorem flow_left_identity_keep_right_returns_right (r : Bool) :
    flow true r (some .Right) = ok .ReturnRight := by
  cases r <;> rfl

/-- Flow.scala:90-97. The right side is reused for every other combiner. -/
theorem flow_left_identity_reuses_right (r : Bool) (keep : Option KeepKind)
    (other : keep ≠ some .Right) :
    flow true r keep = ok .MapRight := by
  rcases keep with _ | keep
  · cases r <;> rfl
  · cases keep <;> cases r <;> first | rfl | exact absurd rfl other

/-- Flow.scala:100. The left side comes back itself when its value is kept. -/
theorem flow_right_identity_keep_left_returns_left :
    flow false true (some .Left) = ok .ReturnLeft := by
  rfl

/-- Flow.scala:101-109. The left side is reused for every other combiner. -/
theorem flow_right_identity_reuses_left (keep : Option KeepKind) (other : keep ≠ some .Left) :
    flow false true keep = ok .MapLeft := by
  rcases keep with _ | keep
  · rfl
  · cases keep <;> first | rfl | exact absurd rfl other

/-- Flow.scala:110-114. Without an identity both sides are wired. -/
theorem flow_neither_identity_wires_both (keep : Option KeepKind) :
    flow false false keep = ok .Compose := by
  rfl

/-- Materialization.scala:23-32. `combine` is the function that `keep` names, or any function. -/
def Names {V : Type} (notUsed : V) (combine : V → V → V) : Option KeepKind → Prop
  | some .Left => ∀ a b, combine a b = a
  | some .Right => ∀ a b, combine a b = b
  | some .None => ∀ a b, combine a b = notUsed
  | some .Both | none => True

/-- The value that the graph built by a strategy materializes to. -/
def built {V : Type} (notUsed : V) (combine : V → V → V) (left right : V) : ViaStrategy → V
  | .ReturnLeft => left
  | .ReturnRight => right
  | .MapLeft => combine left notUsed
  | .MapRight => combine notUsed right
  | .Compose => combine left right

/-- Source.scala:70-88. Leaving the identity out never changes the materialized value of a source. -/
theorem source_materializes_to_the_combined_value {V : Type} (notUsed left right : V)
    (combine : V → V → V) (r : Bool) (keep : Option KeepKind) (names : Names notUsed combine keep)
    (rightIdentity : r = true → right = notUsed) :
    ∃ s, source r keep = ok s ∧ built notUsed combine left right s = combine left right := by
  rcases keep with _ | keep
  · cases r <;> simp_all [source, via_identity.ViaIdentity.source, built]
  · cases keep <;> cases r <;>
      simp_all [source, via_identity.ViaIdentity.source, built, Names]

/-- Flow.scala:85-115 and Flow.scala:157-164. Leaving an identity out never changes the materialized
value of a flow or a sink. -/
theorem flow_materializes_to_the_combined_value {V : Type} (notUsed left right : V)
    (combine : V → V → V) (l r : Bool) (keep : Option KeepKind) (names : Names notUsed combine keep)
    (leftIdentity : l = true → left = notUsed) (rightIdentity : r = true → right = notUsed) :
    ∃ s, flow l r keep = ok s ∧ built notUsed combine left right s = combine left right := by
  rcases keep with _ | keep
  · cases l <;> cases r <;> simp_all [flow, via_identity.ViaIdentity.flow, built]
  · cases keep <;> cases l <;> cases r <;>
      simp_all [flow, via_identity.ViaIdentity.flow, built, Names]

end ViaIdentity.Proofs
