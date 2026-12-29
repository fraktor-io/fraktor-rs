/-
Proofs about `RuntimeChoice::decide` (`crates/actor/domain/src/actor_system/runtime_choice.rs`, #3601)
against `Offered` and `OnlyOffer`, which list the runtimes that a system could start on.
`Spec.lean` says where they come from.

Every theorem holds for every `usize` of defaults and for every combination of a setup and a
boundary. No hypothesis leaves an input out.
-/
import RuntimeChoice.Funs
import RuntimeChoice.Spec

namespace RuntimeChoice.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain RuntimeChoice.Spec

abbrev Choice := actor_system.runtime_choice.RuntimeChoice

/-- `decide` ends without a panic and with `choice`. -/
def Decides (hasSetup : Bool) (defaults : Usize) (hasBoundary : Bool) (choice : Choice) : Prop :=
  actor_system.runtime_choice.RuntimeChoice.decide hasSetup defaults hasBoundary = ok choice

/-- The runtime that `choice` starts the system on, or none when `choice` refuses it. -/
def startsOn : Choice → Option Source
  | .UseBoundary => some .boundary
  | .UseSetup => some .setup
  | .UseDefault => some (.default 0)
  | .RefuseNoDefault => none
  | .RefuseBoth => none
  | .RefuseAmbiguousDefault => none

/- Informal: a chosen runtime is offered, and a default is not the boundary. -/
theorem offered_boundary (setup boundary : Bool) (defaults : Nat) :
    Offered setup defaults boundary .boundary ↔ boundary = true := by
  simp [Offered, Chosen]

/- Informal: a chosen runtime is offered, and a default is not the setup. -/
theorem offered_setup (setup boundary : Bool) (defaults : Nat) :
    Offered setup defaults boundary .setup ↔ setup = true := by
  simp [Offered, Chosen]

/- Informal: nobody chooses a default, so it is offered only when neither of the two sources that
can be chosen was. -/
theorem offered_default (setup boundary : Bool) (defaults index : Nat) :
    Offered setup defaults boundary (.default index) ↔
      index < defaults ∧ setup = false ∧ boundary = false := by
  constructor
  · rintro (h | ⟨⟨i, hlt, heq⟩, hnone⟩)
    · exact h.elim
    · cases heq
      exact ⟨hlt, by simpa [Chosen] using hnone .setup, by simpa [Chosen] using hnone .boundary⟩
  · rintro ⟨hlt, rfl, rfl⟩
    refine Or.inr ⟨⟨index, hlt, rfl⟩, fun other h => ?_⟩
    cases other <;> simp [Chosen] at h

/- Informal: the boundary stands alone exactly when the setup brings nothing, because a chosen
boundary silences the defaults. -/
theorem only_boundary (setup boundary : Bool) (defaults : Nat) :
    OnlyOffer setup defaults boundary .boundary ↔ boundary = true ∧ setup = false := by
  constructor
  · rintro ⟨h, honly⟩
    refine ⟨(offered_boundary ..).mp h, ?_⟩
    cases setup
    · rfl
    · exact absurd (honly .setup ((offered_setup ..).mpr rfl)) (by simp)
  · rintro ⟨rfl, rfl⟩
    refine ⟨(offered_boundary ..).mpr rfl, fun other h => ?_⟩
    cases other with
    | boundary => rfl
    | setup => exact absurd ((offered_setup ..).mp h) (by simp)
    | default i => exact absurd ((offered_default ..).mp h).2.2 (by simp)

/- Informal: as `only_boundary`, with the two sources exchanged. -/
theorem only_setup (setup boundary : Bool) (defaults : Nat) :
    OnlyOffer setup defaults boundary .setup ↔ setup = true ∧ boundary = false := by
  constructor
  · rintro ⟨h, honly⟩
    refine ⟨(offered_setup ..).mp h, ?_⟩
    cases boundary
    · rfl
    · exact absurd (honly .boundary ((offered_boundary ..).mpr rfl)) (by simp)
  · rintro ⟨rfl, rfl⟩
    refine ⟨(offered_setup ..).mpr rfl, fun other h => ?_⟩
    cases other with
    | setup => rfl
    | boundary => exact absurd ((offered_boundary ..).mp h) (by simp)
    | default i => exact absurd ((offered_default ..).mp h).2.1 (by simp)

/- Informal: with two defaults, the first and the second are both offered, so none stands alone. -/
theorem only_default (setup boundary : Bool) (defaults index : Nat) :
    OnlyOffer setup defaults boundary (.default index) ↔
      setup = false ∧ boundary = false ∧ defaults = 1 ∧ index = 0 := by
  constructor
  · rintro ⟨h, honly⟩
    obtain ⟨hlt, rfl, rfl⟩ := (offered_default ..).mp h
    have same (i : Nat) (hi : i < defaults) : i = index := by
      simpa using honly (.default i) ((offered_default ..).mpr ⟨hi, rfl, rfl⟩)
    have hzero := same 0 (Nat.zero_lt_of_lt hlt)
    rcases defaults with _ | _ | n
    · exact absurd hlt (Nat.not_lt_zero _)
    · exact ⟨rfl, rfl, rfl, hzero.symm⟩
    · have hone := same 1 (Nat.one_lt_succ_succ n)
      exact absurd (hzero.trans hone.symm) (by decide)
  · rintro ⟨rfl, rfl, rfl, rfl⟩
    refine ⟨(offered_default ..).mpr ⟨Nat.zero_lt_one, rfl, rfl⟩, fun other h => ?_⟩
    cases other with
    | boundary => exact absurd ((offered_boundary ..).mp h) (by simp)
    | setup => exact absurd ((offered_setup ..).mp h) (by simp)
    | default i => rw [Nat.lt_one_iff.mp ((offered_default ..).mp h).1]

/- Informal: one branch answers `UseBoundary`, the one of `only_boundary`. -/
theorem uses_boundary_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .UseBoundary ↔
      OnlyOffer setup defaults.val boundary .boundary := by
  rw [only_boundary]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: one branch answers `UseSetup`, the one of `only_setup`. -/
theorem uses_setup_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .UseSetup ↔ OnlyOffer setup defaults.val boundary .setup := by
  rw [only_setup]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: `UseDefault` needs a count of one, and then `only_default` leaves the first default. -/
theorem uses_default_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .UseDefault ↔
      OnlyOffer setup defaults.val boundary (.default 0) := by
  rw [only_default]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: nothing is offered when nothing was chosen and the count is zero. -/
theorem refuses_no_default_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .RefuseNoDefault ↔
      ∀ source, ¬ Offered setup defaults.val boundary source := by
  have none_offered : (∀ source, ¬ Offered setup defaults.val boundary source) ↔
      setup = false ∧ boundary = false ∧ defaults.val = 0 := by
    constructor
    · intro hnone
      have hsetup : setup = false := by simpa [offered_setup] using hnone .setup
      have hboundary : boundary = false := by simpa [offered_boundary] using hnone .boundary
      refine ⟨hsetup, hboundary, Nat.eq_zero_of_not_pos fun hpos => ?_⟩
      exact hnone (.default 0) ((offered_default ..).mpr ⟨hpos, hsetup, hboundary⟩)
    · rintro ⟨hsetup, hboundary, hzero⟩ source
      cases source <;> simp [offered_boundary, offered_setup, offered_default, *]
  rw [none_offered]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: the two sources that a caller can choose are the boundary and the setup. -/
theorem refuses_both_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .RefuseBoth ↔
      Offered setup defaults.val boundary .boundary ∧
        Offered setup defaults.val boundary .setup := by
  rw [offered_boundary, offered_setup]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: two different defaults are offered exactly when nothing was chosen and the count is at
least two. -/
theorem refuses_ambiguous_default_iff (setup boundary : Bool) (defaults : Usize) :
    Decides setup defaults boundary .RefuseAmbiguousDefault ↔
      ∃ first second, first ≠ second ∧ Offered setup defaults.val boundary (.default first) ∧
        Offered setup defaults.val boundary (.default second) := by
  have two_offered : (∃ first second, first ≠ second ∧
      Offered setup defaults.val boundary (.default first) ∧
        Offered setup defaults.val boundary (.default second)) ↔
      setup = false ∧ boundary = false ∧ 1 < defaults.val := by
    constructor
    · rintro ⟨first, second, hne, hfirst, hsecond⟩
      obtain ⟨hfirst, hsetup, hboundary⟩ := (offered_default ..).mp hfirst
      have hsecond := ((offered_default ..).mp hsecond).1
      refine ⟨hsetup, hboundary, Nat.lt_of_not_le fun hle => hne ?_⟩
      rw [Nat.lt_one_iff.mp (Nat.lt_of_lt_of_le hfirst hle),
        Nat.lt_one_iff.mp (Nat.lt_of_lt_of_le hsecond hle)]
    · rintro ⟨hsetup, hboundary, hlt⟩
      exact ⟨0, 1, Nat.zero_ne_one,
        (offered_default ..).mpr ⟨Nat.zero_lt_of_lt hlt, hsetup, hboundary⟩,
        (offered_default ..).mpr ⟨hlt, hsetup, hboundary⟩⟩
  rw [two_offered]
  cases setup <;> cases boundary <;> rcases h : defaults.val with _ | _ | n <;>
    simp [Decides, actor_system.runtime_choice.RuntimeChoice.decide, h]

/- Informal: the three choices that start a system each name the only runtime that is offered. -/
theorem starts_on_iff_only_offer (setup boundary : Bool) (defaults : Usize) (source : Source) :
    (∃ choice, Decides setup defaults boundary choice ∧ startsOn choice = some source) ↔
      OnlyOffer setup defaults.val boundary source := by
  constructor
  · rintro ⟨choice, hdecides, hstarts⟩
    cases choice <;> simp only [startsOn, Option.some.injEq, reduceCtorEq] at hstarts <;>
      subst hstarts
    · exact (uses_boundary_iff ..).mp hdecides
    · exact (uses_setup_iff ..).mp hdecides
    · exact (uses_default_iff ..).mp hdecides
  · intro honly
    cases source with
    | boundary => exact ⟨_, (uses_boundary_iff ..).mpr honly, rfl⟩
    | setup => exact ⟨_, (uses_setup_iff ..).mpr honly, rfl⟩
    | default index =>
      obtain ⟨-, -, -, rfl⟩ := (only_default ..).mp honly
      exact ⟨_, (uses_default_iff ..).mpr honly, rfl⟩

/- Informal: by `starts_on_iff_only_offer`. A system starts exactly when one runtime is offered, so
it is refused both with none and with several. -/
theorem starts_iff_exactly_one_runtime (setup boundary : Bool) (defaults : Usize) :
    (∃ choice, Decides setup defaults boundary choice ∧ startsOn choice ≠ none) ↔
      ∃ source, OnlyOffer setup defaults.val boundary source := by
  constructor
  · rintro ⟨choice, hdecides, hstarts⟩
    obtain ⟨source, hsource⟩ := Option.ne_none_iff_exists'.mp hstarts
    exact ⟨source, (starts_on_iff_only_offer ..).mp ⟨choice, hdecides, hsource⟩⟩
  · rintro ⟨source, honly⟩
    obtain ⟨choice, hdecides, hstarts⟩ := (starts_on_iff_only_offer ..).mpr honly
    exact ⟨choice, hdecides, by simp [hstarts]⟩

end RuntimeChoice.Proofs
