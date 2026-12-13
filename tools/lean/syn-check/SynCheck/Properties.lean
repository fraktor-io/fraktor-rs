import HeavyQueueGuard
import SynCheck.Refine
import SynCheck.Spec
open Aeneas Aeneas.Std Result

/-! The engine with the rule `LOCK_CALLBACK` reports exactly the dangerous assignments. -/

namespace syn_check_judge.spec
open syn_check_judge replaced_drop model

abbrev R : Rule := LOCK_CALLBACK

theorem closure_iff (t : Trait) : closure R t = true ↔ ClosureTrait t := by
  cases t <;> simp [closure, R, LOCK_CALLBACK, sameTrait, ClosureTrait, Array.make_val]

theorem guardKind_iff (k : BindingKind) : guardKind R k = true ↔ GuardBinding k := by
  cases k <;> simp [guardKind, R, LOCK_CALLBACK, sameKind, GuardBinding, Array.make_val]

theorem ownerMatches_iff (o : Option U32) (d : U32) :
    ownerMatches R o d = true ↔ ∀ x, o = some x → d = x := by
  cases o <;> simp [ownerMatches, R, LOCK_CALLBACK, eq_comm]

theorem fieldHoldsForeign_iff (cx : Context) (f : FieldRef) :
    fieldHoldsForeign R cx f = true ↔ HoldsForeign cx f := by
  have hnode : ∀ (d : FieldDecl) node,
      nodeIsForeign R cx d.generics.val node = true ↔ ForeignNode cx d node := by
    intro d node
    cases node with
    | TraitObject => simp [nodeIsForeign, R, LOCK_CALLBACK, ForeignNode]
    | Ident n =>
      simp only [nodeIsForeign, genericIsClosure, genericMatches, boundsHaveClosure, ForeignNode,
        ClosureGeneric, List.any_eq_true, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, closure_iff]
    | Bound t => simp [nodeIsForeign, ForeignNode, closure_iff]
    | Other => simp [nodeIsForeign, ForeignNode]
  simp only [fieldHoldsForeign, declMatches, tyHoldsForeign, HoldsForeign, List.any_eq_true,
    Bool.and_eq_true, decide_eq_true_eq, hnode, ownerMatches_iff, and_assoc]

theorem foreignOnTheWay_some (cx : Context) (steps : List Step) (f : U32) :
    foreignOnTheWay R cx steps = some f →
      ∃ fr : FieldRef, fr.«name» = f ∧ Step.Field fr ∈ steps ∧ HoldsForeign cx fr := by
  intro h
  obtain ⟨s, hs, hf⟩ := List.exists_of_findSome?_eq_some h
  cases s with
  | Field fr =>
    by_cases hn : fieldHoldsForeign R cx fr = true
    · simp only [foreignStep, hn, ite_true, Option.some.injEq] at hf
      exact ⟨fr, hf, hs, (fieldHoldsForeign_iff cx _).1 hn⟩
    · simp [foreignStep, hn] at hf
  | _ => simp [foreignStep] at hf

theorem foreignOnTheWay_none (cx : Context) (steps : List Step) :
    foreignOnTheWay R cx steps = none ↔ ∀ f, Step.Field f ∈ steps → ¬ HoldsForeign cx f := by
  simp only [foreignOnTheWay, List.findSome?_eq_none_iff]
  constructor
  · intro h f hf hh
    have := h _ hf
    simp [foreignStep, (fieldHoldsForeign_iff cx f).2 hh] at this
  · intro h s hs
    cases s <;> simp only [foreignStep]
    rename_i n
    have := h n hs
    rw [← fieldHoldsForeign_iff] at this
    simp [this]

theorem firstForeign_some (cx : Context) (fs : List FieldRef) (f : U32) :
    firstForeign R cx fs = some f → ∃ fr ∈ fs, fr.«name» = f ∧ HoldsForeign cx fr := by
  intro h
  simp only [firstForeign, Option.map_eq_some_iff] at h
  obtain ⟨fr, hfr, hn⟩ := h
  exact ⟨fr, List.mem_of_find?_eq_some hfr, hn, (fieldHoldsForeign_iff cx fr).1 (List.find?_some hfr)⟩

theorem firstForeign_none (cx : Context) (fs : List FieldRef) :
    firstForeign R cx fs = none ↔ ∀ f ∈ fs, ¬ HoldsForeign cx f := by
  simp only [firstForeign, Option.map_eq_none_iff, List.find?_eq_none, ← fieldHoldsForeign_iff,
    Bool.not_eq_true]

theorem innermost_iff (bs : List Binding) (n : U32) :
    ∀ k, k ≤ bs.length → ∀ j, model.innermost bs n k = some j ↔
      ∃ h : j < bs.length, j < k ∧ bs[j].«name» = some n ∧
        ∀ m (hm : m < bs.length), j < m → m < k → bs[m].«name» ≠ some n := by
  intro k; induction k with
  | zero => simp [model.innermost]
  | succ k ih =>
    intro hk j
    have hkl : k < bs.length := by scalar_tac
    simp only [model.innermost, getElem!_pos bs k hkl]
    split
    · rename_i hn
      constructor
      · intro h; cases h
        exact ⟨hkl, by scalar_tac, hn, fun m hm h1 h2 => by scalar_tac⟩
      · rintro ⟨hj, hjk, hjn, hmax⟩
        rcases Nat.lt_or_ge j k with h | h
        · exact absurd hn (hmax k hkl h (by scalar_tac))
        · simp; scalar_tac
    · rename_i hn
      rw [ih (by scalar_tac) j]
      constructor
      · rintro ⟨hj, hjk, hjn, hmax⟩
        refine ⟨hj, by scalar_tac, hjn, fun m hm h1 h2 => ?_⟩
        rcases Nat.lt_or_ge m k with h | h
        · exact hmax m hm h1 h
        · have : m = k := by scalar_tac
          subst this; exact hn
      · rintro ⟨hj, hjk, hjn, hmax⟩
        rcases Nat.lt_or_ge j k with h | h
        · exact ⟨hj, h, hjn, fun m hm h1 h2 => hmax m hm h1 (by scalar_tac)⟩
        · have : j = k := by scalar_tac
          subst this; exact absurd hjn hn

theorem innermost_spec_iff (bs : List Binding) (n : U32) (j : Nat) :
    model.innermost bs n bs.length = some j ↔ Innermost bs n j := by
  rw [innermost_iff bs n bs.length (le_refl _) j]
  constructor
  · rintro ⟨hj, -, hjn, hmax⟩; exact ⟨hj, hjn, fun m hm h1 => hmax m hm h1 hm⟩
  · rintro ⟨hj, hjn, hmax⟩; exact ⟨hj, hj, hjn, fun m hm h1 _ => hmax m hm h1⟩

theorem bare_iff (p : Place) : bare p = true ↔ Bare p := by
  simp only [bare, Bare, Bool.and_eq_true, List.all_eq_true]
  constructor
  · rintro ⟨hs, hr⟩
    refine ⟨fun s hs' => ?_, fun h => by simp [h, rootNotOther] at hr⟩
    have := hs s hs'; cases s <;> simp [parenOrGroup] at this ⊢
  · rintro ⟨hs, hr⟩
    refine ⟨fun s hs' => ?_, ?_⟩
    · rcases hs s hs' with h | h <;> simp [h, parenOrGroup]
    · cases h : p.root <;> simp [rootNotOther, h] at hr ⊢

theorem placeStep_iff (s : Step) : placeStep s = true ↔ PlaceStep s := by
  cases s <;> simp [placeStep, PlaceStep]

theorem writtenBinding_iff (cx : Context) (p : Place) (j : Nat) :
    writtenBinding R cx p = some j ↔ WritesThrough cx p j := by
  unfold writtenBinding WritesThrough
  have hsteps : (p.steps.val.all placeStep = true) ↔ ∀ s ∈ p.steps.val, PlaceStep s := by
    simp [List.all_eq_true, placeStep_iff]
  by_cases hb : bare p = true
  · simp only [hb, ite_true, reduceCtorEq, false_iff]
    intro h; exact h.1 ((bare_iff p).1 hb)
  · have hnb : ¬ Bare p := fun h => hb ((bare_iff p).2 h)
    simp only [hb, Bool.false_eq_true, ite_false]
    by_cases ha : p.steps.val.all placeStep = true
    · simp only [ha, ite_true]
      have hall := hsteps.1 ha
      unfold rootBinding
      cases hr : p.root with
      | Ident n =>
        simp only
        constructor
        · intro h
          split at h
          · rename_i b hi
            split at h
            · rename_i hg
              cases h
              have hin := (innermost_spec_iff _ _ _).1 hi
              obtain ⟨hj, _, _⟩ := id hin
              refine ⟨hnb, hall, n, rfl, hin, hj, ?_⟩
              rw [getElem!_pos cx.bindings.val j hj] at hg
              exact (guardKind_iff _).1 hg
            · cases h
          · cases h
        · rintro ⟨-, -, n', hn', hin, hj, hg⟩
          cases hn'
          rw [(innermost_spec_iff _ _ _).2 hin]
          simp only [getElem!_pos cx.bindings.val j hj, (guardKind_iff _).2 hg, ite_true]
      | Path => simp
      | Other => simp
    · simp only [ha, Bool.false_eq_true, ite_false, reduceCtorEq, false_iff]
      intro h; exact ha (hsteps.2 h.2.1)

theorem foreignThroughGuard_some (cx : Context) (p : Place) (f : U32) :
    foreignThroughGuard R cx p = some f →
      ∃ fr : FieldRef, fr.«name» = f ∧ HoldsForeign cx fr ∧ ∃ j, WritesThrough cx p j ∧
        ∃ h : j < cx.bindings.length, fr ∈ cx.bindings.val[j].fields.val := by
  unfold foreignThroughGuard
  split
  · intro h; cases h
  · rename_i j hj
    intro h
    have hw := (writtenBinding_iff cx p j).1 hj
    have hjl : j < cx.bindings.val.length := writtenBinding_lt R cx p j hj
    rw [getElem!_pos cx.bindings.val j hjl] at h
    obtain ⟨fr, hmem, hn, hf⟩ := firstForeign_some cx _ f h
    exact ⟨fr, hn, hf, j, hw, hjl, hmem⟩

theorem foreignThroughGuard_none (cx : Context) (p : Place) :
    foreignThroughGuard R cx p = none ↔
      ∀ j, WritesThrough cx p j → ∀ (h : j < cx.bindings.length),
        ∀ f ∈ cx.bindings.val[j].fields.val, ¬ HoldsForeign cx f := by
  unfold foreignThroughGuard
  split
  · rename_i hj
    simp only [true_iff]
    intro j hw
    rw [← writtenBinding_iff] at hw
    simp [hw] at hj
  · rename_i j hj
    have hjl : j < cx.bindings.val.length := writtenBinding_lt R cx p j hj
    have hw := (writtenBinding_iff cx p j).1 hj
    rw [getElem!_pos cx.bindings.val j hjl, firstForeign_none]
    constructor
    · intro h j' hw' hj' f hf
      have : j' = j := by
        rw [← writtenBinding_iff] at hw'; rw [hw'] at hj; cases hj; rfl
      subst this; exact h f hf
    · intro h f hf; exact h j hw hjl f hf

/-- No false alarm: a reported field is dropped by a dangerous assignment, in the syntactic sense
of `Dangerous`. -/
theorem reported_is_dangerous (cx : Context) (a : Assign) (f : U32) :
    model.judge R cx a = some f → Dangerous cx a f := by
  unfold model.judge
  have hl : R.only_while_live = true := by simp [R, LOCK_CALLBACK]
  have hg : R.through_bound_guards = true := by simp [R, LOCK_CALLBACK]
  simp only [hl, Bool.true_and]
  by_cases hlive : a.live = true
  · simp only [hlive, Bool.not_true, Bool.false_eq_true, ite_false]
    cases hn : foreignOnTheWay R cx a.place.steps.val with
    | some n =>
      intro h; cases h
      obtain ⟨fr, hn', hmem, hf⟩ := foreignOnTheWay_some cx _ _ hn
      exact ⟨hlive, fr, hn', hf, Or.inl hmem⟩
    | none =>
      simp only [hg, ite_true]
      intro h
      obtain ⟨fr, hn', hf, j, hw, hj, hmem⟩ := foreignThroughGuard_some cx _ f h
      exact ⟨hlive, fr, hn', hf, Or.inr ⟨j, hw, hj, hmem⟩⟩
  · simp [hlive]

/-- No miss: every dangerous assignment is reported. -/
theorem dangerous_is_reported (cx : Context) (a : Assign) (f : U32) :
    Dangerous cx a f → ∃ f', model.judge R cx a = some f' := by
  rintro ⟨hlive, f, -, hf, hway⟩
  unfold model.judge
  have hl : R.only_while_live = true := by simp [R, LOCK_CALLBACK]
  have hg : R.through_bound_guards = true := by simp [R, LOCK_CALLBACK]
  simp only [hl, hlive, hg, Bool.not_true, Bool.and_false, Bool.false_eq_true, ite_false, ite_true]
  cases hn : foreignOnTheWay R cx a.place.steps.val with
  | some n => exact ⟨n, rfl⟩
  | none =>
    simp only
    rcases hway with hmem | ⟨j, hw, hj, hmem⟩
    · exact absurd hf ((foreignOnTheWay_none cx _).1 hn f hmem)
    · cases ht : foreignThroughGuard R cx a.place with
      | some f' => exact ⟨f', rfl⟩
      | none => exact absurd hf ((foreignThroughGuard_none cx _).1 ht j hw hj f hmem)

/-- No false alarm on the fixed forms. -/
theorem fixed_is_not_reported (cx : Context) (a : Assign) (hfix : Fixed cx a) :
    model.judge R cx a = none := by
  cases h : model.judge R cx a with
  | none => rfl
  | some f =>
    exfalso
    obtain ⟨hlive, f, -, hf, hway⟩ := reported_is_dangerous cx a f h
    rcases hfix with hm | hr | ⟨hown, hguard⟩ | ⟨hown, hplain⟩
    · simp [MovedOut, hlive] at hm
    · rcases hway with hmem | ⟨j, hw, -⟩
      · have := hr.1 _ hmem; simp at this
      · exact hw.1 hr
    · rcases hway with hmem | ⟨j, hw, hj, hmem⟩
      · exact hown f hmem hf
      · exact hguard j hw hj f hmem hf
    · rcases hway with hmem | ⟨j, hw, hj, -⟩
      · exact hown f hmem hf
      · obtain ⟨-, -, n, hn, hin, hj', hgk⟩ := hw
        exact hplain n j hn hin hj' hgk

/-! The same three facts about the translated Rust engine. The specs also say that `judge`
returns a value: no panic, overflow or out-of-bounds index. -/

theorem engine_reports_only_dangerous (cx : Context) (a : Assign) :
    replaced_drop.judge LOCK_CALLBACK cx a ⦃ r => ∀ f, r = some f → Dangerous cx a f ⦄ := by
  have := judge_spec LOCK_CALLBACK cx a
  apply WP.spec_mono this
  intro r hr f hf; subst hr; exact reported_is_dangerous cx a f hf

theorem engine_misses_nothing (cx : Context) (a : Assign) (f : U32) (hd : Dangerous cx a f) :
    replaced_drop.judge LOCK_CALLBACK cx a ⦃ r => r.isSome ⦄ := by
  have := judge_spec LOCK_CALLBACK cx a
  apply WP.spec_mono this
  intro r hr; subst hr
  obtain ⟨f', hf'⟩ := dangerous_is_reported cx a f hd
  rw [hf']; rfl

theorem engine_passes_fixed (cx : Context) (a : Assign) (hfix : Fixed cx a) :
    replaced_drop.judge LOCK_CALLBACK cx a ⦃ r => r = none ⦄ := by
  have := judge_spec LOCK_CALLBACK cx a
  apply WP.spec_mono this
  intro r hr; subst hr; exact fixed_is_not_reported cx a hfix

end syn_check_judge.spec
