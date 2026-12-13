import HeavyQueueGuard
import SynCheck.Judge
import SynCheck.Model
import SynCheck.Refine
import SynCheck.Spec
open Aeneas Aeneas.Std Result

/-! Model, refinement, specification, and correctness proofs for `section_drop` (#1424):
an owned user closure parameter captured by value into a `LockCell::with` section is
reported iff at least one control-flow path can drop it inside the section. -/

namespace syn_check_judge.section_model
open syn_check_judge replaced_drop section_drop

def joinFate : PathFate → PathFate → PathFate
  | .Dropped, _ | _, .Dropped => .Dropped
  | .Returned, _ | _, .Returned => .Returned
  | .Stored, .Stored => .Stored

def discardFate : PathFate → PathFate
  | .Stored => .Stored
  | .Returned | .Dropped => .Dropped

def pathIsSafe (rule : section_drop.Rule) : PathFate → Bool
  | .Stored => rule.allow_stored
  | .Returned => rule.allow_returned
  | .Dropped => false

def hasUnsafePath (rule : section_drop.Rule) (paths : List PathFate) : Bool :=
  paths.any (fun p => !(pathIsSafe rule p))

def closure (rule : section_drop.Rule) (t : Trait) : Bool :=
  rule.closure_traits.val.any (model.sameTrait · t)

def boundsHaveClosure (rule : section_drop.Rule) (bs : List Trait) : Bool :=
  bs.any (closure rule)

def genericMatches (rule : section_drop.Rule) (n : U32) (g : Generic) : Bool :=
  decide (g.«name» = n) && boundsHaveClosure rule g.bounds.val

def genericIsClosure (rule : section_drop.Rule) (gs : List Generic) (n : U32) : Bool :=
  gs.any (genericMatches rule n)

def nodeIsClosure (rule : section_drop.Rule) (gs : List Generic) : TyNode → Bool
  | .TraitObject => false
  | .Ident n => genericIsClosure rule gs n
  | .Bound t => closure rule t
  | .Other => false

def tyIsClosure (rule : section_drop.Rule) (gs : List Generic) (ty : List TyNode) : Bool :=
  ty.any (nodeIsClosure rule gs)

def paramIsOwnedClosure (rule : section_drop.Rule) (check : SectionCheck) : Bool :=
  !(rule.owned_only && check.is_reference) && tyIsClosure rule check.generics.val check.ty.val

def judge (rule : section_drop.Rule) (check : SectionCheck) : Option U32 :=
  if check.shadowed || !check.captured_by_value then none
  else if !paramIsOwnedClosure rule check then none
  else if hasUnsafePath rule check.paths.val then some check.param_name
  else none

@[step]
theorem join_fate_spec (a b : PathFate) :
    section_drop.join_fate a b ⦃ r => r = joinFate a b ⦄ := by
  cases a <;> cases b <;> simp [section_drop.join_fate, joinFate]

@[step]
theorem discard_fate_spec (f : PathFate) :
    section_drop.discard_fate f ⦃ r => r = discardFate f ⦄ := by
  cases f <;> simp [section_drop.discard_fate, discardFate]

@[step]
theorem path_is_safe_spec (rule : section_drop.Rule) (f : PathFate) :
    section_drop.path_is_safe rule f ⦃ r => r = pathIsSafe rule f ⦄ := by
  cases f <;> simp [section_drop.path_is_safe, pathIsSafe]

@[step]
theorem same_trait_spec (a b : Trait) :
    section_drop.same_trait a b ⦃ r => r = model.sameTrait a b ⦄ := by
  cases a <;> cases b <;> simp [section_drop.same_trait, model.sameTrait]

theorem has_unsafe_path_loop_spec (rule : section_drop.Rule) (paths : Slice PathFate) (i : Usize) :
    section_drop.has_unsafe_path_loop rule paths i
      ⦃ r => r = (paths.val.drop i.val).any (fun p => !(pathIsSafe rule p)) ⦄ := by
  unfold section_drop.has_unsafe_path_loop
  dsimp only
  split
  · have hql : i.val < paths.val.length := by scalar_tac
    rw [model.any_drop_step _ _ _ hql]
    step*
  · have : paths.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by paths.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem has_unsafe_path_spec (rule : section_drop.Rule) (paths : Slice PathFate) :
    section_drop.has_unsafe_path rule paths ⦃ r => r = hasUnsafePath rule paths.val ⦄ := by
  have := has_unsafe_path_loop_spec rule paths 0#usize
  simpa [hasUnsafePath] using this

theorem is_closure_trait_loop_spec (rule : section_drop.Rule) (t : Trait) (i : Usize) :
    section_drop.is_closure_trait_loop rule t i
      ⦃ r => r = (rule.closure_traits.val.drop i.val).any (model.sameTrait · t) ⦄ := by
  unfold section_drop.is_closure_trait_loop
  split
  · have hql : i.val < rule.closure_traits.val.length := by scalar_tac
    rw [model.any_drop_step _ _ _ hql]
    step*
  · have : rule.closure_traits.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by 3 - i.val
decreasing_by scalar_decr_tac

@[step]
theorem is_closure_trait_spec (rule : section_drop.Rule) (t : Trait) :
    section_drop.is_closure_trait rule t ⦃ r => r = closure rule t ⦄ := by
  have := is_closure_trait_loop_spec rule t 0#usize
  simpa [closure] using this

theorem bounds_have_closure_loop_spec (rule : section_drop.Rule) (bs : Slice Trait) (i : Usize) :
    section_drop.bounds_have_closure_loop rule bs i
      ⦃ r => r = (bs.val.drop i.val).any (closure rule) ⦄ := by
  unfold section_drop.bounds_have_closure_loop
  dsimp only
  split
  · have hql : i.val < bs.val.length := by scalar_tac
    rw [model.any_drop_step _ _ _ hql]
    step*
  · have : bs.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by bs.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem bounds_have_closure_spec (rule : section_drop.Rule) (bs : Slice Trait) :
    section_drop.bounds_have_closure rule bs ⦃ r => r = boundsHaveClosure rule bs.val ⦄ := by
  have := bounds_have_closure_loop_spec rule bs 0#usize
  simpa [boundsHaveClosure] using this

@[step]
theorem generic_matches_spec (rule : section_drop.Rule) (g : Generic) (n : U32) :
    section_drop.generic_matches rule g n ⦃ r => r = genericMatches rule n g ⦄ := by
  unfold section_drop.generic_matches genericMatches
  split
  · rename_i h; subst h; simp only [decide_true, Bool.true_and]; step*; simpa [model.deref_val] using r_post
  · rename_i h; simp [h]

theorem generic_is_closure_loop_spec (rule : section_drop.Rule) (gs : Slice Generic) (n : U32) (i : Usize) :
    section_drop.generic_is_closure_loop rule gs n i
      ⦃ r => r = (gs.val.drop i.val).any (genericMatches rule n) ⦄ := by
  unfold section_drop.generic_is_closure_loop
  dsimp only
  split
  · have hql : i.val < gs.val.length := by scalar_tac
    rw [model.any_drop_step _ _ _ hql]
    step*
  · have : gs.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by gs.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem generic_is_closure_spec (rule : section_drop.Rule) (gs : Slice Generic) (n : U32) :
    section_drop.generic_is_closure rule gs n ⦃ r => r = genericIsClosure rule gs.val n ⦄ := by
  have := generic_is_closure_loop_spec rule gs n 0#usize
  simpa [genericIsClosure] using this

@[step]
theorem node_is_closure_spec (rule : section_drop.Rule) (gs : Slice Generic) (node : TyNode) :
    section_drop.node_is_closure rule gs node ⦃ r => r = nodeIsClosure rule gs.val node ⦄ := by
  cases node <;> unfold section_drop.node_is_closure nodeIsClosure <;> step*

theorem ty_is_closure_loop_spec (rule : section_drop.Rule) (gs : Slice Generic) (ty : Slice TyNode) (i : Usize) :
    section_drop.ty_is_closure_loop rule gs ty i
      ⦃ r => r = (ty.val.drop i.val).any (nodeIsClosure rule gs.val) ⦄ := by
  unfold section_drop.ty_is_closure_loop
  dsimp only
  split
  · have hql : i.val < ty.val.length := by scalar_tac
    rw [model.any_drop_step _ _ _ hql]
    step*
  · have : ty.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by ty.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem ty_is_closure_spec (rule : section_drop.Rule) (gs : Slice Generic) (ty : Slice TyNode) :
    section_drop.ty_is_closure rule gs ty ⦃ r => r = tyIsClosure rule gs.val ty.val ⦄ := by
  have := ty_is_closure_loop_spec rule gs ty 0#usize
  simpa [tyIsClosure] using this

@[step]
theorem param_is_owned_closure_spec (rule : section_drop.Rule) (check : SectionCheck) :
    section_drop.param_is_owned_closure rule check ⦃ r => r = paramIsOwnedClosure rule check ⦄ := by
  unfold section_drop.param_is_owned_closure paramIsOwnedClosure
  cases hown : rule.owned_only <;> cases href : check.is_reference <;> simp <;>
    (step*; simpa [model.deref_val] using r_post)

theorem judge_spec (rule : section_drop.Rule) (check : SectionCheck) :
    section_drop.judge rule check ⦃ r => r = judge rule check ⦄ := by
  unfold section_drop.judge judge
  cases hsh : check.shadowed
  · cases hcap : check.captured_by_value
    · simp
    · simp only [Bool.false_or, Bool.not_true, Bool.false_eq_true, ite_false, ite_true]
      step with param_is_owned_closure_spec as ⟨b, hb⟩
      cases b with
      | false =>
        simp [← hb]
      | true =>
        simp only [← hb, Bool.not_true, Bool.false_eq_true, ite_true, ite_false]
        step with has_unsafe_path_spec as ⟨b1, hb1⟩
        rw [model.deref_val] at hb1
        cases b1 with
        | false => simp [← hb1]
        | true => simp [← hb1]
  · simp

end syn_check_judge.section_model

namespace syn_check_judge.section_spec
open syn_check_judge replaced_drop section_drop section_model spec

abbrev RS : section_drop.Rule := SECTION_DROP

/-- A subterm of a parameter's type identifies a user closure: a closure trait bound
(`impl Fn..`, `Box<dyn Fn..>`) or a generic parameter bounded by a closure trait. -/
def ClosureNode (gs : List Generic) : TyNode → Prop
  | .TraitObject => False
  | .Ident n => ClosureGeneric gs n
  | .Bound t => ClosureTrait t
  | .Other => False

/-- The parameter has an owned user closure type (not a reference `&F` / `&dyn Fn`). -/
def OwnedClosureParam (check : SectionCheck) : Prop :=
  check.is_reference = false ∧ ∃ node ∈ check.ty.val, ClosureNode check.generics.val node

/-- The parameter is an owned user closure captured by value into the `with` section,
and at least one control-flow path can drop it inside the section. -/
def DangerousSection (check : SectionCheck) (n : U32) : Prop :=
  check.param_name = n ∧
    check.shadowed = false ∧
    check.captured_by_value = true ∧
    OwnedClosureParam check ∧
    PathFate.Dropped ∈ check.paths.val

/-- Safe forms that must not be reported. -/
def FixedSection (check : SectionCheck) : Prop :=
  check.shadowed = true ∨
    check.captured_by_value = false ∨
    check.is_reference = true ∨
    (∀ node ∈ check.ty.val, ¬ ClosureNode check.generics.val node) ∨
    (∀ f ∈ check.paths.val, f = PathFate.Stored ∨ f = PathFate.Returned)

theorem closure_iff (t : Trait) : section_model.closure RS t = true ↔ ClosureTrait t := by
  cases t <;> simp [section_model.closure, RS, SECTION_DROP, model.sameTrait, ClosureTrait, Array.make_val]

theorem paramIsOwnedClosure_iff (check : SectionCheck) :
    paramIsOwnedClosure RS check = true ↔ OwnedClosureParam check := by
  have hnode : ∀ node, nodeIsClosure RS check.generics.val node = true ↔ ClosureNode check.generics.val node := by
    intro node
    cases node with
    | TraitObject => simp [nodeIsClosure, ClosureNode]
    | Ident n =>
      simp only [nodeIsClosure, genericIsClosure, genericMatches, boundsHaveClosure, ClosureNode,
        ClosureGeneric, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq, closure_iff]
    | Bound t => simp [nodeIsClosure, ClosureNode, closure_iff]
    | Other => simp [nodeIsClosure, ClosureNode]
  have hown : RS.owned_only = true := by simp [RS, SECTION_DROP]
  simp only [paramIsOwnedClosure, tyIsClosure, OwnedClosureParam, hown,
    Bool.true_and, Bool.and_eq_true, Bool.not_eq_true', List.any_eq_true, hnode]

theorem hasUnsafePath_iff (paths : List PathFate) :
    hasUnsafePath RS paths = true ↔ PathFate.Dropped ∈ paths := by
  simp only [hasUnsafePath, List.any_eq_true]
  constructor
  · rintro ⟨p, hp, hunsafe⟩
    cases p with
    | Stored => simp [pathIsSafe, RS, SECTION_DROP] at hunsafe
    | Returned => simp [pathIsSafe, RS, SECTION_DROP] at hunsafe
    | Dropped => exact hp
  · intro h
    exact ⟨PathFate.Dropped, h, by simp [pathIsSafe]⟩

theorem section_reported_is_dangerous (check : SectionCheck) (n : U32) :
    section_model.judge RS check = some n → DangerousSection check n := by
  unfold section_model.judge
  by_cases hsh : check.shadowed = true
  · simp [hsh]
  · simp only [Bool.not_eq_true] at hsh
    by_cases hcap : check.captured_by_value = true
    · by_cases hown : paramIsOwnedClosure RS check = true
      · by_cases hdrop : hasUnsafePath RS check.paths.val = true
        · simp only [hsh, hcap, hown, hdrop, Bool.false_or, Bool.not_true, Bool.false_eq_true,
            ite_false, ite_true, Option.some.injEq]
          intro hn
          exact ⟨hn, hsh, hcap, (paramIsOwnedClosure_iff check).1 hown, (hasUnsafePath_iff _).1 hdrop⟩
        · simp [hsh, hcap, hown, hdrop]
      · simp [hsh, hcap, hown]
    · simp [hsh, hcap]

theorem section_dangerous_is_reported (check : SectionCheck) (n : U32) :
    DangerousSection check n → section_model.judge RS check = some n := by
  rintro ⟨hn, hsh, hcap, hown, hdrop⟩
  unfold section_model.judge
  have hown' := (paramIsOwnedClosure_iff check).2 hown
  have hdrop' := (hasUnsafePath_iff _).2 hdrop
  simp [hn, hsh, hcap, hown', hdrop']

theorem section_fixed_is_not_reported (check : SectionCheck) (hfix : FixedSection check) :
    section_model.judge RS check = none := by
  cases h : section_model.judge RS check with
  | none => rfl
  | some n =>
    exfalso
    obtain ⟨-, hsh, hcap, ⟨href, node, hnode_mem, hnode_cl⟩, hdrop⟩ :=
      section_reported_is_dangerous check n h
    rcases hfix with hsh' | hcap' | href' | hno_cl | hsafe
    · simp [hsh] at hsh'
    · simp [hcap] at hcap'
    · simp [href] at href'
    · exact hno_cl node hnode_mem hnode_cl
    · rcases hsafe PathFate.Dropped hdrop with h1 | h2
      · cases h1
      · cases h2

theorem join_fate_comm (a b : PathFate) : joinFate a b = joinFate b a := by
  cases a <;> cases b <;> rfl

theorem join_fate_assoc (a b c : PathFate) : joinFate (joinFate a b) c = joinFate a (joinFate b c) := by
  cases a <;> cases b <;> cases c <;> rfl

theorem join_fate_idem (a : PathFate) : joinFate a a = a := by
  cases a <;> rfl

theorem discard_fate_drops_returned :
    discardFate .Stored = .Stored ∧ discardFate .Returned = .Dropped ∧ discardFate .Dropped = .Dropped :=
  ⟨rfl, rfl, rfl⟩

theorem section_engine_reports_only_dangerous (check : SectionCheck) :
    section_drop.judge SECTION_DROP check ⦃ r => ∀ n, r = some n → DangerousSection check n ⦄ := by
  have := section_model.judge_spec SECTION_DROP check
  apply WP.spec_mono this
  intro r hr n hn; subst hr; exact section_reported_is_dangerous check n hn

theorem section_engine_misses_nothing (check : SectionCheck) (n : U32) (hd : DangerousSection check n) :
    section_drop.judge SECTION_DROP check ⦃ r => r = some n ⦄ := by
  have := section_model.judge_spec SECTION_DROP check
  apply WP.spec_mono this
  intro r hr; subst hr; exact section_dangerous_is_reported check n hd

theorem section_engine_passes_fixed (check : SectionCheck) (hfix : FixedSection check) :
    section_drop.judge SECTION_DROP check ⦃ r => r = none ⦄ := by
  have := section_model.judge_spec SECTION_DROP check
  apply WP.spec_mono this
  intro r hr; subst hr; exact section_fixed_is_not_reported check hfix

end syn_check_judge.section_spec
