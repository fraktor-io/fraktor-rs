import HeavyQueueGuard
import SynCheck.Model
open Aeneas Aeneas.Std Result

/-! The translated engine computes `Model`, for every rule. Each loop is translated to a recursive
function (`-loops-to-rec`); its spec is proved by recursion on what is left of the loop. -/

namespace syn_check_judge.model
open syn_check_judge replaced_drop

/-- `Vec.deref` keeps the elements. Aeneas has no lemma for it, so this is the one place that
unfolds the definition. -/
@[simp]
theorem deref_val {T : Type} (v : alloc.vec.Vec T) : (alloc.vec.Vec.deref v).val = v.val := by
  simp [alloc.vec.Vec.deref]

@[step]
theorem same_kind_spec (a b : BindingKind) : replaced_drop.same_kind a b ⦃ r => r = sameKind a b ⦄ := by
  cases a <;> cases b <;> simp [replaced_drop.same_kind, sameKind]

theorem find_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).find? f = if f xs[i] then some xs[i] else (xs.drop (i + 1)).find? f := by
  rw [List.drop_eq_getElem_cons h, List.find?_cons]; split <;> simp [*]

theorem findSome_drop_step {α β} (xs : List α) (f : α → Option β) (i : Nat) (h : i < xs.length) :
    (xs.drop i).findSome? f = match f xs[i] with
      | some b => some b
      | none => (xs.drop (i + 1)).findSome? f := by
  rw [List.drop_eq_getElem_cons h]; rfl

theorem all_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).all f = (f xs[i] && (xs.drop (i + 1)).all f) := by
  rw [List.drop_eq_getElem_cons h, List.all_cons]

@[step]
theorem same_trait_spec (a b : Trait) : replaced_drop.same_trait a b ⦃ r => r = sameTrait a b ⦄ := by
  cases a <;> cases b <;> simp [replaced_drop.same_trait, sameTrait]

theorem any_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).any f = (f xs[i] || (xs.drop (i + 1)).any f) := by
  rw [List.drop_eq_getElem_cons h, List.any_cons]

/- Proof sketch: at `i < 3` the loop looks at element `i` and either returns `true` or goes on
from `i + 1`; `any` over `drop i` splits the same way. At `i = 3` nothing is left. -/
theorem is_closure_trait_loop_spec (rule : Rule) (t : Trait) (i : Usize) :
    replaced_drop.is_closure_trait_loop rule t i
      ⦃ r => r = (rule.closure_traits.val.drop i.val).any (sameTrait · t) ⦄ := by
  unfold replaced_drop.is_closure_trait_loop
  split
  · have hql : i.val < rule.closure_traits.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : rule.closure_traits.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by 3 - i.val
decreasing_by scalar_decr_tac


@[step]
theorem is_closure_trait_spec (rule : Rule) (t : Trait) :
    replaced_drop.is_closure_trait rule t ⦃ r => r = closure rule t ⦄ := by
  have := is_closure_trait_loop_spec rule t 0#usize
  simpa [closure] using this

/- Same shape as `is_closure_trait_loop_spec`, over the rule's guard kinds. -/
theorem is_guard_kind_loop_spec (rule : Rule) (k : BindingKind) (i : Usize) :
    replaced_drop.is_guard_kind_loop rule k i
      ⦃ r => r = (rule.guard_kinds.val.drop i.val).any (sameKind · k) ⦄ := by
  unfold replaced_drop.is_guard_kind_loop
  split
  · have hql : i.val < rule.guard_kinds.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : rule.guard_kinds.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by 3 - i.val
decreasing_by scalar_decr_tac

@[step]
theorem is_guard_kind_spec (rule : Rule) (k : BindingKind) :
    replaced_drop.is_guard_kind rule k ⦃ r => r = guardKind rule k ⦄ := by
  have := is_guard_kind_loop_spec rule k 0#usize
  simpa [guardKind] using this

/- The slice loops below have the same shape as `is_closure_trait_loop_spec`: element `i`
decides, or the loop goes on from `i + 1`; past the end nothing is left. -/
theorem bounds_have_closure_loop_spec (rule : Rule) (bs : Slice Trait) (i : Usize) :
    replaced_drop.bounds_have_closure_loop rule bs i
      ⦃ r => r = (bs.val.drop i.val).any (closure rule) ⦄ := by
  unfold replaced_drop.bounds_have_closure_loop
  dsimp only
  split
  · have hql : i.val < bs.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : bs.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by bs.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem bounds_have_closure_spec (rule : Rule) (bs : Slice Trait) :
    replaced_drop.bounds_have_closure rule bs ⦃ r => r = boundsHaveClosure rule bs.val ⦄ := by
  have := bounds_have_closure_loop_spec rule bs 0#usize
  simpa [boundsHaveClosure] using this

@[step]
theorem generic_matches_spec (rule : Rule) (g : Generic) (n : U32) :
    replaced_drop.generic_matches rule g n ⦃ r => r = genericMatches rule n g ⦄ := by
  unfold replaced_drop.generic_matches genericMatches
  split
  · step*
    simp [*]
  · simp [*]

theorem generic_is_closure_loop_spec (rule : Rule) (gs : Slice Generic) (n : U32) (i : Usize) :
    replaced_drop.generic_is_closure_loop rule gs n i
      ⦃ r => r = (gs.val.drop i.val).any (genericMatches rule n) ⦄ := by
  unfold replaced_drop.generic_is_closure_loop
  dsimp only
  split
  · have hql : i.val < gs.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : gs.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by gs.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem generic_is_closure_spec (rule : Rule) (gs : Slice Generic) (n : U32) :
    replaced_drop.generic_is_closure rule gs n ⦃ r => r = genericIsClosure rule gs.val n ⦄ := by
  have := generic_is_closure_loop_spec rule gs n 0#usize
  simpa [genericIsClosure] using this

@[step]
theorem node_is_foreign_spec (rule : Rule) (cx : Context) (own : Slice Generic) (node : TyNode) :
    replaced_drop.node_is_foreign rule cx own node ⦃ r => r = nodeIsForeign rule cx own.val node ⦄ := by
  unfold replaced_drop.node_is_foreign
  cases node <;> simp only [nodeIsForeign] <;> step*
  all_goals (subst_vars; simp only [deref_val] at *; simp [*])

theorem ty_holds_foreign_loop_spec (rule : Rule) (cx : Context) (own : Slice Generic) (ty : Slice TyNode)
    (i : Usize) :
    replaced_drop.ty_holds_foreign_loop rule cx own ty i
      ⦃ r => r = (ty.val.drop i.val).any (nodeIsForeign rule cx own.val) ⦄ := by
  unfold replaced_drop.ty_holds_foreign_loop
  dsimp only
  split
  · have hql : i.val < ty.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : ty.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by ty.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem ty_holds_foreign_spec (rule : Rule) (cx : Context) (own : Slice Generic) (ty : Slice TyNode) :
    replaced_drop.ty_holds_foreign rule cx own ty ⦃ r => r = tyHoldsForeign rule cx own.val ty.val ⦄ := by
  have := ty_holds_foreign_loop_spec rule cx own ty 0#usize
  simpa [tyHoldsForeign] using this

@[step]
theorem owner_matches_spec (rule : Rule) (o : Option U32) (d : U32) :
    replaced_drop.owner_matches rule o d ⦃ r => r = ownerMatches rule o d ⦄ := by
  unfold replaced_drop.owner_matches ownerMatches
  cases o with
  | none => simp
  | some o => by_cases h : rule.match_owner <;> simp [h]

@[step]
theorem decl_matches_spec (rule : Rule) (cx : Context) (f : FieldRef) (d : FieldDecl) :
    replaced_drop.decl_matches rule cx f d ⦃ r => r = declMatches rule cx f d ⦄ := by
  unfold replaced_drop.decl_matches declMatches
  split
  · step*
    subst_vars
    simp only [deref_val] at *
    simp [*]
  · simp [*]

theorem field_holds_foreign_loop_spec (rule : Rule) (cx : Context) (f : FieldRef) (i : Usize) :
    replaced_drop.field_holds_foreign_loop rule cx f i
      ⦃ r => r = (cx.fields.val.drop i.val).any (declMatches rule cx f) ⦄ := by
  unfold replaced_drop.field_holds_foreign_loop
  dsimp only
  split
  · have hql : i.val < cx.fields.val.length := by scalar_tac
    rw [any_drop_step _ _ _ hql]
    step*
  · have : cx.fields.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by cx.fields.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem field_holds_foreign_spec (rule : Rule) (cx : Context) (f : FieldRef) :
    replaced_drop.field_holds_foreign rule cx f ⦃ r => r = fieldHoldsForeign rule cx f ⦄ := by
  have := field_holds_foreign_loop_spec rule cx f 0#usize
  simpa [fieldHoldsForeign] using this

theorem first_foreign_loop_spec (rule : Rule) (cx : Context) (fs : Slice FieldRef) (i : Usize) :
    replaced_drop.first_foreign_loop rule cx fs i
      ⦃ r => r = ((fs.val.drop i.val).find? (fieldHoldsForeign rule cx)).map (·.«name») ⦄ := by
  unfold replaced_drop.first_foreign_loop
  dsimp only
  split
  · have hql : i.val < fs.val.length := by scalar_tac
    rw [find_drop_step _ _ _ hql]
    step*
    subst_vars; simp [*]
  · have : fs.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by fs.length - i.val
decreasing_by scalar_decr_tac

@[step]
theorem first_foreign_spec (rule : Rule) (cx : Context) (fs : Slice FieldRef) :
    replaced_drop.first_foreign rule cx fs ⦃ r => r = firstForeign rule cx fs.val ⦄ := by
  have := first_foreign_loop_spec rule cx fs 0#usize
  simpa [firstForeign] using this

/- The step at `i` is read once; `foreignStep` of it decides, as the `match` in the loop does. -/
theorem foreign_on_the_way_loop_spec (rule : Rule) (cx : Context) (p : Place) (i : Usize) :
    replaced_drop.foreign_on_the_way_loop rule cx p i
      ⦃ r => r = (p.steps.val.drop i.val).findSome? (foreignStep rule cx) ⦄ := by
  unfold replaced_drop.foreign_on_the_way_loop
  dsimp only
  split
  · have hql : i.val < p.steps.val.length := by scalar_tac
    rw [findSome_drop_step _ _ _ hql]
    step*
    all_goals (subst_vars; simp [*, foreignStep])
  · have : p.steps.val.drop i.val = [] := by simp; scalar_tac
    simp [this]
termination_by p.steps.length - i.val
decreasing_by all_goals scalar_decr_tac


/- `is_bare_path` reads the steps while they are parentheses or groups, then the root: the same
as `all parenOrGroup` over the rest and `rootNotOther`. -/
theorem is_bare_path_loop_spec (p : Place) (i : Usize) :
    replaced_drop.is_bare_path_loop p i
      ⦃ r => r = ((p.steps.val.drop i.val).all parenOrGroup && rootNotOther p.root) ⦄ := by
  unfold replaced_drop.is_bare_path_loop
  dsimp only
  split
  · have hql : i.val < p.steps.val.length := by scalar_tac
    rw [all_drop_step _ _ _ hql]
    step*
    all_goals (subst_vars; simp [*, parenOrGroup])
  · have : p.steps.val.drop i.val = [] := by simp; scalar_tac
    rw [this]
    cases p.root <;> simp [rootNotOther]
termination_by p.steps.length - i.val
decreasing_by all_goals scalar_decr_tac

@[step]
theorem is_bare_path_spec (p : Place) : replaced_drop.is_bare_path p ⦃ r => r = bare p ⦄ := by
  have := is_bare_path_loop_spec p 0#usize
  simpa [bare] using this

theorem innermost_lt (bs : List Binding) (n : U32) :
    ∀ k j, innermost bs n k = some j → j < k := by
  intro k; induction k with
  | zero => simp [innermost]
  | succ k ih =>
    intro j h; simp only [innermost] at h; split at h
    · simp at h; scalar_tac
    · have := ih j h; scalar_tac

/- Going down from `i`, the loop stops at the first binding named `n`, which is what
`innermost` computes by recursion on `i`. -/
theorem innermost_loop_spec (bs : alloc.vec.Vec Binding) (n : U32) (i : Usize)
    (hi : i.val ≤ bs.length) :
    replaced_drop.innermost_loop bs n i ⦃ r => r.map (·.val) = innermost bs.val n i.val ⦄ := by
  unfold replaced_drop.innermost_loop
  split
  · obtain ⟨k, hk⟩ : ∃ k, i.val = k + 1 := ⟨i.val - 1, by scalar_tac⟩
    have hkl : k < bs.val.length := by scalar_tac
    rw [hk, innermost, getElem!_pos bs.val k hkl]
    step*
    all_goals (have hi1 : i1.val = k := by scalar_tac)
    all_goals simp only [hi1] at b_post
    all_goals (try simp only [hi1] at r_post)
    all_goals (subst b_post; simp [*])
  · have : i.val = 0 := by scalar_tac
    simp [this, innermost]
termination_by i.val
decreasing_by all_goals scalar_decr_tac


@[step]
theorem innermost_spec (cx : Context) (n : U32) :
    replaced_drop.innermost cx n
      ⦃ r => r.map (·.val) = innermost cx.bindings.val n cx.bindings.length ⦄ := by
  unfold replaced_drop.innermost
  have := innermost_loop_spec cx.bindings n cx.bindings.len (by simp)
  simpa using this

theorem rootBinding_lt (rule : Rule) (cx : Context) (r : Root) (b : Nat)
    (h : rootBinding rule cx r = some b) : b < cx.bindings.length := by
  unfold rootBinding at h
  split at h
  · split at h
    · rename_i j hj
      split at h
      · have := innermost_lt _ _ _ _ hj
        simp at h; scalar_tac
      · simp at h
    · simp at h
  · simp at h

/- The loop checks that every step keeps the place in the root's value, then looks the root up
as `rootBinding` does. -/
theorem written_binding_loop_spec (rule : Rule) (cx : Context) (p : Place) (i : Usize) :
    replaced_drop.written_binding_loop rule cx p i
      ⦃ r => r.map (·.val) =
        if (p.steps.val.drop i.val).all placeStep then rootBinding rule cx p.root else none ⦄ := by
  unfold replaced_drop.written_binding_loop
  dsimp only
  split
  · have hql : i.val < p.steps.val.length := by scalar_tac
    rw [all_drop_step _ _ _ hql]
    step*
    all_goals (subst_vars; simp [*, placeStep])
  · have : p.steps.val.drop i.val = [] := by simp; scalar_tac
    simp only [this, List.all_nil, ite_true]
    cases hr : p.root with
    | Ident n =>
      simp only [rootBinding]
      step with innermost_spec as ⟨o, ho⟩
      cases o with
      | none =>
        have ho' : innermost cx.bindings.val n cx.bindings.val.length = none := by
          simpa using ho.symm
        simp [ho']
      | some b =>
        simp only [Option.map_some] at ho
        have hb : b.val < cx.bindings.val.length := by
          have := innermost_lt _ _ _ _ ho.symm
          scalar_tac
        have ho' : innermost cx.bindings.val n cx.bindings.val.length = some b.val := by
          simpa using ho.symm
        rw [ho']
        clear ho ho'
        simp only [getElem!_pos cx.bindings.val b.val hb]
        step*
        all_goals (subst_vars; simp [*])
    | Path => simp [rootBinding]
    | Other => simp [rootBinding]
termination_by p.steps.length - i.val
decreasing_by all_goals scalar_decr_tac


theorem writtenBinding_lt (rule : Rule) (cx : Context) (p : Place) (b : Nat)
    (h : writtenBinding rule cx p = some b) : b < cx.bindings.length := by
  unfold writtenBinding at h
  split at h
  · simp at h
  · split at h
    · exact rootBinding_lt rule cx p.root b h
    · simp at h

@[step]
theorem written_binding_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.written_binding rule cx p
      ⦃ r => r.map (·.val) = writtenBinding rule cx p ⦄ := by
  unfold replaced_drop.written_binding writtenBinding
  step*
  · subst_vars
    simp [*]
  · rename_i hnb
    have hb : bare p = false := by subst_vars; simpa using hnb
    have := written_binding_loop_spec rule cx p 0#usize
    simp only [hb, Bool.false_eq_true, ite_false]
    simpa using this

/- The guard binding, when there is one, is a valid index; its fields go to `first_foreign`. -/
@[step]
theorem foreign_through_guard_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.foreign_through_guard rule cx p ⦃ r => r = foreignThroughGuard rule cx p ⦄ := by
  unfold replaced_drop.foreign_through_guard foreignThroughGuard
  step with written_binding_spec as ⟨o, ho⟩
  cases o with
  | none =>
    have ho' : writtenBinding rule cx p = none := by simpa using ho.symm
    simp [ho']
  | some b =>
    have ho' : writtenBinding rule cx p = some b.val := by simpa using ho.symm
    have hb : b.val < cx.bindings.val.length := by
      have := writtenBinding_lt rule cx p _ ho'
      scalar_tac
    rw [ho']
    clear ho ho'
    simp only [getElem!_pos cx.bindings.val b.val hb]
    step*
    simp [*]

@[step]
theorem foreign_on_the_way_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.foreign_on_the_way rule cx p ⦃ r => r = foreignOnTheWay rule cx p.steps.val ⦄ := by
  have := foreign_on_the_way_loop_spec rule cx p 0#usize
  simpa [foreignOnTheWay] using this

/-- The engine computes `model.judge`, for every rule. -/
theorem judge_spec (rule : Rule) (cx : Context) (a : Assign) :
    replaced_drop.judge rule cx a ⦃ r => r = judge rule cx a ⦄ := by
  unfold replaced_drop.judge judge
  step*

end syn_check_judge.model
