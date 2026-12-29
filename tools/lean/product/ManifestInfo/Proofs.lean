import RestartHistory.Funs
import ManifestInfo.Spec

/-!
Refinement of `related`, `answerOf`, `check` and `invariant` in
`crates/actor/domain/specs/interface/manifest_info_contract.qnt`.
Each scan maintains the result for the prefix already read. A filtered
prefix fits in the input slice, so even the largest slice needs no spare
capacity assumption. A maximum is a member and an upper bound. This makes
inequality with the maximum equivalent to being strictly older.
-/
namespace ManifestInfo.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain
open version.manifest_mismatch.ManifestMismatch ManifestInfo.Spec

variable {K V : Type}
variable (ck : core.marker.Copy K) (eqK : core.cmp.PartialEq K K)
variable (cv : core.marker.Copy V) (ord : core.cmp.Ord V)

/-- The comparison contracts of artifact keys and parsed versions. -/
def KeyEquality [DecidableEq K] : Prop :=
  ∀ x y, eqK.eq x y = ok (decide (x = y))

def VersionOrder [LinearOrder V] : Prop :=
  (∀ x y, ord.partialOrdInst.gt x y = ok (decide (x > y))) ∧
  (∀ x y, ord.eqInst.partialEqInst.ne x y = ok (decide (x ≠ y)))

section Selection
variable [DecidableEq K]

theorem listed_iff_member (exactKey : KeyEquality eqK) (deps : Slice K) (key : K) :
    listed ck eqK cv ord deps key ⦃ b => b = decide (key ∈ deps.val) ⦄ := by
  unfold listed listed_loop
  refine loop.spec_decr_nat (fun i : Usize => deps.length - i.val)
    (fun i => key ∉ deps.val.take i.val) _ _ _ ?_ (by simp)
  intro i unseen
  unfold listed_loop.body
  by_cases h : i.val < deps.val.length
  · have lt : i < Slice.len deps := by scalar_tac
    simp only [lt, ite_true]
    apply WP.spec_bind (Slice.index_usize_spec deps i h)
    intro x hx
    simp only [exactKey x key, bind_ok, decide_eq_true_eq]
    by_cases same : x = key
    · have mem : key ∈ deps.val := by rw [← same, hx]; exact List.getElem_mem h
      simp [same, mem]
    · simp only [same, ite_false]
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [hn, List.take_succ_eq_append_getElem h, ← hx]
      simp [unseen, Ne.symm same]
  · have ge : ¬ i < Slice.len deps := by scalar_tac
    rw [List.take_of_length_le (Nat.le_of_not_lt h)] at unseen
    simp [ge, unseen]

theorem related_in_manifest_order (exactKey : KeyEquality eqK) (deps : Slice K) (xs : Slice (K × V)) :
    related_entries ck eqK cv ord deps xs ⦃ found => found.val = Related deps.val xs.val ⦄ := by
  unfold related_entries related_entries_loop
  refine loop.spec_decr_nat (fun s : alloc.vec.Vec (K × V) × Usize => xs.length - s.2.val)
    (fun s => s.1.val = Related deps.val (xs.val.take s.2.val)) _ _ _ ?_ (by simp [Related])
  rintro ⟨found, i⟩ ih
  change found.val = Related deps.val (xs.val.take i.val) at ih
  unfold related_entries_loop.body
  by_cases h : i.val < xs.val.length
  · have lt : i < Slice.len xs := by scalar_tac
    have room : found.val.length < Usize.max := by
      rw [ih, Related]
      apply lt_of_le_of_lt (List.length_filter_le _ _)
      simp only [List.length_take]
      scalar_tac
    simp only [lt, ite_true]
    apply WP.spec_bind (Slice.index_usize_spec xs i h)
    rintro ⟨key, v⟩ he
    apply WP.spec_bind (listed_iff_member ck eqK cv ord exactKey deps key)
    intro keep hk
    simp only [hk, decide_eq_true_eq]
    by_cases mem : key ∈ deps.val
    · simp only [mem, ite_true]
      apply WP.spec_bind (alloc.vec.Vec.push_spec found (key, v) room)
      intro out ho
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [ho, hn, List.take_succ_eq_append_getElem h, ← he, ih]
      simp [Related, mem]
    · simp only [mem, ite_false, bind_ok]
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [hn, List.take_succ_eq_append_getElem h, ← he, ih]
      simp [Related, mem]
  · have ge : ¬ i < Slice.len xs := by scalar_tac
    rw [List.take_of_length_le (Nat.le_of_not_lt h)] at ih
    simpa [ge] using ih

end Selection

variable [LinearOrder V]

private theorem extend_maximum {xs : List (K × V)} {top : V} (best : Highest xs top) (e : K × V) :
    Highest (xs ++ [e]) (if e.2 > top then e.2 else top) := by
  obtain ⟨⟨w, hw, eq⟩, upper⟩ := best
  split
  · rename_i greater
    refine ⟨⟨e, by simp, rfl⟩, ?_⟩
    intro a ha
    rcases List.mem_append.mp ha with old | last
    · exact le_trans (upper a old) (le_of_lt greater)
    · rw [List.mem_singleton.mp last]
  · rename_i smaller
    refine ⟨⟨w, List.mem_append_left _ hw, eq⟩, ?_⟩
    intro a ha
    rcases List.mem_append.mp ha with old | last
    · exact upper a old
    · rw [List.mem_singleton.mp last]
      exact le_of_not_gt smaller

private theorem newest_is_maximum (order : VersionOrder ord) (xs : Slice (K × V))
    (nonempty : 0 < xs.val.length) :
    newest ck eqK cv ord xs ⦃ top => Highest xs.val top ⦄ := by
  unfold newest
  apply WP.spec_bind (Slice.index_usize_spec xs 0#usize (by simpa using nonempty))
  rintro ⟨key, first⟩ he
  unfold newest_loop
  refine loop.spec_decr_nat (fun s : V × Usize => xs.length - s.2.val)
    (fun s => Highest (xs.val.take s.2.val) s.1) _ _ _ ?_ ?_
  · rintro ⟨top, i⟩ best
    change Highest (xs.val.take i.val) top at best
    unfold newest_loop.body
    by_cases h : i.val < xs.val.length
    · have lt : i < Slice.len xs := by scalar_tac
      simp only [lt, ite_true]
      apply WP.spec_bind (Slice.index_usize_spec xs i h)
      rintro ⟨k, v⟩ current
      have extended := extend_maximum best (k, v)
      by_cases higher : v > top
      · have cmp : ord.partialOrdInst.gt v top ⦃ b => b = true ⦄ := by rw [order.1]; simp [higher]
        simp only [higher, ite_true] at extended
        apply WP.spec_bind cmp
        rintro b rfl
        simp only [ite_true, bind_ok]
        step as ⟨next, hn⟩
        refine ⟨?_, by scalar_tac⟩
        rw [hn, List.take_succ_eq_append_getElem h, ← current]
        exact extended
      · have cmp : ord.partialOrdInst.gt v top ⦃ b => b = false ⦄ := by rw [order.1]; simp [higher]
        simp only [higher, ite_false] at extended
        apply WP.spec_bind cmp
        rintro b rfl
        simp only [Bool.false_eq_true, ite_false, bind_ok]
        step as ⟨next, hn⟩
        refine ⟨?_, by scalar_tac⟩
        rw [hn, List.take_succ_eq_append_getElem h, ← current]
        exact extended
    · have ge : ¬ i < Slice.len xs := by scalar_tac
      rw [List.take_of_length_le (Nat.le_of_not_lt h)] at best
      simpa [ge] using best
  · have one : xs.val.take 1 = [(key, first)] := by
      rw [List.take_succ_eq_append_getElem nonempty]
      simp only [List.take_zero, List.nil_append]
      exact congrArg (fun pair => [pair]) he.symm
    simp [one, Highest]

private theorem older_in_manifest_order (order : VersionOrder ord) (xs : Slice (K × V))
    (top : V) (best : Highest xs.val top) :
    older_artifacts ck eqK cv ord xs top ⦃ updates => updates.val = Updates xs.val top ⦄ := by
  unfold older_artifacts older_artifacts_loop
  refine loop.spec_decr_nat (fun s : alloc.vec.Vec K × Usize => xs.length - s.2.val)
    (fun s => s.1.val = Updates (xs.val.take s.2.val) top) _ _ _ ?_ (by simp [Updates])
  rintro ⟨out, i⟩ ih
  change out.val = Updates (xs.val.take i.val) top at ih
  unfold older_artifacts_loop.body
  by_cases h : i.val < xs.val.length
  · have lt : i < Slice.len xs := by scalar_tac
    have room : out.val.length < Usize.max := by
      rw [ih, Updates, List.length_map]
      apply lt_of_le_of_lt (List.length_filter_le _ _)
      simp only [List.length_take]
      scalar_tac
    simp only [lt, ite_true]
    apply WP.spec_bind (Slice.index_usize_spec xs i h)
    rintro ⟨key, v⟩ he
    have le : v ≤ top := best.2 (key, v) (by rw [he]; exact List.getElem_mem h)
    by_cases ne : v ≠ top
    · have cmp : ord.eqInst.partialEqInst.ne v top ⦃ b => b = true ⦄ := by rw [order.2]; simp [ne]
      apply WP.spec_bind cmp
      rintro b rfl
      simp only [ite_true]
      apply WP.spec_bind (alloc.vec.Vec.push_spec out key room)
      intro pushed hp
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [hp, hn, List.take_succ_eq_append_getElem h, ← he, ih]
      simp [Updates, lt_of_le_of_ne le ne]
    · have cmp : ord.eqInst.partialEqInst.ne v top ⦃ b => b = false ⦄ := by rw [order.2]; simp [ne]
      apply WP.spec_bind cmp
      rintro b rfl
      simp only [Bool.false_eq_true, ite_false, bind_ok]
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [hn, List.take_succ_eq_append_getElem h, ← he, ih]
      simp [Updates, not_ne_iff.mp ne]
  · have ge : ¬ i < Slice.len xs := by scalar_tac
    rw [List.take_of_length_le (Nat.le_of_not_lt h)] at ih
    simpa [ge] using ih

theorem empty_updates_iff_uniform {entries : List (K × V)} {top : V} (best : Highest entries top) :
    Updates entries top = [] ↔ Uniform entries := by
  simp only [Updates, List.map_eq_nil_iff, List.filter_eq_nil_iff, decide_eq_true_eq]
  constructor
  · intro none x hx y hy
    have eq : ∀ e ∈ entries, e.2 = top := fun e he =>
      le_antisymm (best.2 e he) (le_of_not_gt (none e he))
    exact (eq x hx).trans (eq y hy).symm
  · intro same x hx
    obtain ⟨y, hy, eq⟩ := best.1
    rw [same x hx y hy, eq]
    exact lt_irrefl _

/-- The actual Rust entry point either finds all related versions equal or
returns their maximum, the entire related subsequence and precisely the older
keys in manifest order. No precondition on input values, lengths or ties. -/
theorem check_refines [DecidableEq K] (exactKey : KeyEquality eqK) (order : VersionOrder ord)
    (deps : Slice K) (xs : Slice (K × V)) :
    check ck eqK cv ord deps xs ⦃ result =>
      let entries := Related deps.val xs.val
      match result with
      | none => Uniform entries
      | some m => ¬ Uniform entries ∧ m.related.val = entries ∧
          Highest entries m.highest ∧ m.updates.val = Updates entries m.highest ⦄ := by
  unfold check
  apply WP.spec_bind (related_in_manifest_order ck eqK cv ord exactKey deps xs)
  intro found hf
  apply WP.spec_bind (alloc.vec.Vec.is_empty.spec found)
  intro empty hempty
  simp only [hempty]
  by_cases h : found.length = 0
  · have noEntries : Related deps.val xs.val = [] := by
      rw [← hf]
      exact List.length_eq_zero_iff.mp h
    simp [h, noEntries, Uniform]
  · simp only [h, ite_false]
    have contents : (alloc.vec.Vec.deref found).val = found.val := by simp [alloc.vec.Vec.deref]
    have positive : 0 < (alloc.vec.Vec.deref found).val.length := by
      rw [contents]
      exact Nat.pos_of_ne_zero h
    apply WP.spec_bind (newest_is_maximum ck eqK cv ord order _ positive)
    intro top best
    apply WP.spec_bind (older_in_manifest_order ck eqK cv ord order _ top best)
    intro updates hu
    apply WP.spec_bind (alloc.vec.Vec.is_empty.spec updates)
    intro noUpdates hn
    rw [contents] at best hu
    have uniform : updates.length = 0 ↔ Uniform found.val := by
      change updates.val.length = 0 ↔ _
      rw [List.length_eq_zero_iff, hu, empty_updates_iff_uniform best]
    by_cases none : updates.length = 0
    · simp [hn, none, ← hf, uniform.mp none]
    · have mixed := mt uniform.mpr none
      simp only [hn, none, ite_false, ← hf, WP.spec_ok]
      exact ⟨mixed, True.intro, best, hu⟩

end ManifestInfo.Proofs
