/- The results of the operations that every loop of `fraktor-cluster-sharding-kernel-domain` uses. -/
import ClusterShardingDomain.Funs
import ClusterShardingDomain.Spec

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result

/-- `PartialEq` of a type agrees with equality. -/
structure LawfulEq {T : Type} [DecidableEq T] (inst : core.cmp.PartialEq T T) : Prop where
  eq : ∀ a b, inst.eq a b = ok (decide (a = b))
  ne : ∀ a b, inst.ne a b = ok (decide (a ≠ b))

theorem of_spec {α : Type} {m : Result α} {p : α → Prop} (h : WP.spec m p) : ∃ y, m = ok y ∧ p y := by
  cases m with
  | ret r => exact ⟨r, rfl, (WP.spec_ok r).mp h⟩
  | vis i k => exact absurd h (by simp)
  | div => exact absurd h (by simp)

theorem index_at {α : Type} (s : Slice α) (i : Usize) (h : i.val < s.val.length) :
    Slice.index_usize s i = ok (s.val[i.val]) := by
  obtain ⟨y, hy, he⟩ := of_spec (Slice.index_usize_spec s i h)
  rw [hy, he]

theorem index_some {α : Type} (s : Slice α) (i : Usize) (a : α) (h : s.val[i.val]? = some a) :
    Slice.index_usize s i = ok a := by
  obtain ⟨hi, he⟩ := List.getElem?_eq_some_iff.mp h
  rw [index_at s i hi, he]

theorem vec_index_some {α : Type} (v : alloc.vec.Vec α) (i : Usize) (a : α) (h : v.val[i.val]? = some a) :
    alloc.vec.Vec.index_usize v i = ok a := by
  obtain ⟨hi, he⟩ := List.getElem?_eq_some_iff.mp h
  obtain ⟨y, hy, hv⟩ := of_spec (alloc.vec.Vec.index_usize_spec v i hi)
  rw [hy, hv, he]

theorem push_ok {α : Type} (v : alloc.vec.Vec α) (x : α) (h : v.val.length < Usize.max) :
    ∃ w, alloc.vec.Vec.push v x = ok w ∧ w.val = v.val ++ [x] :=
  of_spec (alloc.vec.Vec.push_spec v x h)

theorem add_one {i : Usize} (h : i.val < Usize.max) : ∃ j : Usize, i + 1#usize = ok j ∧ j.val = i.val + 1 := by
  obtain ⟨j, hj, he⟩ := of_spec (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
  exact ⟨j, hj, by simpa using he⟩

theorem sub_one {i : Usize} (h : 0 < i.val) : ∃ j : Usize, i - 1#usize = ok j ∧ j.val + 1 = i.val := by
  obtain ⟨j, hj, he, _⟩ := of_spec (Usize.sub_spec (x := i) (y := 1#usize) (by scalar_tac))
  exact ⟨j, hj, by scalar_tac⟩

theorem deref_val {α : Type} (v : alloc.vec.Vec α) : (alloc.vec.Vec.deref v).val = v.val := by
  simp [alloc.vec.Vec.deref]

theorem saturating_sub_val (x y : Usize) : (core.num.Usize.saturating_sub x y).val = x.val - y.val := by
  have hx := x.hBounds
  simp only [core.num.Usize.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  rw [Nat.mod_eq_of_lt]
  · simp
  · have := y.bv.toNat
    exact Nat.lt_of_le_of_lt (by simp) x.bv.isLt

theorem saturating_add_val (x y : Usize) : (core.num.Usize.saturating_add x y).val = min (x.val + y.val) Usize.max := by
  simp only [core.num.Usize.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [Nat.mod_eq_of_lt]
  · rw [Nat.min_comm]
    simp [UScalar.max, Usize.max, Usize.numBits]
  · exact Nat.lt_of_le_of_lt (Nat.min_le_left _ _) (by simp [UScalar.max])

theorem contains_eq {T : Type} [DecidableEq T] {inst : core.cmp.PartialEq T T} (h : LawfulEq inst)
    (s : Slice T) (x : T) : core.slice.Slice.contains inst s x = ok (decide (x ∈ s.val)) := by
  unfold core.slice.Slice.contains
  induction s.val with
  | nil => simp [List.anyM]; rfl
  | cons a l ih =>
    rw [List.anyM, h.eq]
    by_cases ha : x = a
    · simp [ha]; rfl
    · simp [ha, ih]

/-- The elements that an iterator has not returned yet. -/
def rest {T : Type} (it : alloc.vec.into_iter.IntoIter T) : List T := alloc.vec.Vec.val it

theorem into_iter_ok {T : Type} (v : alloc.vec.Vec T) :
    ∃ it, alloc.vec.IntoIteratorVec.into_iter v = ok it ∧ rest it = v.val :=
  ⟨v, rfl, rfl⟩

theorem next_nil {T : Type} (it : alloc.vec.into_iter.IntoIter T) (h : rest it = []) :
    alloc.vec.into_iter.IteratorIntoIter.next it = ok (none, it) := by
  unfold rest at h
  unfold alloc.vec.into_iter.IteratorIntoIter.next
  split
  · rfl
  · simp_all

theorem next_cons {T : Type} (it : alloc.vec.into_iter.IntoIter T) (a : T) (l : List T) (h : rest it = a :: l) :
    ∃ it', alloc.vec.into_iter.IteratorIntoIter.next it = ok (some a, it') ∧ rest it' = l := by
  unfold rest at h
  unfold alloc.vec.into_iter.IteratorIntoIter.next
  split
  · simp_all
  · rename_i b m hm
    rw [h] at hm
    obtain ⟨rfl, rfl⟩ := List.cons.inj hm
    exact ⟨_, rfl, by simp [rest]⟩

theorem drop_cons {α : Type} (l : List α) (i : Nat) (h : i < l.length) : l.drop i = l[i] :: l.drop (i + 1) :=
  List.drop_eq_getElem_cons h

theorem take_snoc {α : Type} (l : List α) (i : Nat) (h : i < l.length) : l.take i ++ [l[i]] = l.take (i + 1) := by
  simp

end ClusterShardingDomain.Proofs
