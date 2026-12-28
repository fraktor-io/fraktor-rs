/- The laws of the equality and the order that the crate writes by hand (#884): `PartialEq` of `AppVersion`,
and `PartialEq`, `PartialOrd` and `Ord` of `Member`. -/
import ClusterDomain.Proofs

namespace ClusterDomain.TraitLaws

open Aeneas Aeneas.Std Result fraktor_cluster_kernel_domain ClusterDomain.Spec
open app_version app_version.version_parts member

/-! ### Versions -/

private theorem units_eq (l m : List U16) (h : l.length = m.length) :
    List.allM (fun (x, y) => core.cmp.PartialEqU16.eq x y) (List.zip l m) = ok (decide (l = m)) := by
  induction l generalizing m with
  | nil => cases m <;> simp_all [pure]
  | cons a l ih =>
    cases m with
    | nil => simp at h
    | cons b m =>
      have rest := ih m (by simpa using h)
      simp only at rest
      by_cases e : a = b <;> simp [e, rest, pure]

private theorem rest_eq (a b : alloc.vec.Vec U16) :
    alloc.vec.partial_eq.PartialEqVec.eq core.cmp.PartialEqU16 a b = ok (decide (a.val = b.val)) := by
  unfold alloc.vec.partial_eq.PartialEqVec.eq
  by_cases h : a.val.length = b.val.length
  · simp only [alloc.vec.Vec.length, h, ite_true]
    exact units_eq a.val b.val h
  · have : a.val ≠ b.val := fun e => h (congrArg List.length e)
    simp [alloc.vec.Vec.length, h, this]

/-- Two versions are equal when their four numbers and what follows them are (`Version.scala:156-188`). -/
theorem version_eq_refines (a b : AppVersion) :
    ∃ answer, AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a b = ok answer ∧
      (answer = true ↔ meaning (Parsed.parts a) = meaning (Parsed.parts b)) := by
  obtain ⟨_, ⟨a1, a2, a3, a4, ar⟩⟩ := a
  obtain ⟨_, ⟨b1, b2, b3, b4, br⟩⟩ := b
  simp only [AppVersion.Insts.CoreCmpPartialEqAppVersion.eq,
    alloc.rcs.arc.Arc.Insts.CoreOpsDerefDeref.deref, bind_ok,
    VersionParts.Insts.CoreCmpPartialEqVersionParts.eq, rest_eq, meaning, Meaning.mk.injEq]
  have val : ∀ x y : I32, x = y ↔ x.val = y.val :=
    fun x y => ⟨congrArg IScalar.val, IScalar.eq_of_val_eq⟩
  split_ifs with h1 h2 h3 h4 <;> simp_all

theorem version_eq_refl (a : AppVersion) :
    AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a a = ok true := by
  obtain ⟨answer, h, rule⟩ := version_eq_refines a a
  rw [h, rule.mpr rfl]

theorem version_eq_symm (a b : AppVersion) :
    AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a b =
      AppVersion.Insts.CoreCmpPartialEqAppVersion.eq b a := by
  obtain ⟨x, hx, rx⟩ := version_eq_refines a b
  obtain ⟨y, hy, ry⟩ := version_eq_refines b a
  rw [hx, hy, ok.injEq, Bool.eq_iff_iff, rx, ry]
  exact eq_comm

theorem version_eq_trans (a b c : AppVersion)
    (hab : AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a b = ok true)
    (hbc : AppVersion.Insts.CoreCmpPartialEqAppVersion.eq b c = ok true) :
    AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a c = ok true := by
  obtain ⟨x, hx, rx⟩ := version_eq_refines a b
  obtain ⟨y, hy, ry⟩ := version_eq_refines b c
  obtain ⟨z, hz, rz⟩ := version_eq_refines a c
  rw [hx, ok.injEq] at hab
  rw [hy, ok.injEq] at hbc
  rw [hz, rz.mpr ((rx.mp hab).trans (ry.mp hbc))]

private theorem gap_eq_zero (a b : I32) : gap a b = 0 ↔ a.val = b.val := by
  constructor
  · intro h
    have divides : ((2 ^ 32 : Nat) : Int) ∣ a.val - b.val := Int.dvd_of_bmod_eq_zero h
    obtain ⟨k, hk⟩ := divides
    have : k = 0 := by
      push_cast at hk
      scalar_tac
    subst this
    simpa [sub_eq_zero] using hk
  · intro h
    simp [gap, h]

private theorem order_units_eq (l m : List U16) : orderUnits l m = .eq ↔ l = m := by
  induction l generalizing m with
  | nil => cases m <;> simp [orderUnits]
  | cons a l ih =>
    cases m with
    | nil => simp [orderUnits]
    | cons b m =>
      simp only [orderUnits, Ordering.then_eq_eq, ih, Nat.compare_eq_eq, List.cons.injEq]
      exact and_congr_left fun _ => ⟨UScalar.eq_of_val_eq, congrArg UScalar.val⟩

private theorem order_rest_eq (l m : List U16) : orderRest l m = .eq ↔ l = m := by
  cases l <;> cases m <;> simp [orderRest, order_units_eq]

/-- `equals` is `compareTo(v) == 0` (`Version.scala:185-188`), for every two versions, also where the
numbers wrap. -/
theorem version_eq_is_compare_zero (a b : AppVersion) :
    VersionParts.compare (Parsed.parts a) (Parsed.parts b) ⦃ r =>
      r = .eq ↔ AppVersion.Insts.CoreCmpPartialEqAppVersion.eq a b = ok true ⦄ := by
  obtain ⟨answer, h, rule⟩ := version_eq_refines a b
  refine WP.spec_mono (Proofs.version_compare_refines _ _) ?_
  rintro r rfl
  rw [h, ok.injEq, rule, Ordering.then_eq_eq, order_rest_eq]
  simp only [orderNumbers, List.foldr_cons, List.foldr_nil, Ordering.then_eq_eq, compare_eq_iff_eq,
    gap_eq_zero, meaning, Meaning.mk.injEq, and_true]
  tauto

/-! ### Members -/

/-- What `Ord` asks of a type: its three functions answer from one total preorder. -/
structure Lawful {N : Type} (inst : core.cmp.Ord N) (order : N → N → Ordering) : Prop where
  cmp : ∀ a b, inst.cmp a b = ok (order a b)
  partial_cmp : ∀ a b, inst.partialOrdInst.partial_cmp a b = ok (some (order a b))
  eq : ∀ a b, inst.eqInst.partialEqInst.eq a b = ok (order a b == .eq)
  swap : ∀ a b, order b a = (order a b).swap
  trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt

/-- Two members are equal when their nodes are, and nothing else counts (`Member.scala:51-54`). -/
theorem member_eq_refines {N : Type} (node : core.cmp.PartialEq N N) (a b : Member N) :
    (Member.Insts.CoreCmpPartialEqMember node).eq a b = node.eq a.node b.node := rfl

/-- Members compare as their nodes do (`Member.scala:171-172`). -/
theorem member_cmp_refines {N : Type} (node : core.cmp.Ord N) (a b : Member N) :
    (Member.Insts.CoreCmpOrd node).cmp a b = node.cmp a.node b.node := rfl

/-- With lawful nodes the members are lawful. -/
theorem member_is_lawful {N : Type} {node : core.cmp.Ord N} {order : N → N → Ordering}
    (nodes : Lawful node order) :
    Lawful (Member.Insts.CoreCmpOrd node) fun a b => order a.node b.node where
  cmp a b := nodes.cmp a.node b.node
  partial_cmp a b := nodes.partial_cmp a.node b.node
  eq a b := nodes.eq a.node b.node
  swap a b := nodes.swap a.node b.node
  trans a b c := nodes.trans a.node b.node c.node

section Laws

variable {T : Type} {inst : core.cmp.Ord T} {order : T → T → Ordering} (lawful : Lawful inst order)
include lawful

private theorem order_refl (a : T) : order a a = .eq := by
  have := lawful.swap a a
  cases h : order a a <;> simp_all

/-- `cmp`, `partial_cmp` and `eq` agree on a value and itself. -/
theorem lawful_refl (a : T) :
    inst.cmp a a = ok .eq ∧ inst.partialOrdInst.partial_cmp a a = ok (some .eq) ∧
      inst.eqInst.partialEqInst.eq a a = ok true := by
  simp [lawful.cmp, lawful.partial_cmp, lawful.eq, order_refl lawful a]

theorem lawful_eq_symm (a b : T) :
    inst.eqInst.partialEqInst.eq a b = inst.eqInst.partialEqInst.eq b a := by
  rw [lawful.eq, lawful.eq, lawful.swap a b]
  cases order a b <;> rfl

/-- The two sides of a comparison agree. -/
theorem lawful_cmp_swap (a b : T) (o : Ordering) (h : inst.cmp a b = ok o) :
    inst.cmp b a = ok o.swap := by
  rw [lawful.cmp, ok.injEq] at h
  rw [lawful.cmp, lawful.swap a b, h]

/-- Neither greater nor less means equal. -/
theorem lawful_cmp_antisymm (a b : T) (o₁ o₂ : Ordering) (h₁ : inst.cmp a b = ok o₁)
    (h₂ : inst.cmp b a = ok o₂) (le₁ : o₁ ≠ .gt) (le₂ : o₂ ≠ .gt) :
    inst.eqInst.partialEqInst.eq a b = ok true := by
  rw [lawful.cmp, ok.injEq] at h₁ h₂
  rw [lawful.swap a b] at h₂
  subst h₁ h₂
  rw [lawful.eq]
  cases h : order a b <;> simp_all

theorem lawful_cmp_le_trans (a b c : T) (o₁ o₂ : Ordering) (h₁ : inst.cmp a b = ok o₁)
    (h₂ : inst.cmp b c = ok o₂) (le₁ : o₁ ≠ .gt) (le₂ : o₂ ≠ .gt) :
    ∃ o₃, inst.cmp a c = ok o₃ ∧ o₃ ≠ .gt := by
  rw [lawful.cmp, ok.injEq] at h₁ h₂
  exact ⟨_, lawful.cmp a c, lawful.trans a b c (h₁ ▸ le₁) (h₂ ▸ le₂)⟩

private theorem order_lt_trans (a b c : T) (h₁ : order a b = .lt) (h₂ : order b c ≠ .gt) :
    order a c = .lt := by
  have ac := lawful.trans a b c (by simp [h₁]) h₂
  cases h : order a c with
  | lt => rfl
  | gt => exact absurd h ac
  | eq =>
    have ca : order c a ≠ .gt := by simp [lawful.swap a c, h]
    have ba := lawful.trans b c a h₂ ca
    rw [lawful.swap a b, h₁] at ba
    exact absurd rfl ba

theorem lawful_cmp_lt_trans (a b c : T) (h₁ : inst.cmp a b = ok .lt) (h₂ : inst.cmp b c = ok .lt) :
    inst.cmp a c = ok .lt := by
  rw [lawful.cmp, ok.injEq] at h₁ h₂ ⊢
  exact order_lt_trans lawful a b c h₁ (by simp [h₂])

theorem lawful_eq_trans (a b c : T) (h₁ : inst.eqInst.partialEqInst.eq a b = ok true)
    (h₂ : inst.eqInst.partialEqInst.eq b c = ok true) : inst.eqInst.partialEqInst.eq a c = ok true := by
  rw [lawful.eq, ok.injEq, beq_iff_eq] at h₁ h₂ ⊢
  have ac := lawful.trans a b c (by simp [h₁]) (by simp [h₂])
  have ca := lawful.trans c b a (by simp [lawful.swap b c, h₂]) (by simp [lawful.swap a b, h₁])
  rw [lawful.swap a c] at ca
  cases h : order a c <;> simp_all

theorem lawful_cmp_total (a b : T) :
    (∃ o, inst.cmp a b = ok o ∧ o ≠ .gt) ∨ (∃ o, inst.cmp b a = ok o ∧ o ≠ .gt) := by
  rw [lawful.cmp, lawful.cmp, lawful.swap a b]
  cases order a b <;> simp

/-- `partial_cmp` is `cmp`, and `eq` is true exactly where `cmp` is `Equal`. -/
theorem lawful_coherent (a b : T) (o : Ordering) (h : inst.cmp a b = ok o) :
    inst.partialOrdInst.partial_cmp a b = ok (some o) ∧
      (o = .eq ↔ inst.eqInst.partialEqInst.eq a b = ok true) := by
  rw [lawful.cmp, ok.injEq] at h
  subst h
  simp [lawful.partial_cmp, lawful.eq]

end Laws

private theorem compare_swapped {A : Type} [LinearOrder A] (a b : A) :
    compare b a = (compare a b).swap := by
  rcases lt_trichotomy a b with h | h | h
  · rw [compare_lt_iff_lt.mpr h, compare_gt_iff_gt.mpr h]; rfl
  · subst h; simp
  · rw [compare_gt_iff_gt.mpr h, compare_lt_iff_lt.mpr h]; rfl

/-- The order that `NodeUid::compare_nodes` gives is one that `Lawful` accepts: for an address that compares
by a total order, then the signed uid (`Member.scala:352-356`). -/
theorem node_order_is_lawful {A : Type} [LinearOrder A] :
    let order := fun (a b : A × Int) => nodeOrder (compare a.1 b.1) a.2 b.2
    (∀ a b, order b a = (order a b).swap) ∧
      (∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) := by
  have le : ∀ a b : A × Int, nodeOrder (compare a.1 b.1) a.2 b.2 ≠ .gt ↔
      a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2) := by
    intro a b
    rcases lt_trichotomy a.1 b.1 with h | h | h
    · simp [nodeOrder, compare_lt_iff_lt.mpr h, h]
    · simp [nodeOrder, h, compare_gt_iff_gt]
    · simp [nodeOrder, compare_gt_iff_gt.mpr h, not_lt.mpr (le_of_lt h), ne_of_gt h]
  constructor
  · intro a b
    simp only [nodeOrder, Ordering.swap_then, compare_swapped a.1 b.1, Int.compare_swap]
  · intro a b c hab hbc
    rw [le] at hab hbc ⊢
    rcases hab with h | ⟨h, u⟩ <;> rcases hbc with h' | ⟨h', u'⟩
    · exact .inl (h.trans h')
    · exact .inl (h' ▸ h)
    · exact .inl (h ▸ h')
    · exact .inr ⟨h.trans h', u.trans u'⟩

end ClusterDomain.TraitLaws
