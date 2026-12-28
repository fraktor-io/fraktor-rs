/- Proofs about the decisions of `fraktor-cluster-kernel-domain` (#884).

The statements translate `member_status_contract.qnt` (`statusChangesFollowTheTable`,
`olderMeansLowerNumberThenAddress`, `mergeKeepsTheFurthestStatus`, `nodesOrderByAddressThenSignedUid`)
and `app_version_contract.qnt` (`numbersDecideBeforeText`). They hold for every input of the extracted
functions. The names of `Spec` cite the lines of Apache Pekko v2.0.0. -/
import ClusterDomain.Funs
import ClusterDomain.Spec

namespace ClusterDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_kernel_domain ClusterDomain.Spec
open member.member_status member.up_number member.age_comparison member.merge_comparison
open member.node_uid app_version.version_parts

/- The table of transitions for all 81 pairs (`Member.scala:301-311`). -/
theorem can_become_refines (s next : MemberStatus) :
    MemberStatus.can_become s next = ok (decide (next ∈ allowedTransitions s)) := by
  cases s <;> cases next <;> rfl

private theorem status_eq_spec (a b : MemberStatus) :
    MemberStatus.Insts.CoreCmpPartialEqMemberStatus.eq a b = ok (decide (a = b)) := by
  cases a <;> cases b <;>
    simp [MemberStatus.Insts.CoreCmpPartialEqMemberStatus.eq, MemberStatus.read_discriminant]

/- `copy(status)` accepts the present status and the allowed ones, and names both statuses when it
refuses (`Member.scala:94-101`). -/
theorem change_to_refines (s next : MemberStatus) :
    MemberStatus.change_to s next =
      ok (if next = s ∨ next ∈ allowedTransitions s then .Ok next else .Err ⟨s, next⟩) := by
  simp only [MemberStatus.change_to, status_eq_spec, can_become_refines, bind_ok,
    member.invalid_status_transition_error.InvalidStatusTransitionError.new]
  cases s <;> cases next <;> rfl

/- A removed member stays removed, and no member joins twice. -/
theorem removed_is_final (next : MemberStatus) :
    MemberStatus.can_become .Removed next = ok false ∧
    MemberStatus.can_become next .Joining = ok false := by
  cases next <;> exact ⟨rfl, rfl⟩

/- Every status but `Removed` can become `Removed`, so no member is stuck. -/
theorem every_member_can_be_removed (s : MemberStatus) :
    MemberStatus.can_become s .Removed = ok (decide (s ≠ .Removed)) := by
  cases s <;> rfl

/- The numbers of `merge_priority` say the same as the case chain of `highestPriorityOf`, for all 72
pairs of different statuses (`Member.scala:211-223`). -/
theorem merge_priority_refines (a b : MemberStatus) (different : a ≠ b) :
    (do let mine ← MemberStatus.merge_priority a
        let theirs ← MemberStatus.merge_priority b
        ok (decide (mine > theirs))) = ok (firstWins a b) := by
  cases a <;> cases b <;> first
    | exact absurd rfl different
    | simp [MemberStatus.merge_priority, firstWins]

/- Two statuses never share a priority. -/
theorem merge_priority_injective (a b : MemberStatus)
    (same : MemberStatus.merge_priority a = MemberStatus.merge_priority b) : a = b := by
  cases a <;> cases b <;> first | rfl | (simp [MemberStatus.merge_priority] at same)

/- The age counts only between equal statuses, and its failure for two data centers reaches the caller
only there (`Member.scala:205-223`). -/
theorem keeps_first_refines (c : MergeComparison) :
    MergeComparison.keeps_first c =
      ok (if c.status = c.other_status then c.older
        else .Ok (firstWins c.status c.other_status)) := by
  obtain ⟨a, b, older⟩ := c
  cases a <;> cases b <;>
    simp [MergeComparison.keeps_first, MemberStatus.merge_priority, firstWins]

/- For different statuses a merge does not depend on the order of its arguments. -/
theorem keeps_first_swaps (a b : MemberStatus) (older older' : core.result.Result Bool Unit)
    (different : a ≠ b) (first : Bool)
    (kept : MergeComparison.keeps_first ⟨a, b, older⟩ = ok (.Ok first)) :
    MergeComparison.keeps_first ⟨b, a, older'⟩ = ok (.Ok (!first)) := by
  rw [keeps_first_refines] at kept ⊢
  cases a <;> cases b <;> first
    | exact absurd rfl different
    | (cases first <;> first | rfl | (simp [firstWins] at kept))

/- Every 32-bit integer but `Int.MaxValue` is a number of a member, also a negative one
(`Member.scala:103-105`, `:121`). -/
theorem up_number_new_spec (value : I32) :
    UpNumber.new value ⦃ r =>
      (value.val ≠ notUpNumber → r = some value) ∧ (value.val = notUpNumber → r = none) ⦄ := by
  have top : core.num.I32.MAX.val = 2147483647 := by simp [core.num.I32.MAX, I32.rMax]
  have highest : UpNumber.MAX ⦃ m => m.val = 2147483646 ⦄ := by
    unfold UpNumber.MAX
    apply WP.spec_bind (I32.sub_spec (x := core.num.I32.MAX) (y := 1#i32) (by scalar_tac) (by scalar_tac))
    intro z hz
    simp only [WP.spec_ok]
    scalar_tac
  unfold UpNumber.new
  apply WP.spec_bind highest
  intro m hm
  simp only [notUpNumber]
  split_ifs with h <;> simp only [WP.spec_ok] <;> constructor <;> intro h' <;>
    first | trivial | (exfalso; scalar_tac)

/- A number reads back as it was. -/
theorem up_number_get_spec (n : UpNumber) : UpNumber.get n = ok n := rfl

private theorem i32_order (a b : I32) :
    (if a < b then Ordering.lt else if a = b then Ordering.eq else Ordering.gt) =
      compare a.val b.val := by
  rcases lt_trichotomy a.val b.val with h | h | h
  · have : a < b := h
    simp [this, compare_lt_iff_lt.mpr h]
  · have : a = b := IScalar.eq_of_val_eq h
    subst this; simp
  · have h1 : ¬ a < b := not_lt.mpr (le_of_lt h)
    have h2 : a ≠ b := fun e => absurd (congrArg IScalar.val e) (ne_of_gt h)
    simp [h1, h2, compare_gt_iff_gt.mpr h]

/- Two members compare by when they came up, for every pair of numbers and `None`. -/
theorem compare_rise_refines (mine theirs : Option I32) :
    UpNumber.compare_rise mine theirs = ok (compare (rise mine) (rise theirs)) := by
  cases mine with
  | none =>
    cases theirs with
    | none => simp [UpNumber.compare_rise, rise]
    | some b =>
      have : (b.val : WithTop Int) < ⊤ := WithTop.coe_lt_top _
      simp [UpNumber.compare_rise, rise, compare_gt_iff_gt.mpr this]
  | some a =>
    cases theirs with
    | none =>
      have : (a.val : WithTop Int) < ⊤ := WithTop.coe_lt_top _
      simp [UpNumber.compare_rise, rise, compare_lt_iff_lt.mpr this]
    | some b =>
      have key := i32_order a b
      have cast : compare (rise (some a)) (rise (some b)) = compare a.val b.val := by
        simp only [rise]
        rcases lt_trichotomy a.val b.val with h | h | h
        · have : (a.val : WithTop Int) < (b.val : WithTop Int) := by exact_mod_cast h
          rw [compare_lt_iff_lt.mpr h, compare_lt_iff_lt.mpr this]
        · rw [h]; simp
        · have : (b.val : WithTop Int) < (a.val : WithTop Int) := by exact_mod_cast h
          rw [compare_gt_iff_gt.mpr h, compare_gt_iff_gt.mpr this]
      rw [cast, ← key]
      simp only [UpNumber.compare_rise]
      split_ifs <;> rfl

/- `None` stands for `Int.MaxValue`: the order is the one of the integers upstream compares, for every
number that `UpNumber::new` hands out (`Member.scala:88-91`, `:121`). -/
theorem rise_is_the_order_of_up_numbers (mine theirs : Option I32)
    (mineIsNumber : ∀ n, mine = some n → UpNumber.new n = ok (some n))
    (theirsIsNumber : ∀ n, theirs = some n → UpNumber.new n = ok (some n)) :
    rise mine < rise theirs ↔ upNumber mine < upNumber theirs := by
  have below : ∀ n : I32, UpNumber.new n = ok (some n) → n.val < notUpNumber := by
    intro n hn
    by_contra high
    have spec := up_number_new_spec n
    rw [hn] at spec
    simp only [WP.spec_ok] at spec
    have top : n.val = notUpNumber := by
      have := not_lt.mp high
      simp only [notUpNumber] at this ⊢
      scalar_tac
    exact absurd (spec.2 top) (by simp)
  cases mine with
  | none =>
    cases theirs with
    | none => simp [rise, upNumber]
    | some b =>
      have hb := below b (theirsIsNumber b rfl)
      simp only [rise, upNumber, not_top_lt, false_iff, not_lt]
      exact le_of_lt hb
  | some a =>
    cases theirs with
    | none =>
      have ha := below a (mineIsNumber a rfl)
      exact iff_of_true (WithTop.coe_lt_top _) ha
    | some b => simp [rise, upNumber]

open Classical in
/- The age of two members, for every pair of numbers, every address order and both answers about the
data center (`Member.scala:83-92`). -/
theorem is_older_refines (c : AgeComparison) :
    AgeComparison.is_older c =
      ok (if c.same_data_center then .Ok (decide (Older c.up_number c.other_up_number c.address))
        else .Err ()) := by
  obtain ⟨same, mine, theirs, address⟩ := c
  cases same with
  | false => simp [AgeComparison.is_older]
  | true =>
    simp only [AgeComparison.is_older, compare_rise_refines, bind_ok, ite_true, Older]
    rcases lt_trichotomy (rise mine) (rise theirs) with h | h | h
    · simp [compare_lt_iff_lt.mpr h, h]
    · cases address <;> simp [h]
    · have h1 : ¬ rise mine < rise theirs := not_lt.mpr (le_of_lt h)
      have h2 : rise mine ≠ rise theirs := ne_of_gt h
      simp [compare_gt_iff_gt.mpr h, h1, h2]

/- Of two members of one data center at most one is older. -/
theorem older_is_asymmetric (mine theirs : Option I32) (address : Ordering)
    (h : Older mine theirs address) : ¬ Older theirs mine address.swap := by
  rintro (h' | ⟨h', a'⟩) <;> rcases h with h | ⟨h, a⟩
  · exact lt_asymm h h'
  · exact absurd h (ne_of_gt h')
  · exact absurd h' (ne_of_gt h)
  · subst a; simp at a'

/- Two members have the same age only with the same number and the same address. -/
theorem older_is_total (mine theirs : Option I32) (address : Ordering)
    (neither : ¬ Older mine theirs address ∧ ¬ Older theirs mine address.swap) :
    rise mine = rise theirs ∧ address = .eq := by
  obtain ⟨h1, h2⟩ := neither
  simp only [Older, not_or, not_lt, not_and] at h1 h2
  have same := le_antisymm h2.1 h1.1
  refine ⟨same, ?_⟩
  cases address with
  | eq => rfl
  | lt => exact absurd rfl (h1.2 same)
  | gt => exact absurd rfl (h2.2 same.symm)

private theorem i64_order (a b : I64) :
    (if a < b then Ordering.lt else if a = b then Ordering.eq else Ordering.gt) =
      compare a.val b.val := by
  rcases lt_trichotomy a.val b.val with h | h | h
  · have : a < b := h
    simp [this, compare_lt_iff_lt.mpr h]
  · have : a = b := IScalar.eq_of_val_eq h
    subst this; simp
  · have h1 : ¬ a < b := not_lt.mpr (le_of_lt h)
    have h2 : a ≠ b := fun e => absurd (congrArg IScalar.val e) (ne_of_gt h)
    simp [h1, h2, compare_gt_iff_gt.mpr h]

/- Nodes compare by address and then by the signed uid, for all uids (`Member.scala:352-356`). -/
theorem compare_nodes_refines (address : Ordering) (mine theirs : I64) :
    NodeUid.compare_nodes address mine theirs = ok (nodeOrder address mine.val theirs.val) := by
  cases address with
  | lt => rfl
  | gt => rfl
  | eq =>
    simp only [NodeUid.compare_nodes, nodeOrder, Ordering.then]
    rw [← i64_order]
    split_ifs <;> rfl

/- The two sides of a comparison agree. -/
theorem compare_nodes_swaps (address : Ordering) (mine theirs : I64) :
    NodeUid.compare_nodes address.swap theirs mine =
      ok (nodeOrder address mine.val theirs.val).swap := by
  rw [compare_nodes_refines]
  cases address <;> simp [nodeOrder, Ordering.then, Int.compare_swap]

/- Only the address decides that two nodes differ in more than their incarnation. -/
theorem nodes_are_equal_iff (address : Ordering) (mine theirs : I64) :
    NodeUid.compare_nodes address mine theirs = ok .eq ↔ address = .eq ∧ mine = theirs := by
  rw [compare_nodes_refines]
  cases address <;> simp [nodeOrder, Ordering.then]
  exact ⟨fun h => IScalar.eq_of_val_eq h, fun h => congrArg IScalar.val h⟩

/- The uid is the two's complement of the 64 bits that remoting carries. -/
theorem node_uid_is_signed (bits : U64) :
    NodeUid.new bits ⦃ uid => uid.val = (bits.val : Int).bmod (2 ^ 64) ⦄ := by
  simp only [NodeUid.new, lift, bind_ok, WP.spec_ok]
  rw [UScalar.hcast_val_eq]
  rfl

/- No bit of the uid is lost. -/
theorem node_uid_round_trip (bits : U64) :
    (do let uid ← NodeUid.new bits; NodeUid.bits uid) = ok bits := by
  simp only [NodeUid.new, NodeUid.bits, lift, bind_ok, ok.injEq]
  apply UScalar.eq_of_val_eq
  simp only [UScalar.hcast, IScalar.hcast, UScalar.val]
  simp

/- The sign of the wrapped difference (`Version.scala:163`). -/
theorem compare_number_refines (a b : I32) :
    compare_number a b = ok (compare (gap a b) 0) := by
  have hv : (core.num.I32.wrapping_sub a b).val = gap a b := by
    simp only [gap, core.num.I32.wrapping_sub_val_eq]
  simp only [compare_number, lift, bind_ok]
  generalize core.num.I32.wrapping_sub a b = d at hv
  rw [← hv]
  rcases lt_trichotomy d.val 0 with h | h | h
  · have : d < 0#i32 := by scalar_tac
    simp [this, compare_lt_iff_lt.mpr h]
  · have : d = 0#i32 := by scalar_tac
    subst this; simp
  · have h1 : ¬ d < 0#i32 := by scalar_tac
    have h2 : d ≠ 0#i32 := by scalar_tac
    simp only [h1, h2, ite_false]
    rw [compare_gt_iff_gt.mpr h]

/- Without a negative number nothing wraps, and the numbers compare as integers. -/
theorem numbers_without_a_sign_do_not_wrap (a b : I32) (ha : 0 ≤ a.val) (hb : 0 ≤ b.val) :
    compare_number a b = ok (compare a.val b.val) := by
  rw [compare_number_refines]
  have hgap : gap a b = a.val - b.val := by
    unfold gap
    apply Int.bmod_eq_of_le <;> scalar_tac
  rw [hgap]
  congr 1
  rcases lt_trichotomy a.val b.val with h | h | h
  · rw [compare_lt_iff_lt.mpr h, compare_lt_iff_lt.mpr (Int.sub_neg_of_lt h)]
  · rw [h]; simp
  · rw [compare_gt_iff_gt.mpr h, compare_gt_iff_gt.mpr (Int.sub_pos_of_lt h)]

private theorem u16_order (a b : U16) :
    (if a < b then Ordering.lt else if a > b then Ordering.gt else Ordering.eq) =
      compare a.val b.val := by
  rcases lt_trichotomy a.val b.val with h | h | h
  · have : a < b := h
    simp [this, compare_lt_iff_lt.mpr h]
  · have : a = b := UScalar.eq_of_val_eq h
    subst this; simp
  · have h1 : ¬ a < b := not_lt.mpr (le_of_lt h)
    have h2 : a > b := h
    simp [h1, h2, compare_gt_iff_gt.mpr h]

private theorem compare_units_loop_refines (this other : Slice U16) (index : Usize)
    (h1 : index.val ≤ this.val.length) (h2 : index.val ≤ other.val.length) :
    compare_units_loop this other index
      ⦃ r => r = orderUnits (this.val.drop index.val) (other.val.drop index.val) ⦄ := by
  unfold compare_units_loop
  by_cases hi : index.val < this.val.length
  · have ci : index < Slice.len this := by scalar_tac
    by_cases hj : index.val < other.val.length
    · have cj : index < Slice.len other := by scalar_tac
      simp only [ci, cj, ite_true]
      rw [List.drop_eq_getElem_cons hi, List.drop_eq_getElem_cons hj, orderUnits]
      apply WP.spec_bind (Slice.index_usize_spec this index hi)
      intro a ha
      apply WP.spec_bind (Slice.index_usize_spec other index hj)
      intro b hb
      rw [← ha, ← hb, ← u16_order]
      by_cases hlt : a < b
      · simp [hlt, Ordering.then]
      · by_cases hgt : a > b
        · simp [hlt, hgt, Ordering.then]
        · simp only [hlt, hgt, ite_false, Ordering.then]
          have room : index.val + (1#usize : Usize).val ≤ Usize.max := by scalar_tac
          apply WP.spec_bind (Usize.add_spec room)
          intro next hnext
          have hn : next.val = index.val + 1 := by scalar_tac
          have rest := compare_units_loop_refines this other next (by scalar_tac) (by scalar_tac)
          rw [hn] at rest
          exact rest
    · have cj : ¬ index < Slice.len other := by scalar_tac
      have c1 : ¬ Slice.len this < Slice.len other := by scalar_tac
      have c2 : Slice.len this ≠ Slice.len other := by
        intro e
        have := congrArg UScalar.val e
        scalar_tac
      have empty : other.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp hj)
      simp only [ci, cj, c1, c2, ite_true, ite_false, WP.spec_ok]
      rw [empty, List.drop_eq_getElem_cons hi, orderUnits]
  · have ci : ¬ index < Slice.len this := by scalar_tac
    have empty : this.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp hi)
    simp only [ci, ite_false]
    rw [empty]
    by_cases hj : index.val < other.val.length
    · have c1 : Slice.len this < Slice.len other := by scalar_tac
      simp only [c1, ite_true, WP.spec_ok]
      rw [List.drop_eq_getElem_cons hj, orderUnits]
    · have c1 : ¬ Slice.len this < Slice.len other := by scalar_tac
      have c2 : Slice.len this = Slice.len other := by
        apply UScalar.eq_of_val_eq
        scalar_tac
      have empty' : other.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp hj)
      rw [ite_eq_right c1, ite_eq_left c2, empty', orderUnits]
      simp only [WP.spec_ok]
termination_by this.val.length - index.val
decreasing_by scalar_tac

/- Texts of every length compare as `String.compareTo` does (`Version.scala:177`). -/
theorem compare_units_refines (this other : Slice U16) :
    compare_units this other ⦃ r => r = orderUnits this.val other.val ⦄ := by
  have all := compare_units_loop_refines this other 0#usize (by scalar_tac) (by scalar_tac)
  simpa [compare_units] using all

/- What follows the numbers, for texts of every length (`Version.scala:172-177`). -/
theorem compare_rest_refines (this other : Slice U16) :
    compare_rest this other ⦃ r => r = orderRest this.val other.val ⦄ := by
  have units := compare_units_refines this other
  cases mine : this.val <;> cases theirs : other.val <;> rw [mine, theirs] at units <;>
    simp [compare_rest, Slice.length, mine, theirs, orderRest] <;> exact units

private theorem compare_numbers_refines (a b : VersionParts) :
    VersionParts.compare_numbers a b =
      ok (orderNumbers [gap a.first b.first, gap a.second b.second, gap a.third b.third,
        gap a.fourth b.fourth]) := by
  simp only [VersionParts.compare_numbers, compare_number_refines, bind_ok, orderNumbers,
    List.foldr_cons, List.foldr_nil]
  cases compare (gap a.first b.first) 0 <;> cases compare (gap a.second b.second) 0 <;>
    cases compare (gap a.third b.third) 0 <;> cases compare (gap a.fourth b.fourth) 0 <;>
    simp [Ordering.then]

/- Two versions compare by the first number that differs, and then by what follows the numbers, for every
version (`Version.scala:156-183`). -/
theorem version_compare_refines (a b : VersionParts) :
    VersionParts.compare a b ⦃ r =>
      r = (orderNumbers [gap a.first b.first, gap a.second b.second, gap a.third b.third,
        gap a.fourth b.fourth]).then (orderRest a.rest.val b.rest.val) ⦄ := by
  have rest := compare_rest_refines (alloc.vec.Vec.deref a.rest) (alloc.vec.Vec.deref b.rest)
  simp only [VersionParts.compare, compare_numbers_refines, bind_ok]
  cases orderNumbers [gap a.first b.first, gap a.second b.second, gap a.third b.third,
    gap a.fourth b.fourth] with
  | lt => simp [Ordering.then]
  | gt => simp [Ordering.then]
  | eq => simpa [Ordering.then, alloc.vec.Vec.deref] using rest

/- A release is newer than a milestone of it, and the milestone is older (`VersionSpec.scala:56-65`). -/
theorem release_is_newer_than_its_milestone (a : VersionParts) (release : a.rest.val = [])
    (qualifier : alloc.vec.Vec U16) (named : qualifier.val ≠ []) :
    VersionParts.compare a { a with rest := qualifier } ⦃ r => r = .gt ⦄ ∧
    VersionParts.compare { a with rest := qualifier } a ⦃ r => r = .lt ⦄ := by
  have same : ∀ n : I32, gap n n = 0 := by intro n; simp [gap]
  constructor
  · refine WP.spec_mono (version_compare_refines _ _) ?_
    rintro r rfl
    cases h : qualifier.val with
    | nil => exact absurd h named
    | cons _ _ => simp [same, orderNumbers, release, orderRest, Ordering.then]
  · refine WP.spec_mono (version_compare_refines _ _) ?_
    rintro r rfl
    cases h : qualifier.val with
    | nil => exact absurd h named
    | cons _ _ => simp [same, orderNumbers, release, orderRest, Ordering.then]

/- Every version is as new as itself. -/
theorem version_compare_self (a : VersionParts) : VersionParts.compare a a ⦃ r => r = .eq ⦄ := by
  have units : ∀ l : List U16, orderUnits l l = .eq := by
    intro l
    induction l with
    | nil => rfl
    | cons u l ih => simp [orderUnits, ih]
  refine WP.spec_mono (version_compare_refines _ _) ?_
  rintro r rfl
  have rest : orderRest a.rest.val a.rest.val = .eq := by
    cases h : a.rest.val with
    | nil => rfl
    | cons u l =>
      have := units (u :: l)
      simpa [orderRest] using this
  simp [gap, orderNumbers, rest]

end ClusterDomain.Proofs
