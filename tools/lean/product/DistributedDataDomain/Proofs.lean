/- Proofs about the public decisions of `fraktor-distributed-data-kernel-domain` (#884), on top of the map laws
in `JoinMap.lean`. The names of `Spec` cite the lines of Apache Pekko v2.0.0. -/
import DistributedDataDomain.JoinMap

namespace DistributedDataDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_distributed_data_kernel_domain DistributedDataDomain.Spec
open version_vector version_vector.version_ordering

variable {N A : Type _} [LinearOrder N] (ord : core.cmp.Ord N) (clone : core.clone.Clone N)

/- Version vectors -/

/- What every `VersionVector` keeps, and what a caller reads from it. -/
def Valid (v : VersionVector N) : Prop := Sorted v.versions.entries.val
def at_ (v : VersionVector N) : N → WithBot I64 := lookup (K := N) (V := I64) v.versions.entries.val
def nodes (v : VersionVector N) : Finset N := JoinMap.keys (K := N) (V := I64) v.versions.entries.val

theorem version_ord : LawfulOrd (K := I64) version.Version.Insts.CoreCmpOrd := by
  refine ⟨fun a b => ?_⟩
  change ok (compare a.val b.val) = ok (compare a b)
  congr 1
  rcases lt_trichotomy a b with h | h | h
  · rw [compare_lt_iff_lt.2 h, compare_lt_iff_lt.2 (by scalar_tac)]
  · subst h; simp
  · rw [compare_gt_iff_gt.2 h, compare_gt_iff_gt.2 (by scalar_tac)]

theorem mem_nodes (v : VersionVector N) (n : N) : n ∈ nodes v ↔ at_ v n ≠ ⊥ := JoinMap.mem_keys _ _

theorem nodes_card (v : VersionVector N) (h : Valid v) : (nodes v).card = v.versions.entries.val.length := by
  have := JoinMap.total_keys (K := N) (V := I64) v.versions.entries.val [] h List.Pairwise.nil
  simpa [JoinMap.keys, missing, nodes] using this.symm

theorem version_vector_ext (a b : VersionVector N) (va : Valid a) (vb : Valid b)
    (same : ∀ n, at_ a n = at_ b n) : a = b := by
  have := JoinMap.joinMap_ext (K := N) (V := I64) _ _ va vb same
  cases a; cases b; simp_all

omit [LinearOrder N] in
theorem version_vector_new : ∃ v, VersionVector.new N = ok v ∧ v.versions.entries.val = [] :=
  ⟨⟨⟨alloc.vec.Vec.new _⟩⟩, by simp [VersionVector.new, join_map.JoinMap.new], by simp⟩

theorem version_vector_new_is_empty :
    ∃ v : VersionVector N, VersionVector.new N = ok v ∧ Valid v ∧ ∀ n, at_ v n = ⊥ := by
  obtain ⟨v, h, nil⟩ := version_vector_new (N := N)
  exact ⟨v, h, by simp [Valid, Sorted, nil], by simp [at_, nil, lookup]⟩

theorem version_at_refines (lawful : LawfulOrd ord) (v : VersionVector N) (h : Valid v) (n : N) :
    ∃ answer, VersionVector.version_at ord clone v n = ok answer ∧ Spec.read answer = at_ v n :=
  JoinMap.get_ok ord clone _ _ lawful v.versions h n

theorem contains_refines (lawful : LawfulOrd ord) (v : VersionVector N) (h : Valid v) (n : N) :
    ∃ answer, VersionVector.contains ord clone v n = ok answer ∧ (answer = true ↔ at_ v n ≠ ⊥) := by
  obtain ⟨answer, hg, hr⟩ := version_at_refines ord clone lawful v h n
  refine ⟨answer.isSome, ?_, by rw [← hr]; cases answer <;> simp [Spec.read]⟩
  simp only [VersionVector.version_at] at hg
  simp [VersionVector.contains, hg]

/- `increment` (`VersionVector.scala:351-354`) sets the version of one node. It fails only if a new node
does not fit into a `Vec`. -/
theorem increment_refines (lawful : LawfulOrd ord) (v : VersionVector N) (h : Valid v) (n : N) (value : I64)
    (fits : (nodes v ∪ {n}).card ≤ Usize.max) :
    ∃ r, VersionVector.increment ord clone v n value = ok r ∧ Valid r ∧
      ∀ m, at_ r m = if m = n then (value : WithBot I64) else at_ v m := by
  rcases JoinMap.put_outcome ord clone version.Version.Insts.CoreCmpOrd version.Version.Insts.CoreMarkerCopy
    lawful v.versions h n value with ⟨previous, m, hm, -, sorted, view⟩ | ⟨absent, full, -⟩
  · exact ⟨⟨m⟩, by simp [VersionVector.increment, hm], sorted, view⟩
  · exfalso
    have new : n ∉ nodes v := by rw [mem_nodes, not_not]; exact absent
    rw [Finset.card_union_of_disjoint (by simpa using new), nodes_card v h, full] at fits
    simp at fits

/- `prune` (`VersionVector.scala:327-328`, `:398-399`) forgets one node and writes for another. -/
theorem prune_refines (lawful : LawfulOrd ord) (v : VersionVector N) (h : Valid v) (removed into : N)
    (value : I64) (fits : (nodes v ∪ {into}).card ≤ Usize.max) :
    ∃ r, VersionVector.prune ord clone v removed into value = ok r ∧ Valid r ∧
      ∀ m, at_ r m = if m = into then (value : WithBot I64) else if m = removed then ⊥ else at_ v m := by
  obtain ⟨found, m, hm, -, sorted, view⟩ := JoinMap.remove_ok ord clone version.Version.Insts.CoreCmpOrd
    version.Version.Insts.CoreMarkerCopy lawful v.versions h removed
  have sub : nodes ⟨m⟩ ⊆ nodes v := by
    intro k hk
    rw [mem_nodes] at hk ⊢
    simp only [at_, view] at hk
    by_cases same : k = removed
    · simp [same] at hk
    · simpa only [at_, same, ↓reduceIte] using hk
  obtain ⟨r, hr, vr, viewR⟩ := increment_refines ord clone lawful ⟨m⟩ sorted into value
    (le_trans (Finset.card_le_card (Finset.union_subset_union_left sub)) fits)
  refine ⟨r, ?_, vr, fun k => by rw [viewR]; simp only [at_, view]⟩
  simp only [VersionVector.increment] at hr
  simp only [VersionVector.prune, hm, bind_ok]
  exact hr

/- `pruningCleanup` (`VersionVector.scala:330-331`, `:401-403`). -/
theorem pruning_cleanup_refines (lawful : LawfulOrd ord) (v : VersionVector N) (h : Valid v) (removed : N) :
    ∃ changed r, VersionVector.pruning_cleanup ord clone v removed = ok (changed, r) ∧ Valid r ∧
      (changed = true ↔ at_ v removed ≠ ⊥) ∧ ∀ m, at_ r m = if m = removed then ⊥ else at_ v m := by
  obtain ⟨found, m, hm, hf, sorted, view⟩ := JoinMap.remove_ok ord clone version.Version.Insts.CoreCmpOrd
    version.Version.Insts.CoreMarkerCopy lawful v.versions h removed
  exact ⟨found, ⟨m⟩, by simp [VersionVector.pruning_cleanup, hm], sorted, hf, view⟩

/- `compareTo` -/

theorem compare_refines (lawful : LawfulOrd ord) (a b : VersionVector N) (va : Valid a) (vb : Valid b) :
    VersionVector.compare ord clone a b = ok (compareTo (at_ a) (at_ b)) := by
  obtain ⟨below, above, hd, hb, ha⟩ := JoinMap.differences_ok ord clone _
    version.Version.Insts.CoreMarkerCopy lawful version_ord a.versions b.versions va vb
  change (below = true ↔ ∃ k, at_ a k < at_ b k) at hb
  change (above = true ↔ ∃ k, at_ b k < at_ a k) at ha
  simp only [VersionVector.compare, hd, bind_ok, VersionOrdering.from_differences]
  have le1 : (∀ i, at_ a i ≤ at_ b i) ↔ ¬ above = true := by rw [ha]; push Not; rfl
  have le2 : (∀ i, at_ b i ≤ at_ a i) ↔ ¬ below = true := by rw [hb]; push Not; rfl
  have eq : (∀ i, at_ a i = at_ b i) ↔ ¬ above = true ∧ ¬ below = true := by
    rw [← le1, ← le2]
    exact ⟨fun h => ⟨fun i => le_of_eq (h i), fun i => le_of_eq (h i).symm⟩,
      fun h i => le_antisymm (h.1 i) (h.2 i)⟩
  simp only [compareTo, gt_iff_lt, ge_iff_le, eq, le1, le2, ← hb, ← ha]
  cases below <;> cases above <;> simp

section Compare

variable (c1 c2 c3 : N → WithBot I64)

omit [LinearOrder N] in
theorem compare_same_iff : compareTo c1 c2 = .Same ↔ ∀ i, c1 i = c2 i := by
  unfold compareTo; split_ifs <;> simp_all

omit [LinearOrder N] in
theorem compare_before_iff : compareTo c1 c2 = .Before ↔ (∀ i, c1 i ≤ c2 i) ∧ ∃ j, c1 j < c2 j := by
  unfold compareTo
  split_ifs with h h1 h2
  · simp [h]
  · simpa using h1
  · simpa using h1
  · simpa using h1

omit [LinearOrder N] in
theorem compare_after_iff : compareTo c1 c2 = .After ↔ (∀ i, c2 i ≤ c1 i) ∧ ∃ j, c2 j < c1 j := by
  unfold compareTo
  split_ifs with h h1 h2
  · simp [h]
  · obtain ⟨j, hj⟩ := h1.2
    simp only [false_iff, not_and]
    exact fun g => absurd (g j) (not_le_of_gt hj)
  · simpa using h2
  · simpa using h2

omit [LinearOrder N] in
/- Reading the comparison from the other side. -/
theorem compare_swaps : compareTo c2 c1 = swapped (compareTo c1 c2) := by
  cases h : compareTo c1 c2 with
  | Same => exact (compare_same_iff _ _).2 fun i => ((compare_same_iff _ _).1 h i).symm
  | Before => exact (compare_after_iff _ _).2 ((compare_before_iff _ _).1 h)
  | After => exact (compare_before_iff _ _).2 ((compare_after_iff _ _).1 h)
  | Concurrent =>
    cases g : compareTo c2 c1 with
    | Same => have := (compare_same_iff c1 c2).2 fun i => ((compare_same_iff _ _).1 g i).symm; simp_all
    | Before => have := (compare_after_iff c1 c2).2 ((compare_before_iff _ _).1 g); simp_all
    | After => have := (compare_before_iff c1 c2).2 ((compare_after_iff _ _).1 g); simp_all
    | Concurrent => rfl

omit [LinearOrder N] in
theorem compare_before_transitive (h : compareTo c1 c2 = .Before) (g : compareTo c2 c3 = .Before) :
    compareTo c1 c3 = .Before := by
  rw [compare_before_iff] at h g ⊢
  obtain ⟨le1, j, lt⟩ := h
  exact ⟨fun i => le_trans (le1 i) (g.1 i), j, lt_of_lt_of_le lt (g.1 j)⟩

end Compare

/- Only equal vectors are `Same`. -/
theorem compare_same_iff_equal (lawful : LawfulOrd ord) (a b : VersionVector N) (va : Valid a) (vb : Valid b) :
    VersionVector.compare ord clone a b = ok .Same ↔ a = b := by
  rw [compare_refines ord clone lawful a b va vb, ok.injEq, compare_same_iff]
  exact ⟨version_vector_ext a b va vb, fun h i => by rw [h]⟩

/- The four questions agree with `compareTo` (`VersionVector.scala:161-179`). -/
theorem questions_refine (lawful : LawfulOrd ord) (a b : VersionVector N) (va : Valid a) (vb : Valid b) :
    VersionVector.is_before ord clone a b = ok (decide (compareTo (at_ a) (at_ b) = .Before)) ∧
    VersionVector.is_after ord clone a b = ok (decide (compareTo (at_ a) (at_ b) = .After)) ∧
    VersionVector.is_same ord clone a b = ok (decide (compareTo (at_ a) (at_ b) = .Same)) ∧
    VersionVector.is_concurrent ord clone a b = ok (decide (compareTo (at_ a) (at_ b) = .Concurrent)) := by
  simp only [VersionVector.is_before, VersionVector.is_after, VersionVector.is_same,
    VersionVector.is_concurrent, compare_refines ord clone lawful a b va vb, bind_ok]
  cases compareTo (at_ a) (at_ b) <;> simp

/- A write comes after the vector that it started from exactly if its version is higher. -/
theorem increment_is_after_iff (lawful : LawfulOrd ord) (v r : VersionVector N) (h : Valid v) (n : N)
    (value : I64) (fits : (nodes v ∪ {n}).card ≤ Usize.max)
    (hr : VersionVector.increment ord clone v n value = ok r) :
    VersionVector.compare ord clone r v = ok .After ↔ at_ v n < (value : WithBot I64) := by
  obtain ⟨r', hr', vr, view⟩ := increment_refines ord clone lawful v h n value fits
  rw [hr, ok.injEq] at hr'
  subst hr'
  rw [compare_refines ord clone lawful r v vr h, ok.injEq, compare_after_iff]
  constructor
  · rintro ⟨-, j, less⟩
    rw [view] at less
    by_cases same : j = n
    · simpa [same] using less
    · simp [same] at less
  · intro less
    refine ⟨fun i => ?_, n, by simpa [view] using less⟩
    rw [view]
    by_cases same : i = n
    · simpa [same] using le_of_lt less
    · simp [same]

/- `merge` -/

omit [LinearOrder N] in
/- An update keeps the higher version, and drops what only `others` has and is not above 0. -/
private theorem added_eq (c1 c2 : N → WithBot I64) (n : N) :
    added c1 c2 n = max (if c1 n = ⊥ ∧ c2 n ≤ ((version.Version.ZERO : I64) : WithBot I64) then ⊥ else c2 n)
      (c1 n) := by
  unfold added
  cases h1 : c1 n with
  | bot =>
    cases h2 : c2 n with
    | bot => simp
    | coe t =>
      by_cases p : t > orZero ⊥
      · have : ¬ t ≤ version.Version.ZERO := by simpa [orZero, version.Version.ZERO] using p
        simp [p, this]
      · have : t ≤ version.Version.ZERO := by simpa [orZero, version.Version.ZERO] using p
        simp [p, this]
  | coe v =>
    cases h2 : c2 n with
    | bot => simp
    | coe t =>
      by_cases p : t > orZero (v : WithBot I64)
      · have : v ≤ t := le_of_lt p
        simp only [p, ↓reduceIte]; simp [this]
      · have : t ≤ v := by simpa [orZero] using p
        simp only [p, ↓reduceIte]; simp [this]

/- What an accepted merge gives, and that a merge whose nodes fit into a `Vec` is accepted
(`VersionVector.scala:307-319`, `:370-390`). -/
theorem version_vector_merge_refines (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a b : VersionVector N) (va : Valid a) (vb : Valid b) :
    ((nodes a ∪ nodes b).card ≤ Usize.max → ∃ changed r, VersionVector.merge ord clone a b = ok (changed, r)) ∧
    ∀ changed r, VersionVector.merge ord clone a b = ok (changed, r) →
      Valid r ∧ (changed = true ↔ r ≠ a) ∧
      at_ r = mergeVersions (nodes a).card (nodes b).card (at_ a) (at_ b) := by
  have la : join_map.JoinMap.len a.versions = ok (alloc.vec.Vec.len a.versions.entries) := rfl
  have lb : join_map.JoinMap.len b.versions = ok (alloc.vec.Vec.len b.versions.entries) := rfl
  have ca := nodes_card a va
  have cb := nodes_card b vb
  -- A merge of the entries that are left in `a`
  have join : ∀ (m : join_map.JoinMap N version.Version) (forgot : Bool), Sorted m.entries.val →
      nodes ⟨m⟩ ⊆ nodes a →
      (forgot = true → ∃ k, at_ a k ≠ ⊥ ∧ at_ b k = ⊥ ∧ at_ ⟨m⟩ k = ⊥) → (forgot = false → m = a.versions) →
      ∀ out, out = (do
          let (raised, jm1) ← join_map.JoinMap.merge ord clone version.Version.Insts.CoreCmpOrd
            version.Version.Insts.CoreMarkerCopy m b.versions
          if forgot then ok (true, (⟨jm1⟩ : VersionVector N)) else ok (raised, ⟨jm1⟩)) →
      ((nodes a ∪ nodes b).card ≤ Usize.max → ∃ changed r, out = ok (changed, r)) ∧
      ∀ changed r, out = ok (changed, r) → Valid r ∧ (changed = true ↔ r ≠ a) ∧
        ∀ n, at_ r n = max (at_ ⟨m⟩ n) (at_ b n) := by
    intro m forgot sm sub lost same out hout
    rcases JoinMap.merge_outcome ord clone version.Version.Insts.CoreCmpOrd
        version.Version.Insts.CoreMarkerCopy lawful copies version_ord m b.versions sm vb with
      ⟨raised, jm, hj, merged⟩ | ⟨full, e, he⟩
    · have out' : out = ok (forgot || raised, ⟨jm⟩) := by rw [hout, hj]; cases forgot <;> simp
      refine ⟨fun _ => ⟨_, _, out'⟩, fun changed r hr => ?_⟩
      rw [out', ok.injEq, Prod.mk.injEq] at hr
      obtain ⟨rfl, rfl⟩ := hr
      refine ⟨merged.sorted, ?_, merged.lookup⟩
      cases forgot with
      | true =>
        obtain ⟨k, present, absent, gone⟩ := lost rfl
        simp only [Bool.true_or, true_iff]
        intro h
        have := merged.lookup k
        change at_ ⟨jm⟩ k = max (at_ ⟨m⟩ k) (at_ b k) at this
        rw [h, gone, absent, max_self] at this
        exact present this
      | false =>
        have ma := same rfl
        subst ma
        rw [Bool.false_or, merged.changed]
        simp only [Bool.false_eq_true, false_or]
        constructor
        · rintro ⟨k, less⟩ h
          have := merged.lookup k
          change at_ ⟨jm⟩ k = _ at this
          rw [h] at this
          change at_ a k = max (at_ a k) _ at this
          exact absurd (max_eq_left_iff.1 this.symm) (not_le_of_gt less)
        · intro h
          by_contra none
          push Not at none
          exact h (version_vector_ext _ _ merged.sorted va fun k =>
            (merged.lookup k).trans (max_eq_left (none k)))
    · constructor
      · intro fits
        rw [JoinMap.total_keys _ _ sm vb] at full
        exact absurd (le_trans (Finset.card_le_card (Finset.union_subset_union_left sub)) fits)
          (Nat.not_le_of_lt full)
      · intro changed r hr; rw [hout, he] at hr; simp at hr
  have plain := join a.versions false va (fun _ h => h) (by simp) (fun _ => rfl)
  by_cases one : (nodes b).card = 1
  · have one' : alloc.vec.Vec.len b.versions.entries = 1#usize := by rw [cb] at one; scalar_tac
    have few : ¬ alloc.vec.Vec.len b.versions.entries > 1#usize := by rw [one']; simp
    have some' : ¬ (1#usize = 0#usize) := by scalar_tac
    by_cases many : (nodes a).card > 1
    · have many' : alloc.vec.Vec.len a.versions.entries > 1#usize := by rw [ca] at many; scalar_tac
      have inside : (0#usize).val < b.versions.entries.val.length := by rw [← cb, one]; simp
      have test := JoinMap.is_unknown_ok ord clone version.Version.Insts.CoreCmpOrd
        version.Version.Insts.CoreMarkerCopy lawful version_ord b.versions a.versions va
        version.Version.ZERO 0#usize inside
      obtain ⟨e, single⟩ := List.length_eq_one_iff.1 (cb.symm.trans one)
      have first : b.versions.entries.val[(0#usize).val] = e := by simp [single]
      have test' := test.trans (congrArg (fun x => ok (JoinMap.unknown (K := N) (V := I64)
        a.versions.entries.val version.Version.ZERO x)) first)
      have viewB : ∀ n, at_ b n = if n = e.1 then ((e.2 : I64) : WithBot I64) else ⊥ := by
        intro n; simp [at_, single, lookup]
      have spec : mergeVersions (nodes a).card (nodes b).card (at_ a) (at_ b) = added (at_ a) (at_ b) := by
        simp [mergeVersions, one, many, show ¬ (nodes a).card = 0 by scalar_tac]
      rw [spec]
      cases drop : JoinMap.unknown (K := N) (V := I64) a.versions.entries.val version.Version.ZERO e with
      | true =>
        have run : VersionVector.merge ord clone a b = ok (false, a) := by
          simp only [VersionVector.merge, la, lb, bind_ok, one', ite_eq_right some', ↓reduceIte, ite_eq_left many',
            test', drop]
        simp only [JoinMap.unknown, decide_eq_true_eq] at drop
        refine ⟨fun _ => ⟨_, _, run⟩, fun changed r hr => ?_⟩
        rw [run, ok.injEq, Prod.mk.injEq] at hr
        obtain ⟨rfl, rfl⟩ := hr
        refine ⟨va, by simp, funext fun n => ?_⟩
        rw [added_eq, viewB]
        by_cases same : n = e.1
        · have : at_ a n = ⊥ := by rw [same]; exact drop.2
          rw [ite_eq_left same, ite_eq_left ⟨this, WithBot.coe_le_coe.2 drop.1⟩, this, max_self]
        · simp [same]
      | false =>
        have run : VersionVector.merge ord clone a b = (do
            let (raised, jm1) ← join_map.JoinMap.merge ord clone version.Version.Insts.CoreCmpOrd
              version.Version.Insts.CoreMarkerCopy a.versions b.versions
            if false then ok (true, (⟨jm1⟩ : VersionVector N)) else ok (raised, ⟨jm1⟩)) := by
          simp only [VersionVector.merge, la, lb, bind_ok, one', ite_eq_right some', ↓reduceIte, ite_eq_left many',
            test', drop]
          simp
        obtain ⟨total, facts⟩ := plain _ run
        refine ⟨total, fun changed r hr => ?_⟩
        obtain ⟨vr, flag, view⟩ := facts changed r hr
        refine ⟨vr, flag, funext fun n => ?_⟩
        simp only [JoinMap.unknown, decide_eq_false_iff_not, not_and] at drop
        rw [view, added_eq, viewB, max_comm]
        by_cases same : n = e.1
        · have keep : ¬ (at_ a n = ⊥ ∧ e.2 ≤ version.Version.ZERO) := by
            rintro ⟨h1, h2⟩; exact drop h2 (by rw [same] at h1; exact h1)
          simp only [same, ↓reduceIte, WithBot.coe_le_coe]
          rw [ite_eq_right (by rw [same] at keep; exact keep)]
        · simp [same]
    · have many' : ¬ alloc.vec.Vec.len a.versions.entries > 1#usize := by rw [ca] at many; scalar_tac
      have run : VersionVector.merge ord clone a b = (do
          let (raised, jm1) ← join_map.JoinMap.merge ord clone version.Version.Insts.CoreCmpOrd
            version.Version.Insts.CoreMarkerCopy a.versions b.versions
          if false then ok (true, (⟨jm1⟩ : VersionVector N)) else ok (raised, ⟨jm1⟩)) := by
        simp only [VersionVector.merge, la, lb, bind_ok, one', ite_eq_right some', ↓reduceIte, ite_eq_right many']
        simp
      obtain ⟨total, facts⟩ := plain _ run
      refine ⟨total, fun changed r hr => ?_⟩
      obtain ⟨vr, flag, view⟩ := facts changed r hr
      refine ⟨vr, flag, funext fun n => ?_⟩
      rw [view]
      by_cases empty : (nodes a).card = 0
      · have none : at_ a n = ⊥ := by
          by_contra h; rw [← ne_eq, ← mem_nodes, Finset.card_eq_zero.1 empty] at h; simp at h
        simp [mergeVersions, one, empty, none]
      · simp [mergeVersions, one, empty, many]
  · have one' : ¬ alloc.vec.Vec.len b.versions.entries = 1#usize := by rw [cb] at one; scalar_tac
    by_cases many : (nodes b).card > 1
    · have many' : alloc.vec.Vec.len b.versions.entries > 1#usize := by rw [cb] at many; scalar_tac
      have some' : ¬ alloc.vec.Vec.len b.versions.entries = 0#usize := by rw [cb] at many; scalar_tac
      obtain ⟨forgot, m, hm, sm, view, lost⟩ := JoinMap.forget_unknown_ok ord clone
        version.Version.Insts.CoreCmpOrd version.Version.Insts.CoreMarkerCopy lawful version_ord a.versions
        b.versions va vb version.Version.ZERO
      have run : VersionVector.merge ord clone a b = (do
          let (raised, jm1) ← join_map.JoinMap.merge ord clone version.Version.Insts.CoreCmpOrd
            version.Version.Insts.CoreMarkerCopy m b.versions
          if forgot then ok (true, (⟨jm1⟩ : VersionVector N)) else ok (raised, ⟨jm1⟩)) := by
        simp only [VersionVector.merge, la, lb, bind_ok, ite_eq_right some', ite_eq_right one', ite_eq_left many', hm]
        exact bind_ok _ _
      obtain ⟨total, facts⟩ := join m forgot sm (by
          intro k hk
          rw [mem_nodes] at hk ⊢
          intro h
          apply hk
          have := view k
          change at_ ⟨m⟩ k = _ at this
          rw [this, show lookup (K := N) (V := I64) a.versions.entries.val k = ⊥ from h]
          simp)
        (by
          intro h
          obtain ⟨k, h1, h2, h3⟩ := lost.1 h
          exact ⟨k, h1, h2, (view k).trans (ite_eq_left ⟨h2, h3⟩)⟩)
        (by
          intro h
          refine JoinMap.joinMap_ext _ _ sm va fun k => ?_
          rw [view]
          by_cases drop : lookup (K := N) (V := I64) b.versions.entries.val k = ⊥ ∧
              lookup (K := N) (V := I64) a.versions.entries.val k ≤ ((version.Version.ZERO : I64) : WithBot I64)
          · rw [ite_eq_left drop]
            by_contra held
            have := lost.2 ⟨k, fun e => held e.symm, drop.1, drop.2⟩
            simp [h] at this
          · rw [ite_eq_right drop]) _ run
      refine ⟨total, fun changed r hr => ?_⟩
      obtain ⟨vr, flag, viewR⟩ := facts changed r hr
      refine ⟨vr, flag, funext fun n => ?_⟩
      rw [viewR, show at_ ⟨m⟩ n = _ from view n]
      by_cases empty : (nodes a).card = 0
      · have none : at_ a n = ⊥ := by
          by_contra h; rw [← ne_eq, ← mem_nodes, Finset.card_eq_zero.1 empty] at h; simp at h
        have none' : lookup (K := N) (V := I64) a.versions.entries.val n = ⊥ := none
        simp [mergeVersions, empty, none', show ¬ (nodes b).card = 0 by scalar_tac]
      · simp only [mergeVersions, empty, many, show ¬ (nodes b).card = 0 by scalar_tac, ↓reduceIte, added_eq]
        rfl
    · have none : (nodes b).card = 0 := by scalar_tac
      have none' : alloc.vec.Vec.len b.versions.entries = 0#usize := by rw [cb] at none; scalar_tac
      by_cases lone : (nodes a).card = 1
      · have lone' : alloc.vec.Vec.len a.versions.entries = 1#usize := by rw [ca] at lone; scalar_tac
        obtain ⟨forgot, m, hm, sm, view, lost⟩ := JoinMap.forget_unknown_ok ord clone
          version.Version.Insts.CoreCmpOrd version.Version.Insts.CoreMarkerCopy lawful version_ord a.versions
          b.versions va vb version.Version.ZERO
        have run : VersionVector.merge ord clone a b = ok (forgot, ⟨m⟩) := by
          simp only [VersionVector.merge, la, lb, bind_ok, none', lone', ↓reduceIte, hm]
          rfl
        refine ⟨fun _ => ⟨_, _, run⟩, fun changed r hr => ?_⟩
        rw [run, ok.injEq, Prod.mk.injEq] at hr
        obtain ⟨rfl, rfl⟩ := hr
        refine ⟨sm, ?_, funext fun n => ?_⟩
        · rw [lost]
          constructor
          · rintro ⟨k, present, absent, low⟩ same
            have gone := view k
            rw [ite_eq_left ⟨absent, low⟩, show m = a.versions from congrArg VersionVector.versions same] at gone
            exact present gone
          · intro differs
            by_contra kept
            push Not at kept
            refine differs (version_vector_ext _ _ sm va fun k => (view k).trans ?_)
            by_cases held : lookup (K := N) (V := I64) a.versions.entries.val k = ⊥
            · rw [held]; simp [at_, held]
            · exact ite_eq_right fun h => absurd h.2 (not_le_of_gt (kept k held h.1))
        · have gone : at_ b n = ⊥ := by
            by_contra h; rw [← ne_eq, ← mem_nodes, Finset.card_eq_zero.1 none] at h; simp at h
          have spec : mergeVersions (nodes a).card (nodes b).card (at_ a) (at_ b) = added (at_ b) (at_ a) := by
            simp [mergeVersions, none, lone]
          rw [spec, added_eq, max_eq_left (by rw [gone]; exact bot_le)]
          exact view n
      · have lone' : ¬ alloc.vec.Vec.len a.versions.entries = 1#usize := by rw [ca] at lone; scalar_tac
        have run : VersionVector.merge ord clone a b = ok (false, a) := by
          simp only [VersionVector.merge, la, lb, bind_ok, none', ↓reduceIte, ite_eq_right lone']
        refine ⟨fun _ => ⟨_, _, run⟩, fun changed r hr => ?_⟩
        rw [run, ok.injEq, Prod.mk.injEq] at hr
        obtain ⟨rfl, rfl⟩ := hr
        exact ⟨va, by simp, by simp [mergeVersions, none, lone]⟩

private theorem empty_iff (v : VersionVector N) : (nodes v).card = 0 ↔ ∀ n, at_ v n = ⊥ := by
  rw [Finset.card_eq_zero, Finset.eq_empty_iff_forall_notMem]
  simp [mem_nodes]

/- A vector merged with itself stays as it is. -/
theorem version_vector_merge_idempotent (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a : VersionVector N) (va : Valid a) : VersionVector.merge ord clone a a = ok (false, a) := by
  obtain ⟨total, facts⟩ := version_vector_merge_refines ord clone lawful copies a a va va
  obtain ⟨changed, r, h⟩ := total (by rw [Finset.union_self, nodes_card a va]; exact a.versions.entries.property)
  obtain ⟨vr, flag, view⟩ := facts changed r h
  have same : r = a := version_vector_ext r a vr va fun n => by
    rw [view]
    unfold mergeVersions
    have twice : added (at_ a) (at_ a) n = at_ a n := by
      rw [added_eq]
      split_ifs with gone
      · simp [gone.1]
      · exact max_self _
    split_ifs <;> first | exact twice | exact max_self _ | rfl
  have quiet : changed = false := by
    cases changed with
    | false => rfl
    | true => exact absurd same (flag.1 rfl)
  rw [h, same, quiet]

omit [LinearOrder N] in
/- Two updates in both directions agree unless one vector has a node alone, with a version not above 0. -/
private theorem added_comm_iff (c1 c2 : N → WithBot I64) :
    added c1 c2 = added c2 c1 ↔ ¬ ∃ n, Lone c1 c2 n ∨ Lone c2 c1 n := by
  have zero : ∀ x : WithBot I64, x ≠ ⊥ →
      (x ≤ ((version.Version.ZERO : I64) : WithBot I64) ↔ (orZero x).val ≤ 0) := by
    intro x h
    cases x with
    | bot => exact absurd rfl h
    | coe t => simp [orZero, version.Version.ZERO]
  constructor
  · rintro same ⟨n, ⟨held, missing, low⟩ | ⟨held, missing, low⟩⟩
    · have := congrFun same n
      rw [added_eq, added_eq] at this
      simp [missing, held, (zero _ held).2 low] at this
    · have := congrFun same n
      rw [added_eq, added_eq] at this
      simp [missing, held, (zero _ held).2 low] at this
      exact held this.symm
  · intro none
    push Not at none
    funext n
    obtain ⟨n1, n2⟩ := none n
    rw [added_eq, added_eq]
    have k1 : ¬ (c1 n = ⊥ ∧ c2 n ≤ ((version.Version.ZERO : I64) : WithBot I64)) ∨ c2 n = ⊥ := by
      by_cases e : c2 n = ⊥
      · exact .inr e
      · exact .inl fun h => n2 ⟨e, h.1, (zero _ e).1 h.2⟩
    have k2 : ¬ (c2 n = ⊥ ∧ c1 n ≤ ((version.Version.ZERO : I64) : WithBot I64)) ∨ c1 n = ⊥ := by
      by_cases e : c1 n = ⊥
      · exact .inr e
      · exact .inl fun h => n1 ⟨e, h.1, (zero _ e).1 h.2⟩
    have l : (if c1 n = ⊥ ∧ c2 n ≤ ((version.Version.ZERO : I64) : WithBot I64) then ⊥ else c2 n) = c2 n := by
      rcases k1 with k | k
      · exact ite_eq_right k
      · simp [k]
    have r : (if c2 n = ⊥ ∧ c1 n ≤ ((version.Version.ZERO : I64) : WithBot I64) then ⊥ else c1 n) = c1 n := by
      rcases k2 with k | k
      · exact ite_eq_right k
      · simp [k]
    rw [l, r, max_comm]

/- Exactly when the order of two vectors does not matter. Pekko drops a version of 0 or less that only one
of two larger vectors has, and only on the side that is merged into the other (`VersionVector.scala:376-387`).
A vector with one such node loses it to an empty one (`:312-317`), which itself takes it over (`:372`). -/
theorem version_vector_merge_commutative_iff (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a b : VersionVector N) (va : Valid a) (vb : Valid b) (fits : (nodes a ∪ nodes b).card ≤ Usize.max) :
    (∃ x y r, VersionVector.merge ord clone a b = ok (x, r) ∧ VersionVector.merge ord clone b a = ok (y, r)) ↔
      ¬ (((nodes a).card > 1 ∧ (nodes b).card > 1 ∨ (nodes a).card = 1 ∧ (nodes b).card = 0 ∨
          (nodes a).card = 0 ∧ (nodes b).card = 1) ∧
        ∃ n, Lone (at_ a) (at_ b) n ∨ Lone (at_ b) (at_ a) n) := by
  obtain ⟨t1, f1⟩ := version_vector_merge_refines ord clone lawful copies a b va vb
  obtain ⟨t2, f2⟩ := version_vector_merge_refines ord clone lawful copies b a vb va
  obtain ⟨x, r1, h1⟩ := t1 fits
  obtain ⟨y, r2, h2⟩ := t2 (by rwa [Finset.union_comm])
  obtain ⟨v1, -, w1⟩ := f1 x r1 h1
  obtain ⟨v2, -, w2⟩ := f2 y r2 h2
  have reads : (∃ x y r, VersionVector.merge ord clone a b = ok (x, r) ∧
      VersionVector.merge ord clone b a = ok (y, r)) ↔ at_ r1 = at_ r2 := by
    constructor
    · rintro ⟨_, _, r, g1, g2⟩
      rw [h1, ok.injEq, Prod.mk.injEq] at g1
      rw [h2, ok.injEq, Prod.mk.injEq] at g2
      rw [g1.2, g2.2]
    · intro same
      have := version_vector_ext r1 r2 v1 v2 fun n => congrFun same n
      exact ⟨x, y, r1, h1, by rw [h2, this]⟩
  rw [reads, w1, w2]
  -- Both orders are updates of one vector with the other
  have updates : ∀ {m1 m2 : N → WithBot I64} {P : Prop}, P → m1 = added (at_ b) (at_ a) →
      m2 = added (at_ a) (at_ b) →
      (m1 = m2 ↔ ¬ (P ∧ ∃ n, Lone (at_ a) (at_ b) n ∨ Lone (at_ b) (at_ a) n)) := by
    intro m1 m2 P holds e1 e2
    rw [e1, e2, eq_comm, added_comm_iff]
    exact ⟨fun no h => no h.2, fun no h => no ⟨holds, h⟩⟩
  by_cases many : (nodes a).card > 1 ∧ (nodes b).card > 1
  · have a0 : ¬ (nodes a).card = 0 := by scalar_tac
    have b0 : ¬ (nodes b).card = 0 := by scalar_tac
    exact updates (.inl many) (by simp only [mergeVersions, a0, b0, many.2, ↓reduceIte])
      (by simp only [mergeVersions, a0, b0, many.1, ↓reduceIte])
  by_cases left : (nodes a).card = 1 ∧ (nodes b).card = 0
  · exact updates (.inr (.inl left)) (by simp [mergeVersions, left.1, left.2])
      (by funext n; simp [mergeVersions, left.1, left.2, added, (empty_iff b).1 left.2 n])
  by_cases right : (nodes a).card = 0 ∧ (nodes b).card = 1
  · exact updates (.inr (.inr right))
      (by funext n; simp [mergeVersions, right.1, right.2, added, (empty_iff a).1 right.1 n])
      (by simp [mergeVersions, right.1, right.2])
  · refine iff_of_true ?_ fun h => h.1.elim many fun h => h.elim left right
    unfold mergeVersions
    by_cases a0 : (nodes a).card = 0 <;> by_cases b0 : (nodes b).card = 0
    · funext n; simp [a0, b0, (empty_iff a).1 a0 n, (empty_iff b).1 b0 n]
    · simp [a0, b0, show ¬ (nodes b).card = 1 from fun h => right ⟨a0, h⟩]
    · simp [a0, b0, show ¬ (nodes a).card = 1 from fun h => left ⟨h, b0⟩]
    · by_cases a1 : (nodes a).card > 1
      · have b1 : ¬ (nodes b).card > 1 := fun h => many ⟨a1, h⟩
        simp [a0, b0, a1, b1]
      · by_cases b1 : (nodes b).card > 1
        · simp [a0, b0, a1, b1]
        · funext n; simp [a0, b0, a1, b1, max_comm]

/- With versions from a counter a merge is the higher version of every node, the least vector above both. -/
theorem version_vector_merge_counted (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a b r : VersionVector N) (changed : Bool) (va : Valid a) (vb : Valid b) (ca : Counted (at_ a))
    (cb : Counted (at_ b)) (h : VersionVector.merge ord clone a b = ok (changed, r)) :
    Valid r ∧ Counted (at_ r) ∧ (∀ n, at_ r n = max (at_ a n) (at_ b n)) ∧ nodes r = nodes a ∪ nodes b := by
  obtain ⟨vr, -, view⟩ := (version_vector_merge_refines ord clone lawful copies a b va vb).2 changed r h
  have update : ∀ c1 c2 : N → WithBot I64, Counted c2 → ∀ n, added c1 c2 n = max (c2 n) (c1 n) := by
    intro c1 c2 counted n
    rw [added_eq]
    cases e : c2 n with
    | bot => simp
    | coe t =>
      have := counted n t e
      have high : ¬ t ≤ version.Version.ZERO := by simp [version.Version.ZERO]; scalar_tac
      simp [high]
  have all : ∀ n, at_ r n = max (at_ a n) (at_ b n) := by
    intro n
    rw [view]
    unfold mergeVersions
    split_ifs with b0 one a0 b1 a1
    · rw [update _ _ ca]
    · simp [(empty_iff b).1 b0 n]
    · simp [(empty_iff a).1 a0 n]
    · rw [update _ _ ca]
    · rw [update _ _ cb, max_comm]
    · rfl
  refine ⟨vr, ?_, all, ?_⟩
  · intro n t e
    rw [all] at e
    rcases max_choice (at_ a n) (at_ b n) with m | m
    · exact ca n t (m.symm.trans e)
    · exact cb n t (m.symm.trans e)
  · ext n; simp only [Finset.mem_union, mem_nodes, all, ne_eq, max_eq_bot]; tauto

theorem version_vector_merge_commutative (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a b r : VersionVector N) (changed : Bool) (va : Valid a) (vb : Valid b) (ca : Counted (at_ a))
    (cb : Counted (at_ b)) (h : VersionVector.merge ord clone a b = ok (changed, r)) :
    ∃ changed', VersionVector.merge ord clone b a = ok (changed', r) := by
  obtain ⟨vr, -, view, all⟩ := version_vector_merge_counted ord clone lawful copies a b r changed va vb ca cb h
  obtain ⟨y, r', h'⟩ := (version_vector_merge_refines ord clone lawful copies b a vb va).1
    (by rw [Finset.union_comm, ← all, nodes_card r vr]; exact r.versions.entries.property)
  obtain ⟨vr', -, view', -⟩ := version_vector_merge_counted ord clone lawful copies b a r' y vb va cb ca h'
  have same : r' = r := version_vector_ext r' r vr' vr fun n => by rw [view, view', max_comm]
  exact ⟨y, by rw [h', same]⟩

theorem version_vector_merge_associative (lawful : LawfulOrd ord) (copies : LawfulClone clone)
    (a b c ab r : VersionVector N) (x y : Bool) (va : Valid a) (vb : Valid b) (vc : Valid c)
    (ca : Counted (at_ a)) (cb : Counted (at_ b)) (cc : Counted (at_ c))
    (h1 : VersionVector.merge ord clone a b = ok (x, ab))
    (h2 : VersionVector.merge ord clone ab c = ok (y, r)) :
    ∃ z w bc, VersionVector.merge ord clone b c = ok (z, bc) ∧
      VersionVector.merge ord clone a bc = ok (w, r) := by
  obtain ⟨v1, c1, m1, k1⟩ := version_vector_merge_counted ord clone lawful copies a b ab x va vb ca cb h1
  obtain ⟨vr, -, m2, k2⟩ := version_vector_merge_counted ord clone lawful copies ab c r y v1 vc c1 cc h2
  have fits : (nodes a ∪ (nodes b ∪ nodes c)).card ≤ Usize.max := by
    rw [← Finset.union_assoc, ← k1, ← k2, nodes_card r vr]; exact r.versions.entries.property
  obtain ⟨z, bc, h3⟩ := (version_vector_merge_refines ord clone lawful copies b c vb vc).1
    (le_trans (Finset.card_le_card Finset.subset_union_right) fits)
  obtain ⟨v3, c3, m3, k3⟩ := version_vector_merge_counted ord clone lawful copies b c bc z vb vc cb cc h3
  obtain ⟨w, r', h4⟩ := (version_vector_merge_refines ord clone lawful copies a bc va v3).1 (by rw [k3]; exact fits)
  obtain ⟨v4, -, m4, -⟩ := version_vector_merge_counted ord clone lawful copies a bc r' w va v3 ca c3 h4
  have same : r' = r := version_vector_ext r' r v4 vr fun n => by rw [m4, m3, m2, m1, max_assoc]
  exact ⟨z, w, bc, h3, by rw [h4, same]⟩

/- Without that condition the grouping matters in Pekko too: node 0 with version 0 survives a merge into a
vector of one node, and is dropped by a merge into a vector of two. -/
theorem version_vector_merge_zero_grouping :
    ∃ a b c : Nat → WithBot I64,
      mergeVersions 2 1 (mergeVersions 1 1 a b) c ≠ mergeVersions 1 2 a (mergeVersions 1 1 b c) := by
  refine ⟨fun n => if n = 0 then (0#i64 : I64) else ⊥, fun n => if n = 1 then (1#i64 : I64) else ⊥,
    fun n => if n = 2 then (1#i64 : I64) else ⊥, fun same => ?_⟩
  have := congrFun same 0
  simp [mergeVersions, added, orZero] at this

/- `Version` and `VersionCounter` -/

/- `Timestamp.counter` (`VersionVector.scala:78-90`) starts at 1 and counts like `getAndIncrement`, so it
wraps after the highest `Long`. -/
theorem version_counter_counts :
    version_counter.VersionCounter.new = ok ⟨1#i64⟩ ∧
    ∀ c : version_counter.VersionCounter, ∃ next : I64,
      version_counter.VersionCounter.take c = ok (c.next, ⟨next⟩) ∧ next.val = wrap64 (c.next.val + 1) := by
  refine ⟨rfl, fun c => ⟨core.num.I64.wrapping_add c.next 1#i64, ?_, ?_⟩⟩
  · simp [version_counter.VersionCounter.take, version.Version.new, lift]
  · simp [core.num.I64.wrapping_add_val_eq, wrap64]

/- Until then every version is above 0 and above the ones before it. -/
theorem version_counter_rises (c : version_counter.VersionCounter) (positive : 0 < c.next.val)
    (room : c.next.val < I64.max) :
    ∃ next : I64, version_counter.VersionCounter.take c = ok (c.next, ⟨next⟩) ∧ next.val = c.next.val + 1 := by
  obtain ⟨next, h, v⟩ := version_counter_counts.2 c
  refine ⟨next, h, ?_⟩
  rw [v, wrap64, Int.bmod_def]
  split_ifs <;> scalar_tac

theorem version_new_get (value : I64) :
    (do let v ← version.Version.new value; version.Version.get v) = ok value := by
  simp [version.Version.new, version.Version.get]

end DistributedDataDomain.Proofs
