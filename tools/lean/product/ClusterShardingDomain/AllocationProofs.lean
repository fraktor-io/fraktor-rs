/- The comparison of regions, the time for a rebalance and the round of `LeastShardAllocationStrategy`
(`ClusterShardAllocationMixin.scala:41-97`, `LeastShardAllocationStrategy.scala:57-132`). -/
import ClusterShardingDomain.Basics

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_sharding_kernel_domain ClusterShardingDomain.Spec
open allocation.host_status allocation.suitability allocation.rebalance_member allocation.region_entry
open allocation.rebalance_round allocation.version_order allocation.insertion

theorem is_leaving_refines (s : HostStatus) : HostStatus.is_leaving s = ok (decide (s ∈ leaving)) := by
  cases s <;> rfl

theorem is_joining_refines (s : HostStatus) : HostStatus.is_joining s = ok (decide (s ∈ joining)) := by
  cases s <;> rfl

theorem blocks_rebalance_refines (m : RebalanceMember) :
    ∃ b, RebalanceMember.blocks_rebalance m = ok b ∧ (b = true ↔ blocks m) := by
  obtain ⟨s, d, u⟩ := m
  cases d <;> cases u <;> simp [RebalanceMember.blocks_rebalance, blocks, is_joining_refines]

theorem status_eq (a b : HostStatus) :
    HostStatus.Insts.CoreCmpPartialEqHostStatus.eq a b = ok (decide (a = b)) := by
  cases a <;> cases b <;>
    simp [HostStatus.Insts.CoreCmpPartialEqHostStatus.eq, HostStatus.read_discriminant]

/-- The comparison of two regions, for all statuses, versions and numbers of shards
(`ClusterShardAllocationMixin.scala:47-62`). -/
theorem compare_refines (s : Suitability) :
    Suitability.compare s =
      ok (suitability s.status s.other_status s.other_version s.shards.val s.other_shards.val) := by
  obtain ⟨a, b, v, x, y⟩ := s
  obtain ⟨n, hn, hne⟩ := of_spec (core.cmp.PartialEq.ne.trait_default.spec
    HostStatus.Insts.CoreCmpPartialEqHostStatus a b (by
      show WP.spec (HostStatus.Insts.CoreCmpPartialEqHostStatus.eq a b) _
      rw [status_eq]; simp))
  unfold Suitability.compare
  simp only [hn, bind_ok, is_leaving_refines]
  by_cases h : a = b
  · have hf : n = false := by simpa [h] using hne
    subst h
    cases v
    · simp [hf, suitability]
    · rcases Nat.lt_trichotomy x.val y.val with hlt | heq | hgt
      · have h1 : x < y := by scalar_tac
        simp [hf, suitability, h1, Nat.compare_eq_lt.mpr hlt]
      · have h1 : ¬ x < y := by scalar_tac
        have h2 : ¬ y < x := by scalar_tac
        simp [hf, suitability, h1, h2, heq]
      · have h1 : ¬ x < y := by scalar_tac
        have h2 : y < x := by scalar_tac
        simp [hf, suitability, h1, h2, Nat.compare_eq_gt.mpr hgt]
    · simp [hf, suitability]
  · have ht : n = true := by simpa [h] using hne
    simp only [ht, suitability, h, ne_eq, not_false_eq_true, ↓reduceIte]
    cases decide (a ∈ leaving) <;> cases decide (b ∈ leaving) <;> rfl

/-- The two directions of a comparison agree wherever the two directions of the version comparison do.
`region_order_half_range` has versions for which they do not. -/
theorem suitability_swap (x y : HostStatus) (v : Ordering) (m n : Nat) :
    (suitability x y v m n).swap = suitability y x v.swap n m := by
  unfold suitability
  by_cases h : x = y
  · subst h; cases v <;> simp [Nat.compare_swap]
  · have h' : ¬ y = x := fun e => h e.symm
    simp only [h, h', ne_eq, not_false_eq_true, ↓reduceIte]
    cases decide (x ∈ leaving) <;> cases decide (y ∈ leaving) <;> rfl

/-- The comparison is no order: with three regions of different statuses, "as good as" does not carry
over, because it looks at the numbers of shards only for equal statuses
(`ClusterShardAllocationMixin.scala:51-60`). -/
theorem suitability_not_transitive :
    suitability .Up .Joining .eq 2 0 = .eq ∧ suitability .Joining .Up .eq 0 1 = .eq ∧
      suitability .Up .Up .eq 2 1 = .gt := by
  refine ⟨rfl, rfl, rfl⟩

section generic

variable {R V L S : Type} {versions : VersionOrder V} {slices : core.convert.AsRef L (Slice S)}
  {order : V → V → Ordering} {view : L → Slice S}

/-- The order of two regions. The version of the second one is compared with the one of the first
(`ClusterShardAllocationMixin.scala:54`). -/
def regionOrder (order : V → V → Ordering) (view : L → Slice S) (a b : RegionEntry R V L) : Ordering :=
  suitability a.status b.status (order b.app_version a.app_version) (view a.shards).val.length
    (view b.shards).val.length

theorem compare_suitability_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (a b : RegionEntry R V L) :
    RegionEntry.compare_suitability versions slices a b = ok (regionOrder order view a b) := by
  unfold RegionEntry.compare_suitability RegionEntry.impl.shards
  simp only [hv, hs, bind_ok, compare_refines]
  simp [regionOrder]

/-- Two numbers of a version that are `2^31` apart are both less than the other one (`Version.scala:153-159`). -/
theorem number_order_half_range (x : BitVec 32) :
    numberOrder x (x + 2147483648#32) = .lt ∧ numberOrder (x + 2147483648#32) x = .lt := by
  have h1 : x - (x + 2147483648#32) = 2147483648#32 := by
    rw [BitVec.sub_eq_iff_eq_add, BitVec.add_comm x, ← BitVec.add_assoc,
      show 2147483648#32 + 2147483648#32 = 0#32 by decide, BitVec.zero_add]
  have h2 : x + 2147483648#32 - x = 2147483648#32 := by
    rw [BitVec.add_comm, BitVec.add_sub_cancel]
  unfold numberOrder
  rw [h1, h2]
  decide

/-- Of two regions with the same status and versions that are `2^31` apart, each is better than the other. So the
earlier one keeps its place in the search (`ClusterShardAllocationMixin.scala:52-54`,
`AbstractLeastShardAllocationStrategy.scala:80-84`). -/
theorem region_order_half_range (view : L → Slice S) (a b : RegionEntry R (BitVec 32) L)
    (hs : a.status = b.status) (hv : b.app_version = a.app_version + 2147483648#32) :
    regionOrder numberOrder view a b = .lt ∧ regionOrder numberOrder view b a = .lt ∧
      least (regionOrder numberOrder view) [a, b] = some a ∧
      least (regionOrder numberOrder view) [b, a] = some b := by
  obtain ⟨h1, h2⟩ := number_order_half_range a.app_version
  have hab : regionOrder numberOrder view a b = .lt := by simp [regionOrder, suitability, hs, hv, h2]
  have hba : regionOrder numberOrder view b a = .lt := by simp [regionOrder, suitability, hs, hv, h1]
  simp [hab, hba, least, better]

theorem most_suitable_loop_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) (best i : Usize)
    (b : RegionEntry R V L) (hb : entries.val[best.val]? = some b) :
    ∃ r, RegionEntry.most_suitable_loop versions slices entries best i = ok r ∧
      entries.val[r.val]? = some ((entries.val.drop i.val).foldl (better (regionOrder order view)) b) := by
  rw [RegionEntry.most_suitable_loop]
  by_cases hc : i < Slice.len entries
  · have hi : i.val < entries.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    simp only [hc, ↓reduceIte, index_some entries best b hb, index_at entries i hi, bind_ok,
      compare_suitability_refines hv hs, hj]
    rw [drop_cons _ _ hi, List.foldl_cons, ← hjv]
    cases ho : regionOrder order view b entries.val[i.val]
    · obtain ⟨r, hr, hx⟩ := most_suitable_loop_refines hv hs entries best j b hb
      exact ⟨r, by simp [hr], by simpa [better, ho] using hx⟩
    · obtain ⟨r, hr, hx⟩ := most_suitable_loop_refines hv hs entries best j b hb
      exact ⟨r, by simp [hr], by simpa [better, ho] using hx⟩
    · obtain ⟨r, hr, hx⟩ := most_suitable_loop_refines hv hs entries i j entries.val[i.val] (by simp [hi])
      exact ⟨r, by simp [hr], by simpa [better, ho] using hx⟩
  · have hi : ¬ i.val < entries.val.length := by scalar_tac
    refine ⟨best, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simpa using hb
termination_by entries.val.length - i.val
decreasing_by all_goals scalar_tac

/-- The selected region is the first of the least ones, and there is one exactly when there is a region
(`AbstractLeastShardAllocationStrategy.scala:80-84`). -/
theorem most_suitable_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) :
    RegionEntry.most_suitable versions slices entries = ok (least (regionOrder order view) entries.val) := by
  unfold RegionEntry.most_suitable
  rcases hl : entries.val with _ | ⟨a, l⟩
  · simp [core.slice.Slice.is_empty, hl, least]
  · obtain ⟨r, hr, hx⟩ := most_suitable_loop_refines hv hs entries 0#usize 1#usize a (by simp [hl])
    simp only [core.slice.Slice.is_empty, Slice.length, hl, bind_ok, hr]
    simp [index_some entries r _ hx, hl, least]

theorem is_blocked_loop_refines (members : Slice RebalanceMember) (i : Usize) :
    ∃ b, is_blocked_loop members i = ok b ∧ (b = true ↔ ∃ m ∈ members.val.drop i.val, blocks m) := by
  rw [is_blocked_loop]
  by_cases hc : i < Slice.len members
  · have hi : i.val < members.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨b, hb, hbi⟩ := blocks_rebalance_refines members.val[i.val]
    simp only [hc, ↓reduceIte, index_at members i hi, bind_ok, hb, hj]
    rw [drop_cons _ _ hi, ← hjv]
    cases b
    · obtain ⟨r, hr, hx⟩ := is_blocked_loop_refines members j
      have hn : ¬ blocks members.val[i.val] := fun h => by simpa using hbi.mpr h
      exact ⟨r, by simp [hr], by rw [hx]; simp [hn]⟩
    · exact ⟨true, by simp, by simp [hbi.mp rfl]⟩
  · have hi : ¬ i.val < members.val.length := by scalar_tac
    refine ⟨false, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simp
termination_by members.val.length - i.val
decreasing_by scalar_tac

theorem run_one_version_loop_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (entries : Slice (RegionEntry R V L)) (first : RegionEntry R V L) (hf : entries.val[0]? = some first)
    (i : Usize) :
    ∃ b, RegionEntry.run_one_version_loop versions entries i = ok b ∧
      (b = true ↔ ∀ e ∈ entries.val.drop i.val, order e.app_version first.app_version = .eq) := by
  rw [RegionEntry.run_one_version_loop]
  by_cases hc : i < Slice.len entries
  · have hi : i.val < entries.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    simp only [hc, ↓reduceIte, index_at entries i hi, index_some entries 0#usize first (by simpa using hf), bind_ok, RegionEntry.runs_version_of, hv, hj]
    rw [drop_cons _ _ hi, ← hjv]
    cases ho : order entries.val[i.val].app_version first.app_version
    · exact ⟨false, by simp, by simp [ho]⟩
    · obtain ⟨r, hr, hx⟩ := run_one_version_loop_refines hv entries first hf j
      exact ⟨r, by simp [hr], by rw [hx]; simp [ho]⟩
    · exact ⟨false, by simp, by simp [ho]⟩
  · have hi : ¬ i.val < entries.val.length := by scalar_tac
    refine ⟨true, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simp
termination_by entries.val.length - i.val
decreasing_by scalar_tac

/-- The guard before every rebalance (`ClusterShardAllocationMixin.scala:77-97`). -/
theorem is_good_time_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (entries : Slice (RegionEntry R V L)) (members : Slice RebalanceMember) :
    ∃ b, RegionEntry.is_good_time_to_rebalance versions entries members = ok b ∧
      (b = true ↔ goodTime (entries.val.map (·.app_version)) order members.val) := by
  unfold RegionEntry.is_good_time_to_rebalance
  rcases hl : entries.val with _ | ⟨a, l⟩
  · exact ⟨false, by simp [core.slice.Slice.is_empty, hl], by simp [goodTime]⟩
  · obtain ⟨o, ho, hox⟩ := run_one_version_loop_refines hv entries a (by simp [hl]) 0#usize
    obtain ⟨b, hb, hbx⟩ := is_blocked_loop_refines members 0#usize
    have hne : ¬ entries.length = 0 := by simp [Slice.length, hl]
    simp only [core.slice.Slice.is_empty, hne, decide_false, bind_ok, RegionEntry.run_one_version,
      is_blocked, ho, hb]
    rw [hl] at hox
    cases o
    · refine ⟨false, by simp, ?_⟩
      simp only [Bool.false_eq_true, false_iff]
      rintro ⟨f, hf, hall, _⟩
      simp only [List.map_cons, List.head?_cons, Option.some.injEq] at hf
      subst hf
      have := hox.mpr (fun e he => hall _ (List.mem_map_of_mem (by simpa using he)))
      simp at this
    · refine ⟨!b, by simp, ?_⟩
      have hall := hox.mp rfl
      constructor
      · intro h
        refine ⟨a.app_version, by simp, ?_, fun m hm hbl => ?_⟩
        · intro v hv'
          obtain ⟨e, he, rfl⟩ := List.mem_map.mp hv'
          exact hall e (by simpa using he)
        · have := hbx.mpr ⟨m, by simpa using hm, hbl⟩
          simp [this] at h
      · rintro ⟨_, _, _, hn⟩
        cases b
        · rfl
        · obtain ⟨m, hm, hbl⟩ := hbx.mp rfl
          exact absurd hbl (hn m (by simpa using hm))

/-- There is no good time while two regions run different versions
(`ClusterShardAllocationMixin.scala:83-84`). -/
theorem no_good_time_in_rolling_update [Std.TransCmp order] (vs : List V) (members : List RebalanceMember)
    (a b : V) (ha : a ∈ vs) (hb : b ∈ vs) (hab : order a b ≠ .eq) : ¬ goodTime vs order members := by
  rintro ⟨f, _, hall, _⟩
  exact hab (Std.TransCmp.eq_trans (hall a ha) (Std.OrientedCmp.eq_symm (hall b hb)))

/-- There is no good time while a member of the data centre is unreachable or joining
(`ClusterShardAllocationMixin.scala:88-93`). -/
theorem no_good_time_while_blocked (vs : List V) (members : List RebalanceMember) (m : RebalanceMember)
    (hm : m ∈ members) (hd : m.same_data_center = true)
    (h : m.unreachable = true ∨ m.status = .Joining ∨ m.status = .WeaklyUp) : ¬ goodTime vs order members := by
  rintro ⟨_, _, _, hn⟩
  refine hn m hm ⟨hd, ?_⟩
  rcases h with h | h | h <;> simp [h, joining]

/-- A round moves at least one shard and otherwise the smaller of the two limits
(`LeastShardAllocationStrategy.scala:63-64`). -/
theorem limit_refines (round : RebalanceRound) :
    ∃ n, RebalanceRound.limit round = ok n ∧ n.val = Spec.limit round := by
  unfold RebalanceRound.limit Spec.limit
  by_cases h : round.relative_share < round.absolute_limit
  · by_cases h1 : round.relative_share < 1#usize
    · exact ⟨1#usize, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
    · exact ⟨round.relative_share, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
  · by_cases h1 : round.absolute_limit < 1#usize
    · exact ⟨1#usize, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
    · exact ⟨round.absolute_limit, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩

theorem insert_loop0_refines (order : Slice Usize) (place : Usize) (next : alloc.vec.Vec Usize) (p : Usize)
    (hp : place.val ≤ order.val.length) (hle : p.val ≤ place.val) (hn : next.val = order.val.take p.val) :
    ∃ r q, insert_at_loop0 order place next p = ok (r, q) ∧ r.val = order.val.take place.val ∧
      q.val = place.val := by
  rw [insert_at_loop0]
  by_cases hi : p.val < place.val
  · have hc : p < Slice.len order := by scalar_tac
    have hc' : p < place := by scalar_tac
    have hl : p.val < order.val.length := Nat.lt_of_lt_of_le hi hp
    obtain ⟨j, hj, hjv⟩ := add_one (i := p) (by scalar_tac)
    obtain ⟨w, hw, hwv⟩ := push_ok next order.val[p.val] (by
      rw [hn, List.length_take]; scalar_tac)
    obtain ⟨r, q, hr, hx⟩ := insert_loop0_refines order place w j hp (by scalar_tac) (by
      rw [hwv, hn, take_snoc _ _ hl, hjv])
    exact ⟨r, q, by simp [hc, hc', index_at order p hl, hw, hj, hr], hx⟩
  · have hc' : ¬ p < place := by scalar_tac
    have he : p.val = place.val := by scalar_tac
    exact ⟨next, p, by simp [hc'], by rw [hn, he], he⟩
termination_by place.val - p.val
decreasing_by scalar_tac

theorem insert_loop1_refines (order : Slice Usize) (next : alloc.vec.Vec Usize) (p : Usize)
    (hcap : next.val.length + (order.val.length - p.val) ≤ Usize.max) :
    ∃ r, insert_at_loop1 order next p = ok r ∧ r.val = next.val ++ order.val.drop p.val := by
  rw [insert_at_loop1]
  by_cases hc : p < Slice.len order
  · have hi : p.val < order.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := p) (by scalar_tac)
    obtain ⟨w, hw, hwv⟩ := push_ok next order.val[p.val] (by scalar_tac)
    obtain ⟨r, hr, hx⟩ := insert_loop1_refines order w j (by
      rw [hwv, List.length_append, List.length_singleton]; scalar_tac)
    refine ⟨r, by simp [hc, index_at order p hi, hw, hj, hr], ?_⟩
    rw [hx, hwv, drop_cons _ _ hi, hjv]
    simp
  · have hi : ¬ p.val < order.val.length := by scalar_tac
    refine ⟨next, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simp
termination_by order.val.length - p.val
decreasing_by scalar_tac

theorem insert_at_refines (order : Slice Usize) (place index : Usize) (hp : place.val ≤ order.val.length)
    (hcap : order.val.length < Usize.max) :
    ∃ r, insert_at order place index = ok r ∧
      r.val = order.val.take place.val ++ index :: order.val.drop place.val := by
  unfold insert_at
  obtain ⟨a, q, ha, hav, hqv⟩ := insert_loop0_refines order place (alloc.vec.Vec.new Usize) 0#usize hp
    (by scalar_tac) (by simp)
  have hlen : a.val.length = place.val := by rw [hav, List.length_take]; exact Nat.min_eq_left hp
  obtain ⟨w, hw, hwv⟩ := push_ok a index (by scalar_tac)
  obtain ⟨r, hr, hx⟩ := insert_loop1_refines order w q (by
    rw [hwv, List.length_append, List.length_singleton]; scalar_tac)
  exact ⟨r, by simp [ha, hw, hr], by rw [hx, hwv, hav, hqv]; simp⟩

theorem insert_perm (order : List Usize) (place : Nat) (index : Usize) (n : Nat) (hi : index.val = n)
    (h : (order.map (·.val)).Perm (List.range n)) :
    ((order.take place ++ index :: order.drop place).map (·.val)).Perm (List.range (n + 1)) := by
  have h1 : (order.take place ++ index :: order.drop place).Perm (index :: order) := by
    have := List.perm_middle (a := index) (l₁ := order.take place) (l₂ := order.drop place)
    rwa [List.take_append_drop] at this
  refine (h1.map _).trans ?_
  rw [List.range_succ, List.map_cons, hi]
  exact (h.cons n).trans (List.perm_append_singleton n (List.range n)).symm

theorem place_in_loop_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) (sorted : Slice Usize)
    (index place : Usize) (hin : index.val < entries.val.length) (hp : place.val ≤ sorted.val.length)
    (hall : ∀ k ∈ sorted.val, k.val < entries.val.length) :
    ∃ r, RegionEntry.place_in_loop versions slices entries sorted index place = ok r ∧ r.val ≤ place.val := by
  rw [RegionEntry.place_in_loop]
  by_cases h0 : 0 < place.val
  · have hc : place > 0#usize := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := sub_one h0
    have hjl : j.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hjl)
    simp only [hc, ↓reduceIte, hj, bind_ok, index_at sorted j hjl,
      index_at entries _ hk, index_at entries index hin,
      compare_suitability_refines hv hs]
    obtain ⟨r, hr, hx⟩ := place_in_loop_refines hv hs entries sorted index j hin (by scalar_tac) hall
    cases regionOrder order view entries.val[(sorted.val[j.val]).val] entries.val[index.val]
    · exact ⟨place, by simp, Nat.le_refl _⟩
    · exact ⟨place, by simp, Nat.le_refl _⟩
    · exact ⟨r, by simp [hr], by scalar_tac⟩
  · have hc : ¬ place > 0#usize := by scalar_tac
    exact ⟨place, by simp [hc], Nat.le_refl _⟩
termination_by place.val
decreasing_by scalar_tac

theorem perm_length {order : List Usize} {n : Nat} (h : (order.map (·.val)).Perm (List.range n)) :
    order.length = n := by
  simpa using h.length_eq

theorem perm_bound {order : List Usize} {n : Nat} (h : (order.map (·.val)).Perm (List.range n)) :
    ∀ k ∈ order, k.val < n := by
  intro k hk
  exact List.mem_range.mp (h.mem_iff.mp (List.mem_map_of_mem hk))

theorem sorted_loop_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) (sorted : alloc.vec.Vec Usize)
    (i : Usize) (hi : i.val ≤ entries.val.length) (hp : (sorted.val.map (·.val)).Perm (List.range i.val)) :
    ∃ r, RegionEntry.sorted_loop versions slices entries sorted i = ok r ∧
      (r.val.map (·.val)).Perm (List.range entries.val.length) := by
  rw [RegionEntry.sorted_loop]
  by_cases hc : i < Slice.len entries
  · have hl : i.val < entries.val.length := by scalar_tac
    have hlen := perm_length hp
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨p, hpl, hpv⟩ := place_in_loop_refines hv hs entries (alloc.vec.Vec.deref sorted) i
      (Slice.len (alloc.vec.Vec.deref sorted)) hl (by simp) (by
        rw [deref_val]; intro k hk; exact Nat.lt_trans (perm_bound hp k hk) hl)
    obtain ⟨w, hw, hwv⟩ := insert_at_refines (alloc.vec.Vec.deref sorted) p i (by simpa using hpv) (by
      rw [deref_val]; scalar_tac)
    obtain ⟨r, hr, hx⟩ := sorted_loop_refines hv hs entries w j (by scalar_tac) (by
      rw [hwv, deref_val, hjv]; exact insert_perm _ _ _ _ rfl hp)
    exact ⟨r, by simp [hc, RegionEntry.place_in, hpl, hw, hj, hr], hx⟩
  · have hl : ¬ i.val < entries.val.length := by scalar_tac
    have he : i.val = entries.val.length := Nat.le_antisymm hi (Nat.le_of_not_lt hl)
    exact ⟨sorted, by simp [hc], he ▸ hp⟩
termination_by entries.val.length - i.val
decreasing_by scalar_tac

/-- The sorted order names every region once. -/
theorem sorted_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) :
    ∃ r, RegionEntry.sorted versions slices entries = ok r ∧
      (r.val.map (·.val)).Perm (List.range entries.val.length) :=
  sorted_loop_refines hv hs entries _ 0#usize (by simp) (by simp)

variable {clone : core.clone.Clone S}

theorem take_first_loop_refines (hcl : ∀ s, clone.clone s = ok s) (selected : alloc.vec.Vec S) (shards : Slice S)
    (count bound i : Usize) (hle : selected.val.length ≤ bound.val) :
    ∃ r, allocation.rebalance_round.take_first_loop clone selected shards count bound i = ok r ∧
      r.val.length ≤ bound.val ∧ ∀ x ∈ r.val, x ∈ selected.val ∨ x ∈ shards.val := by
  rw [allocation.rebalance_round.take_first_loop]
  by_cases h : i.val < count.val ∧ i.val < shards.val.length ∧ selected.val.length < bound.val
  · have c1 : i < count := by scalar_tac
    have c2 : i < Slice.len shards := by scalar_tac
    have c3 : alloc.vec.Vec.len selected < bound := by scalar_tac
    obtain ⟨h1, h2, h3⟩ := h
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨w, hw, hwv⟩ := push_ok selected shards.val[i.val] (by scalar_tac)
    obtain ⟨r, hr, hb, hx⟩ := take_first_loop_refines hcl w shards count bound j (by
      rw [hwv, List.length_append, List.length_singleton]; scalar_tac)
    refine ⟨r, by simp [c1, c2, c3, index_at shards i h2, hcl, hw, hj, hr], hb, fun x hm => ?_⟩
    rcases hx x hm with h | h
    · rw [hwv, List.mem_append, List.mem_singleton] at h
      rcases h with h | h
      · exact Or.inl h
      · exact Or.inr (h ▸ List.getElem_mem h2)
    · exact Or.inr h
  · refine ⟨selected, ?_, hle, fun x hm => Or.inl hm⟩
    by_cases c1 : i < count
    · by_cases c2 : i < Slice.len shards
      · have c3 : ¬ alloc.vec.Vec.len selected < bound := fun c => h ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩
        simp [c1, c2, c3]
      · simp [c1, c2]
    · simp [c1]
termination_by shards.val.length - i.val
decreasing_by scalar_tac

theorem count_shards_loop_total (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L))
    (count i : Usize) : ∃ r, RegionEntry.count_shards_loop slices entries count i = ok r := by
  rw [RegionEntry.count_shards_loop]
  by_cases hc : i < Slice.len entries
  · have hi : i.val < entries.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨r, hr⟩ := count_shards_loop_total hs entries
      (core.num.Usize.saturating_add count (Slice.len (view entries.val[i.val].shards))) j
    exact ⟨r, by simp [hc, index_at entries i hi, RegionEntry.impl.shards, hs, lift, hj, hr]⟩
  · have hi : ¬ i.val < entries.val.length := by scalar_tac
    exact ⟨count, by simp [hc]⟩
termination_by entries.val.length - i.val
decreasing_by scalar_tac

theorem missing_shards_loop_total (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L))
    (optimal missing i : Usize) : ∃ r, missing_shards_loop slices entries optimal missing i = ok r := by
  rw [missing_shards_loop]
  by_cases hc : i < Slice.len entries
  · have hi : i.val < entries.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨r, hr⟩ := missing_shards_loop_total hs entries optimal
      (core.num.Usize.saturating_add missing (core.num.Usize.saturating_sub
        (core.num.Usize.saturating_sub optimal 1#usize) (Slice.len (view entries.val[i.val].shards)))) j
    exact ⟨r, by simp [hc, index_at entries i hi, RegionEntry.impl.shards, hs, lift, hj, hr]⟩
  · have hi : ¬ i.val < entries.val.length := by scalar_tac
    exact ⟨missing, by simp [hc]⟩
termination_by entries.val.length - i.val
decreasing_by scalar_tac

/-- Every shard belongs to one of the regions. -/
def FromRegions (view : L → Slice S) (entries : List (RegionEntry R V L)) (shards : List S) : Prop :=
  ∀ x ∈ shards, ∃ e ∈ entries, x ∈ (view e.shards).val

theorem excess_loop_refines (hs : ∀ l, slices.as_ref l = ok (view l)) (hcl : ∀ s, clone.clone s = ok s)
    (entries : Slice (RegionEntry R V L)) (sorted : Slice Usize)
    (hall : ∀ k ∈ sorted.val, k.val < entries.val.length) (optimal bound : Usize) (selected : alloc.vec.Vec S)
    (i : Usize) (hle : selected.val.length ≤ bound.val) (hf : FromRegions view entries.val selected.val) :
    ∃ r, RebalanceRound.excess_loop slices clone entries sorted optimal bound selected i = ok r ∧
      r.val.length ≤ bound.val ∧ FromRegions view entries.val r.val := by
  rw [RebalanceRound.excess_loop]
  by_cases hc : i < Slice.len sorted
  · have hi : i.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hi)
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨w, hw, hwl, hwm⟩ := take_first_loop_refines hcl selected
      (view (entries.val[(sorted.val[i.val]).val]).shards)
      (core.num.Usize.saturating_sub (Slice.len (view (entries.val[(sorted.val[i.val]).val]).shards)) optimal)
      bound 0#usize hle
    obtain ⟨r, hr, hx⟩ := excess_loop_refines hs hcl entries sorted hall optimal bound w j hwl (by
      intro x hx
      rcases hwm x hx with h | h
      · exact hf x h
      · exact ⟨_, List.getElem_mem hk, h⟩)
    exact ⟨r, by simp [hc, index_at sorted i hi, index_at entries _ hk, RegionEntry.impl.shards, hs, lift,
      take_first, hw, hj, hr], hx⟩
  · have hi : ¬ i.val < sorted.val.length := by scalar_tac
    exact ⟨selected, by simp [hc], hle, hf⟩
termination_by sorted.val.length - i.val
decreasing_by scalar_tac

theorem fill_up_loop_refines (hs : ∀ l, slices.as_ref l = ok (view l)) (hcl : ∀ s, clone.clone s = ok s)
    (entries : Slice (RegionEntry R V L)) (sorted : Slice Usize)
    (hall : ∀ k ∈ sorted.val, k.val < entries.val.length) (optimal bound : Usize) (selected : alloc.vec.Vec S)
    (i : Usize) (hle : selected.val.length ≤ bound.val) (hf : FromRegions view entries.val selected.val) :
    ∃ r, RebalanceRound.fill_up_loop slices clone entries sorted optimal bound selected i = ok r ∧
      r.val.length ≤ bound.val ∧ FromRegions view entries.val r.val := by
  rw [RebalanceRound.fill_up_loop]
  by_cases hc : i < Slice.len sorted
  · have hi : i.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hi)
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨n, hn⟩ : ∃ n : Usize, (if Slice.len (view (entries.val[(sorted.val[i.val]).val]).shards) ≥ optimal
        then ok 1#usize else ok 0#usize) = ok n := by split <;> exact ⟨_, rfl⟩
    obtain ⟨w, hw, hwl, hwm⟩ := take_first_loop_refines hcl selected
      (view (entries.val[(sorted.val[i.val]).val]).shards) n bound 0#usize hle
    obtain ⟨r, hr, hx⟩ := fill_up_loop_refines hs hcl entries sorted hall optimal bound w j hwl (by
      intro x hx
      rcases hwm x hx with h | h
      · exact hf x h
      · exact ⟨_, List.getElem_mem hk, h⟩)
    refine ⟨r, ?_, hx⟩
    simp only [hc, ↓reduceIte, index_at sorted i hi, index_at entries _ hk, RegionEntry.impl.shards, hs, bind_ok, hn, take_first, hw, hj, hr]
  · have hi : ¬ i.val < sorted.val.length := by scalar_tac
    exact ⟨selected, by simp [hc], hle, hf⟩
termination_by sorted.val.length - i.val
decreasing_by scalar_tac

/-- A round selects at most `max(1, min(relative share, absolute limit))` shards, all of them from the
regions, and none while a rebalance runs or while it is no good time
(`LeastShardAllocationStrategy.scala:63-131`). -/
theorem select_bounded (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (hcl : ∀ s, clone.clone s = ok s) (round : RebalanceRound)
    (entries : Slice (RegionEntry R V L)) (members : Slice RebalanceMember) (inProgress : Slice S) :
    ∃ out, RebalanceRound.select versions slices clone round entries members inProgress = ok out ∧
      out.val.length ≤ Spec.limit round ∧ FromRegions view entries.val out.val ∧
      (out.val ≠ [] → inProgress.val = [] ∧ goodTime (entries.val.map (·.app_version)) order members.val) := by
  have hempty : ∀ p : Prop, (alloc.vec.Vec.new S).val.length ≤ Spec.limit round ∧
      FromRegions view entries.val (alloc.vec.Vec.new S).val ∧ ((alloc.vec.Vec.new S).val ≠ [] → p) := by
    intro p; exact ⟨by simp, by simp [FromRegions], by simp⟩
  unfold RebalanceRound.select
  by_cases hp : inProgress.val = []
  case neg =>
    exact ⟨_, by simp [core.slice.Slice.is_empty, Slice.length, hp], hempty _⟩
  obtain ⟨g, hg, hgi⟩ := is_good_time_refines hv entries members
  cases g
  case false => exact ⟨_, by simp [core.slice.Slice.is_empty, Slice.length, hp, hg], hempty _⟩
  have hgood := hgi.mp rfl
  have hne : 0 < entries.val.length := by
    obtain ⟨f, hf, _⟩ := hgood
    rcases hl : entries.val with _ | ⟨a, l⟩
    · simp [hl] at hf
    · simp
  obtain ⟨n, hn⟩ := count_shards_loop_total hs entries 0#usize 0#usize
  by_cases h0 : n = 0#usize
  · exact ⟨_, by simp [core.slice.Slice.is_empty, Slice.length, hp, hg, RegionEntry.count_shards, hn, h0], hempty _⟩
  have hlen : (Slice.len entries).val ≠ 0 := by scalar_tac
  obtain ⟨m, hm, hmv⟩ := of_spec (Usize.rem_spec n (y := Slice.len entries) hlen)
  obtain ⟨q, hq, hqv⟩ := of_spec (Usize.div_spec n (y := Slice.len entries) hlen)
  obtain ⟨c, hc, hcv⟩ : ∃ c : Usize, (if m > 0#usize then ok 1#usize else ok 0#usize) = ok c ∧
      c.val ≤ m.val := by
    by_cases h : m > 0#usize
    · exact ⟨1#usize, by simp [h], by scalar_tac⟩
    · exact ⟨0#usize, by simp [h], by simp⟩
  have hfit : q.val + c.val ≤ Usize.max := by
    have h1 : q.val ≤ (Slice.len entries).val * q.val := Nat.le_mul_of_pos_left _ (Nat.pos_of_ne_zero hlen)
    have h2 := Nat.div_add_mod n.val (Slice.len entries).val
    rw [← hqv, ← hmv] at h2
    have h3 : n.val ≤ Usize.max := by scalar_tac
    exact Nat.le_trans (Nat.add_le_add h1 hcv) (h2 ▸ h3)
  obtain ⟨optimal, ho, _⟩ := of_spec (Usize.add_spec (x := q) (y := c) hfit)
  obtain ⟨sorted, hsd, hperm⟩ := sorted_refines hv hs entries
  have hall : ∀ k ∈ (alloc.vec.Vec.deref sorted).val, k.val < entries.val.length := by
    rw [deref_val]; exact perm_bound hperm
  obtain ⟨b, hb, hbv⟩ := limit_refines round
  obtain ⟨x, hx, hxl, hxf⟩ := excess_loop_refines hs hcl entries _ hall optimal b (alloc.vec.Vec.new S) 0#usize
    (by simp) (by simp [FromRegions])
  obtain ⟨miss, hmiss⟩ := missing_shards_loop_total hs entries optimal 0#usize 0#usize
  obtain ⟨k, hk, hkv⟩ : ∃ k : Usize, (if miss < b then ok miss else ok b) = ok k ∧ k.val ≤ b.val := by
    by_cases h : miss < b
    · exact ⟨miss, by simp [h], by scalar_tac⟩
    · exact ⟨b, by simp [h], Nat.le_refl _⟩
  obtain ⟨y, hy, hyl, hyf⟩ := fill_up_loop_refines hs hcl entries _ hall optimal k (alloc.vec.Vec.new S) 0#usize
    (by simp) (by simp [FromRegions])
  have hrun : RebalanceRound.select versions slices clone round entries members inProgress =
      ok (if x.val = [] then y else x) := by
    unfold RebalanceRound.select
    simp only [core.slice.Slice.is_empty, Slice.length, hp, List.length_nil, decide_true, ↓reduceIte, bind_ok, hg, RegionEntry.count_shards, hn, h0, hm, hq, hc, ho, hsd, RebalanceRound.excess, hb,
      hx, alloc.vec.Vec.is_empty, alloc.vec.Vec.length]
    by_cases hxe : x.val = []
    · simp only [hxe, List.length_nil, decide_true, ↓reduceIte, RebalanceRound.fill_up, missing_shards, hmiss, hb,
        bind_ok, hk, hy]
    · simp [hxe]
  unfold RebalanceRound.select at hrun
  refine ⟨_, hrun, ?_, ?_, fun _ => ⟨hp, hgood⟩⟩
  · split
    · exact Nat.le_trans hyl (hbv ▸ hkv)
    · exact hbv ▸ hxl
  · split
    · exact hyf
    · exact hxf

end generic

end ClusterShardingDomain.Proofs
