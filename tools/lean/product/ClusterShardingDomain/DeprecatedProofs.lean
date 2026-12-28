/- The deprecated `LeastShardAllocationStrategy(rebalanceThreshold, maxSimultaneousRebalance)`
(`ShardCoordinator.scala:335-363`). -/
import ClusterShardingDomain.AllocationProofs

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_sharding_kernel_domain ClusterShardingDomain.Spec
open allocation.host_status allocation.rebalance_member allocation.region_entry
open allocation.version_order allocation.insertion allocation.deprecated_least_shard_allocation_strategy

/-- The number of shards of one round, for all numbers (`ShardCoordinator.scala:352-358`). -/
theorem count_refines (strategy : DeprecatedLeastShardAllocationStrategy) (most fewest inProgress : Usize) :
    ∃ n, DeprecatedLeastShardAllocationStrategy.count strategy most fewest inProgress = ok n ∧
      n.val = deprecatedCount strategy.rebalance_threshold.val strategy.max_simultaneous_rebalance.val
        most.val fewest.val inProgress.val := by
  unfold DeprecatedLeastShardAllocationStrategy.count deprecatedCount
  simp only [lift, bind_ok]
  have ha : (core.num.Usize.saturating_sub (core.num.Usize.saturating_sub most fewest)
      strategy.rebalance_threshold).val = most.val - fewest.val - strategy.rebalance_threshold.val := by
    rw [saturating_sub_val, saturating_sub_val]
  have hf := saturating_sub_val strategy.max_simultaneous_rebalance inProgress
  generalize core.num.Usize.saturating_sub (core.num.Usize.saturating_sub most fewest)
    strategy.rebalance_threshold = above at *
  generalize core.num.Usize.saturating_sub strategy.max_simultaneous_rebalance inProgress = free at *
  rw [← ha, ← hf]
  by_cases h : above < strategy.rebalance_threshold
  · by_cases h1 : above < free
    · exact ⟨above, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
    · exact ⟨free, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
  · by_cases h1 : strategy.rebalance_threshold < free
    · exact ⟨strategy.rebalance_threshold, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩
    · exact ⟨free, by simp only [h, h1, ↓reduceIte, bind_ok], by scalar_tac⟩

section generic

variable {R V L S : Type} [DecidableEq S] {versions : VersionOrder V} {slices : core.convert.AsRef L (Slice S)}
  {order : V → V → Ordering} {view : L → Slice S} {shardOrder : core.cmp.Ord S} {names : S → S → Ordering}
  {clone : core.clone.Clone S} {inst : core.cmp.PartialEq S S}

theorem count_movable_loop_total (hEq : LawfulEq inst) (shards inProgress : Slice S) (count i : Usize)
    (h : count.val ≤ i.val) : ∃ r, count_movable_loop inst shards inProgress count i = ok r := by
  rw [count_movable_loop]
  by_cases hc : i < Slice.len shards
  · have hi : i.val < shards.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨n, hn, hnv⟩ := add_one (i := count) (by scalar_tac)
    by_cases hm : shards.val[i.val] ∈ inProgress.val
    · obtain ⟨r, hr⟩ := count_movable_loop_total hEq shards inProgress count j (by scalar_tac)
      exact ⟨r, by simp [hc, index_at shards i hi, contains_eq hEq, hm, hj, hr]⟩
    · obtain ⟨r, hr⟩ := count_movable_loop_total hEq shards inProgress n j (by scalar_tac)
      exact ⟨r, by simp [hc, index_at shards i hi, contains_eq hEq, hm, hn, hj, hr]⟩
  · have hi : ¬ i.val < shards.val.length := by scalar_tac
    exact ⟨count, by simp [hc]⟩
termination_by shards.val.length - i.val
decreasing_by all_goals scalar_tac

theorem movable_loop_refines (hEq : LawfulEq inst) (hcl : ∀ s, clone.clone s = ok s) (shards inProgress : Slice S)
    (found : alloc.vec.Vec S) (i : Usize)
    (hcap : found.val.length + (shards.val.length - i.val) ≤ Usize.max) :
    ∃ r, movable_loop inst clone shards inProgress found i = ok r ∧
      r.val = found.val ++ (shards.val.drop i.val).filter (fun x => decide (x ∉ inProgress.val)) := by
  rw [movable_loop]
  by_cases hc : i < Slice.len shards
  · have hi : i.val < shards.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    rw [drop_cons _ _ hi, ← hjv]
    by_cases hm : shards.val[i.val] ∈ inProgress.val
    · obtain ⟨r, hr, hx⟩ := movable_loop_refines hEq hcl shards inProgress found j (by scalar_tac)
      exact ⟨r, by simp [hc, index_at shards i hi, contains_eq hEq, hm, hj, hr], by rw [hx]; simp [hm]⟩
    · obtain ⟨w, hw, hwv⟩ := push_ok found shards.val[i.val] (by scalar_tac)
      obtain ⟨r, hr, hx⟩ := movable_loop_refines hEq hcl shards inProgress w j (by
        rw [hwv, List.length_append, List.length_singleton]; scalar_tac)
      exact ⟨r, by simp [hc, index_at shards i hi, contains_eq hEq, hcl, hm, hw, hj, hr], by
        rw [hx, hwv]; simp [hm]⟩
  · have hi : ¬ i.val < shards.val.length := by scalar_tac
    refine ⟨found, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simp
termination_by shards.val.length - i.val
decreasing_by all_goals scalar_tac

theorem most_movable_loop_bound (hs : ∀ l, slices.as_ref l = ok (view l)) (hEq : LawfulEq inst)
    (entries : Slice (RegionEntry R V L)) (sorted : Slice Usize)
    (hall : ∀ k ∈ sorted.val, k.val < entries.val.length) (inProgress : Slice S) (place i : Usize)
    (hp : place.val < entries.val.length) :
    ∃ r, most_movable_loop slices inst entries sorted inProgress place i = ok r ∧ r.val < entries.val.length := by
  rw [most_movable_loop]
  by_cases hc : i < Slice.len sorted
  · have hi : i.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hi)
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨a, ha⟩ := count_movable_loop_total hEq (view (entries.val[(sorted.val[i.val]).val]).shards) inProgress
      0#usize 0#usize (Nat.le_refl _)
    obtain ⟨b, hb⟩ := count_movable_loop_total hEq (view (entries.val[place.val]).shards) inProgress
      0#usize 0#usize (Nat.le_refl _)
    simp only [hc, ↓reduceIte, index_at sorted i hi, index_at entries _ hk, index_at entries place hp,
      RegionEntry.impl.shards, hs, bind_ok, count_movable, ha, hb, hj]
    by_cases hab : a > b
    · obtain ⟨r, hr, hx⟩ := most_movable_loop_bound hs hEq entries sorted hall inProgress _ j hk
      exact ⟨r, by simp [hab, hr], hx⟩
    · obtain ⟨r, hr, hx⟩ := most_movable_loop_bound hs hEq entries sorted hall inProgress _ j hp
      exact ⟨r, by simp [hab, hr], hx⟩
  · have hi : ¬ i.val < sorted.val.length := by scalar_tac
    exact ⟨place, by simp [hc], hp⟩
termination_by sorted.val.length - i.val
decreasing_by all_goals scalar_tac

omit [DecidableEq S] in
theorem most_suitable_in_loop_bound (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L)) (sorted : Slice Usize)
    (hall : ∀ k ∈ sorted.val, k.val < entries.val.length) (best i : Usize) (hb : best.val < entries.val.length) :
    ∃ r, most_suitable_in_loop versions slices entries sorted best i = ok r ∧ r.val < entries.val.length := by
  rw [most_suitable_in_loop]
  by_cases hc : i < Slice.len sorted
  · have hi : i.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hi)
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    simp only [hc, ↓reduceIte, index_at sorted i hi, index_at entries _ hk, index_at entries best hb,
      bind_ok, compare_suitability_refines hv hs, hj]
    obtain ⟨r, hr, hx⟩ := most_suitable_in_loop_bound hv hs entries sorted hall _ j hk
    obtain ⟨t, ht, hy⟩ := most_suitable_in_loop_bound hv hs entries sorted hall _ j hb
    cases regionOrder order view entries.val[best.val] entries.val[(sorted.val[i.val]).val]
    · exact ⟨t, by simp [ht], hy⟩
    · exact ⟨t, by simp [ht], hy⟩
    · exact ⟨r, by simp [hr], hx⟩
  · have hi : ¬ i.val < sorted.val.length := by scalar_tac
    exact ⟨best, by simp [hc], hb⟩
termination_by sorted.val.length - i.val
decreasing_by all_goals scalar_tac

omit [DecidableEq S] in
theorem place_of_loop_refines (ho : ∀ a b, shardOrder.cmp a b = ok (names a b)) (shards : Slice S)
    (sorted : Slice Usize) (index place : Usize) (hin : index.val < shards.val.length)
    (hp : place.val ≤ sorted.val.length) (hall : ∀ k ∈ sorted.val, k.val < shards.val.length) :
    ∃ r, place_of_loop shardOrder shards sorted index place = ok r ∧ r.val ≤ place.val := by
  rw [place_of_loop]
  by_cases h0 : 0 < place.val
  · have hc : place > 0#usize := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := sub_one h0
    have hjl : j.val < sorted.val.length := by scalar_tac
    have hk := hall _ (List.getElem_mem hjl)
    simp only [hc, ↓reduceIte, hj, bind_ok, index_at sorted j hjl,
      index_at shards _ hk, index_at shards index hin, ho]
    obtain ⟨r, hr, hx⟩ := place_of_loop_refines ho shards sorted index j hin (by scalar_tac) hall
    cases names shards.val[(sorted.val[j.val]).val] shards.val[index.val]
    · exact ⟨place, by simp, Nat.le_refl _⟩
    · exact ⟨place, by simp, Nat.le_refl _⟩
    · exact ⟨r, by simp [hr], by scalar_tac⟩
  · have hc : ¬ place > 0#usize := by scalar_tac
    exact ⟨place, by simp [hc], Nat.le_refl _⟩
termination_by place.val
decreasing_by scalar_tac

omit [DecidableEq S] in
theorem sorted_shards_loop_refines (ho : ∀ a b, shardOrder.cmp a b = ok (names a b)) (shards : Slice S)
    (sorted : alloc.vec.Vec Usize) (i : Usize) (hi : i.val ≤ shards.val.length)
    (hp : (sorted.val.map (·.val)).Perm (List.range i.val)) :
    ∃ r, sorted_shards_loop shardOrder shards sorted i = ok r ∧
      (r.val.map (·.val)).Perm (List.range shards.val.length) := by
  rw [sorted_shards_loop]
  by_cases hc : i < Slice.len shards
  · have hl : i.val < shards.val.length := by scalar_tac
    have hlen := perm_length hp
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨p, hpl, hpv⟩ := place_of_loop_refines ho shards (alloc.vec.Vec.deref sorted) i
      (Slice.len (alloc.vec.Vec.deref sorted)) hl (by simp) (by
        rw [deref_val]; intro k hk; exact Nat.lt_trans (perm_bound hp k hk) hl)
    obtain ⟨w, hw, hwv⟩ := insert_at_refines (alloc.vec.Vec.deref sorted) p i (by simpa using hpv) (by
      rw [deref_val]; scalar_tac)
    obtain ⟨r, hr, hx⟩ := sorted_shards_loop_refines ho shards w j (by scalar_tac) (by
      rw [hwv, deref_val, hjv]; exact insert_perm _ _ _ _ rfl hp)
    exact ⟨r, by simp [hc, place_of, hpl, hw, hj, hr], hx⟩
  · have hl : ¬ i.val < shards.val.length := by scalar_tac
    have he : i.val = shards.val.length := Nat.le_antisymm hi (Nat.le_of_not_lt hl)
    exact ⟨sorted, by simp [hc], he ▸ hp⟩
termination_by shards.val.length - i.val
decreasing_by scalar_tac

omit [DecidableEq S] in
theorem take_first_in_order_refines (hcl : ∀ s, clone.clone s = ok s) (shards : Slice S) (sorted : Slice Usize)
    (hall : ∀ k ∈ sorted.val, k.val < shards.val.length) (count : Usize) (first : alloc.vec.Vec S) (i : Usize)
    (hl : first.val.length = i.val) (hle : i.val ≤ count.val) (hf : ∀ x ∈ first.val, x ∈ shards.val) :
    ∃ r, take_first_loop clone shards sorted count first i = ok r ∧ r.val.length ≤ count.val ∧
      ∀ x ∈ r.val, x ∈ shards.val := by
  rw [take_first_loop]
  by_cases h1 : i.val < count.val
  · have c1 : i < count := by scalar_tac
    by_cases c2 : i < Slice.len sorted
    · have h2 : i.val < sorted.val.length := by scalar_tac
      have hk := hall _ (List.getElem_mem h2)
      obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
      obtain ⟨w, hw, hwv⟩ := push_ok first shards.val[(sorted.val[i.val]).val] (by scalar_tac)
      obtain ⟨r, hr, hx⟩ := take_first_in_order_refines hcl shards sorted hall count w j (by
        rw [hwv, List.length_append, List.length_singleton]; scalar_tac) (by scalar_tac) (by
        intro x hx
        rw [hwv, List.mem_append, List.mem_singleton] at hx
        rcases hx with hx | rfl
        · exact hf x hx
        · exact List.getElem_mem hk)
      exact ⟨r, by simp [c1, c2, index_at sorted i h2, index_at shards _ hk, hcl, hw, hj, hr], hx⟩
    · exact ⟨first, by simp [c1, c2], by scalar_tac, hf⟩
  · have c1 : ¬ i < count := by scalar_tac
    exact ⟨first, by simp [c1], by scalar_tac, hf⟩
termination_by sorted.val.length - i.val
decreasing_by scalar_tac

/-- A round of the deprecated strategy never moves more than the threshold, never has more shards under
way than allowed, moves no shard twice and only shards of the regions, and moves none while it is no good
time (`ShardCoordinator.scala:339-362`). -/
theorem deprecated_rebalance_bounded (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (ho : ∀ a b, shardOrder.cmp a b = ok (names a b))
    (hEq : LawfulEq shardOrder.eqInst.partialEqInst) (hcl : ∀ s, clone.clone s = ok s)
    (strategy : DeprecatedLeastShardAllocationStrategy) (entries : Slice (RegionEntry R V L))
    (members : Slice RebalanceMember) (inProgress : Slice S) :
    ∃ out, DeprecatedLeastShardAllocationStrategy.rebalance versions slices shardOrder clone strategy entries
        members inProgress = ok out ∧
      out.val.length ≤ strategy.rebalance_threshold.val ∧
      out.val.length ≤ strategy.max_simultaneous_rebalance.val - inProgress.val.length ∧
      FromRegions view entries.val out.val ∧ (∀ x ∈ out.val, x ∉ inProgress.val) ∧
      (out.val ≠ [] → goodTime (entries.val.map (·.app_version)) order members.val) := by
  unfold DeprecatedLeastShardAllocationStrategy.rebalance
  by_cases hmax : Slice.len inProgress ≥ strategy.max_simultaneous_rebalance
  · exact ⟨alloc.vec.Vec.new S, by simp only [hmax, ↓reduceIte], by simp, by simp, by simp [FromRegions], by simp,
      by simp⟩
  obtain ⟨g, hg, hgi⟩ := is_good_time_refines hv entries members
  cases g
  case false =>
    exact ⟨alloc.vec.Vec.new S, by simp only [hmax, ↓reduceIte, hg, bind_ok, Bool.false_eq_true],
      by simp, by simp, by simp [FromRegions], by simp, by simp⟩
  have hgood := hgi.mp rfl
  have hne : 0 < entries.val.length := by
    obtain ⟨f, hf, _⟩ := hgood
    rcases hl : entries.val with _ | ⟨a, l⟩
    · simp [hl] at hf
    · simp
  obtain ⟨sorted, hsd, hperm⟩ := sorted_refines hv hs entries
  have hall : ∀ k ∈ (alloc.vec.Vec.deref sorted).val, k.val < entries.val.length := by
    rw [deref_val]; exact perm_bound hperm
  have hslen : 0 < (alloc.vec.Vec.deref sorted).val.length := by
    rw [deref_val, perm_length hperm]; exact hne
  have hsne : ¬ (alloc.vec.Vec.deref sorted).length = 0 := by
    simp only [Slice.length]; exact Nat.pos_iff_ne_zero.mp hslen
  have h0 : (0#usize).val < (alloc.vec.Vec.deref sorted).val.length := by simpa using hslen
  have hk0 := hall _ (List.getElem_mem h0)
  obtain ⟨l, hl, hlb⟩ := most_suitable_in_loop_bound hv hs entries _ hall _ 1#usize hk0
  obtain ⟨m, hm, hmb⟩ := most_movable_loop_bound hs hEq entries _ hall inProgress _ 1#usize hk0
  obtain ⟨mv, hmv, hmvv⟩ := movable_loop_refines hEq hcl (view (entries.val[m.val]).shards) inProgress
    (alloc.vec.Vec.new S) 0#usize (by simp)
  obtain ⟨n, hn, hnv⟩ := count_refines strategy (alloc.vec.Vec.len mv) (Slice.len (view (entries.val[l.val]).shards))
    (Slice.len inProgress)
  obtain ⟨so, hso, hsop⟩ := sorted_shards_loop_refines ho (alloc.vec.Vec.deref mv) (alloc.vec.Vec.new Usize) 0#usize
    (by simp) (by simp)
  have hsoall : ∀ k ∈ (alloc.vec.Vec.deref so).val, k.val < (alloc.vec.Vec.deref mv).val.length := by
    rw [deref_val so]; exact perm_bound hsop
  obtain ⟨out, hout, hol, hom⟩ := take_first_in_order_refines hcl (alloc.vec.Vec.deref mv) (alloc.vec.Vec.deref so)
    hsoall n (alloc.vec.Vec.new S) 0#usize (by simp) (by simp) (by simp)
  have hmem : ∀ x ∈ out.val, x ∈ (view (entries.val[m.val]).shards).val ∧ x ∉ inProgress.val := by
    intro x hx
    have := hom x hx
    rw [deref_val, hmvv] at this
    simpa using this
  refine ⟨out, ?_, ?_, ?_, fun x hx => ⟨_, List.getElem_mem hmb, (hmem x hx).1⟩, fun x hx => (hmem x hx).2,
    fun _ => hgood⟩
  · simp only [hmax, ↓reduceIte, hg, bind_ok, hsd, most_suitable_in, most_movable,
      core.slice.Slice.is_empty, hsne, decide_false, Bool.false_eq_true, index_at _ _ h0, hl, hm,
      index_at entries _ hlb, index_at entries _ hmb, RegionEntry.impl.shards, hs, movable, hmv, hn, sorted_shards,
      hso, take_first, hout]
    by_cases h0 : n = 0#usize
    · have hnil : out.val = [] := List.eq_nil_of_length_eq_zero (Nat.le_zero.mp (by simpa [h0] using hol))
      have hout : alloc.vec.Vec.new S = out := by
        apply alloc.vec.Vec.ext
        simp [hnil]
      simp only [h0, ↓reduceIte, hout]
    · simp only [h0, ↓reduceIte]
  · refine Nat.le_trans hol (hnv ▸ ?_)
    exact Nat.le_trans (Nat.min_le_left _ _) (Nat.min_le_right _ _)
  · refine Nat.le_trans hol (hnv ▸ ?_)
    have : (Slice.len inProgress).val = inProgress.val.length := by simp
    exact this ▸ Nat.min_le_right _ _

end generic

end ClusterShardingDomain.Proofs
