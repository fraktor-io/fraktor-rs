/- The state of the shard coordinator (`ShardCoordinator.scala:491-561`). -/
import ClusterShardingDomain.Basics

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_sharding_kernel_domain ClusterShardingDomain.Spec
open coordinator.coordinator_state coordinator.region_shards coordinator.coordinator_state_error
open coordinator.coordinator_domain_event

section lists

variable {T : Type} [DecidableEq T] {inst : core.cmp.PartialEq T T}

theorem remove_loop_refines (h : LawfulEq inst) (iter : alloc.vec.into_iter.IntoIter T)
    (elements : alloc.vec.Vec T) (removed : T)
    (hcap : elements.val.length + (rest iter).length ≤ Usize.max) :
    ∃ r, remove_loop inst iter elements removed = ok r ∧
      r.val = elements.val ++ (rest iter).filter (fun x => decide (x ≠ removed)) := by
  rw [remove_loop]
  rcases hl : rest iter with _ | ⟨a, l⟩
  · rw [next_nil iter hl]
    exact ⟨elements, by simp, by simp⟩
  · obtain ⟨it, hn, hit⟩ := next_cons iter a l hl
    have hlen : (rest iter).length = l.length + 1 := by simp [hl]
    by_cases ha : a = removed
    · obtain ⟨r, hr, hx⟩ := remove_loop_refines h it elements removed (by rw [hit]; scalar_tac)
      exact ⟨r, by simp [hn, h.ne, ha, hr], by rw [hx, hit]; simp [ha]⟩
    · obtain ⟨w, hw, hwv⟩ := push_ok elements a (by scalar_tac)
      obtain ⟨r, hr, hx⟩ := remove_loop_refines h it w removed (by
        rw [hit, hwv, List.length_append, List.length_singleton]; scalar_tac)
      exact ⟨r, by simp [hn, h.ne, ha, hw, hr], by rw [hx, hit, hwv]; simp [ha]⟩
termination_by (rest iter).length
decreasing_by all_goals (rw [hit]; scalar_tac)

theorem remove_refines (h : LawfulEq inst) (elements : alloc.vec.Vec T) (removed : T) :
    ∃ r, remove inst elements removed = ok r ∧ r.val = elements.val.filter (fun x => decide (x ≠ removed)) := by
  obtain ⟨it, hit, hv⟩ := into_iter_ok elements
  obtain ⟨r, hr, hx⟩ := remove_loop_refines h it (alloc.vec.Vec.new T) removed (by rw [hv]; simp)
  exact ⟨r, by simp [remove, hit, hr], by rw [hx, hv]; simp⟩

theorem add_missing_loop_refines (h : LawfulEq inst) (iter : alloc.vec.into_iter.IntoIter T)
    (elements : alloc.vec.Vec T)
    (hcap : elements.val.length + (rest iter).length ≤ Usize.max) :
    ∃ r, add_missing_loop inst iter elements = ok r ∧
      (∀ x, x ∈ r.val ↔ x ∈ elements.val ∨ x ∈ rest iter) ∧
      r.val.length ≤ elements.val.length + (rest iter).length := by
  rw [add_missing_loop]
  rcases hl : rest iter with _ | ⟨a, l⟩
  · rw [next_nil iter hl]
    exact ⟨elements, by simp, by simp, by simp⟩
  · obtain ⟨it, hn, hit⟩ := next_cons iter a l hl
    have hlen : (rest iter).length = l.length + 1 := by simp [hl]
    by_cases ha : a ∈ elements.val
    · obtain ⟨r, hr, hx, hb⟩ := add_missing_loop_refines h it elements (by rw [hit]; scalar_tac)
      refine ⟨r, by simp [hn, contains_eq h, deref_val, ha, hr], fun x => ?_, ?_⟩
      · rw [hx, hit, List.mem_cons]
        constructor
        · rintro (h | h)
          · exact Or.inl h
          · exact Or.inr (Or.inr h)
        · rintro (h | rfl | h)
          · exact Or.inl h
          · exact Or.inl ha
          · exact Or.inr h
      · rw [hit] at hb; simp only [List.length_cons]; scalar_tac
    · obtain ⟨w, hw, hwv⟩ := push_ok elements a (by scalar_tac)
      obtain ⟨r, hr, hx, hb⟩ := add_missing_loop_refines h it w (by
        rw [hit, hwv, List.length_append, List.length_singleton]; scalar_tac)
      refine ⟨r, by simp [hn, contains_eq h, deref_val, ha, hw, hr], fun x => ?_, ?_⟩
      · rw [hx, hit, hwv]; simp [or_assoc]
      · rw [hit, hwv, List.length_append, List.length_singleton] at hb
        simp only [List.length_cons]; scalar_tac
termination_by (rest iter).length
decreasing_by all_goals (rw [hit]; scalar_tac)

theorem set_split {α : Type} : ∀ (l : List α) (k : Nat) (a b : α), l[k]? = some a →
    ∃ l₁ l₂, l = l₁ ++ a :: l₂ ∧ l.set k b = l₁ ++ b :: l₂
  | [], k, a, b, h => by simp at h
  | c :: l, 0, a, b, h => ⟨[], l, by simpa using h, by simp⟩
  | c :: l, k + 1, a, b, h => by
    obtain ⟨l₁, l₂, h₁, h₂⟩ := set_split l k a b (by simpa using h)
    exact ⟨c :: l₁, l₂, by simp [← h₁], by simp [h₂]⟩

theorem member_le_sum {α : Type} (f : α → Nat) : ∀ (l : List α) (a : α), a ∈ l → f a ≤ (l.map f).sum
  | c :: l, a, h => by
    rw [List.map_cons, List.sum_cons]
    rcases List.mem_cons.mp h with rfl | h
    · exact Nat.le_add_right _ _
    · exact Nat.le_trans (member_le_sum f l a h) (Nat.le_add_left _ _)

end lists

variable {R S : Type} [DecidableEq R] [DecidableEq S] {eqR : core.cmp.PartialEq R R}
  {eqS : core.cmp.PartialEq S S}

omit [DecidableEq S] in
theorem region_index_loop_refines (hR : LawfulEq eqR) (s : CoordinatorState R S) (region : R) (i : Usize)
    (hi : i.val ≤ s.regions.val.length) :
    ∃ r, CoordinatorState.region_index_loop eqR s region i = ok r ∧ r.val ≤ s.regions.val.length ∧
      (r.val = s.regions.val.length → ∀ a ∈ s.regions.val.drop i.val, a.region ≠ region) ∧
      (r.val < s.regions.val.length → ∃ a, s.regions.val[r.val]? = some a ∧ a.region = region) := by
  rw [CoordinatorState.region_index_loop]
  by_cases hc : i < alloc.vec.Vec.len s.regions
  · have h : i.val < s.regions.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    have hget : s.regions.val[i.val]? = some s.regions.val[i.val] := by simp [h]
    by_cases ha : s.regions.val[i.val].region = region
    · refine ⟨i, by simp [hc, vec_index_some _ _ _ hget, hR.ne, ha], hi, fun he => ?_, fun _ => ⟨_, hget, ha⟩⟩
      exact absurd he (Nat.ne_of_lt h)
    · obtain ⟨r, hr, hle, hn, hy⟩ := region_index_loop_refines hR s region j (by scalar_tac)
      refine ⟨r, by simp [hc, vec_index_some _ _ _ hget, hR.ne, ha, hj, hr], hle, fun he => ?_, hy⟩
      rw [drop_cons _ _ h, ← hjv]
      intro a hm
      rcases List.mem_cons.mp hm with rfl | hm
      · exact ha
      · exact hn he a hm
  · have h : ¬ i.val < s.regions.val.length := by scalar_tac
    refine ⟨i, by simp [hc], hi, fun _ => ?_, fun hl => absurd hl h⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt h)]
    simp
termination_by s.regions.val.length - i.val
decreasing_by scalar_tac

omit [DecidableEq R] in
theorem home_index_loop_refines (hS : LawfulEq eqS) (s : CoordinatorState R S) (shard : S) (i : Usize)
    (hi : i.val ≤ s.regions.val.length) :
    ∃ r, CoordinatorState.home_index_loop eqS s shard i = ok r ∧ r.val ≤ s.regions.val.length ∧
      (r.val = s.regions.val.length → ∀ a ∈ s.regions.val.drop i.val, shard ∉ a.shards.val) ∧
      (r.val < s.regions.val.length → ∃ a, s.regions.val[r.val]? = some a ∧ shard ∈ a.shards.val) := by
  rw [CoordinatorState.home_index_loop]
  by_cases hc : i < alloc.vec.Vec.len s.regions
  · have h : i.val < s.regions.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    have hget : s.regions.val[i.val]? = some s.regions.val[i.val] := by simp [h]
    by_cases ha : shard ∈ s.regions.val[i.val].shards.val
    · refine ⟨i, by simp [hc, vec_index_some _ _ _ hget, contains_eq hS, deref_val, ha], hi, fun he => ?_,
        fun _ => ⟨_, hget, ha⟩⟩
      exact absurd he (Nat.ne_of_lt h)
    · obtain ⟨r, hr, hle, hn, hy⟩ := home_index_loop_refines hS s shard j (by scalar_tac)
      refine ⟨r, by simp [hc, vec_index_some _ _ _ hget, contains_eq hS, deref_val, ha, hj, hr], hle,
        fun he => ?_, hy⟩
      rw [drop_cons _ _ h, ← hjv]
      intro a hm
      rcases List.mem_cons.mp hm with rfl | hm
      · exact ha
      · exact hn he a hm
  · have h : ¬ i.val < s.regions.val.length := by scalar_tac
    refine ⟨i, by simp [hc], hi, fun _ => ?_, fun hl => absurd hl h⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt h)]
    simp
termination_by s.regions.val.length - i.val
decreasing_by scalar_tac

omit [DecidableEq R] in
/-- The home of a shard is a registered region that holds the shard, and there is none exactly when no
region holds it (`ShardCoordinator.scala:491-510`). -/
theorem shard_home_refines (hS : LawfulEq eqS) (s : CoordinatorState R S) (shard : S) :
    ∃ r, CoordinatorState.shard_home eqR eqS s shard = ok r ∧
      (∀ region, r = some region → ∃ a ∈ s.regions.val, a.region = region ∧ shard ∈ a.shards.val) ∧
      (r = none → ∀ a ∈ s.regions.val, shard ∉ a.shards.val) := by
  obtain ⟨i, hi, hle, hn, hy⟩ := home_index_loop_refines hS s shard 0#usize (by simp)
  unfold CoordinatorState.shard_home
  by_cases hc : i < alloc.vec.Vec.len s.regions
  · have h : i.val < s.regions.val.length := by scalar_tac
    obtain ⟨a, ha, hm⟩ := hy h
    refine ⟨some a.region, by simp [CoordinatorState.home_index, hi, h, vec_index_some _ _ _ ha], ?_, by simp⟩
    intro region he
    exact ⟨a, List.mem_of_getElem? ha, by simpa using he, hm⟩
  · have h : ¬ i.val < s.regions.val.length := by scalar_tac
    refine ⟨none, by simp [CoordinatorState.home_index, hi, h], by simp, fun _ => ?_⟩
    simpa using hn (Nat.le_antisymm hle (Nat.le_of_not_lt h))

omit [DecidableEq R] [DecidableEq S] in
/-- An event that its `require` accepts has its effect, and any other event leaves the state as it was.
Either way the state stays consistent. -/
def Outcome (s : CoordinatorState R S) (event : CoordinatorDomainEvent R S)
    (result : Result (core.result.Result Unit (CoordinatorStateError R S) × CoordinatorState R S)) : Prop :=
  ∃ r s', result = ok (r, s') ∧ Consistent s' ∧
    ((r = .Ok () ∧ Requires s event ∧ Effect s s' event) ∨ ((∃ e, r = .Err e) ∧ ¬ Requires s event ∧ s' = s))

omit [DecidableEq S] in
theorem register_outcome (hR : LawfulEq eqR) (s : CoordinatorState R S) (region : R) (hc : Consistent s)
    (hf : Fits s) : Outcome s (.ShardRegionRegistered region) (CoordinatorState.register eqR eqS s region) := by
  obtain ⟨i, hi, hle, hn, hy⟩ := region_index_loop_refines hR s region 0#usize (by simp)
  unfold CoordinatorState.register
  by_cases hl : i < alloc.vec.Vec.len s.regions
  · have h : i.val < s.regions.val.length := by scalar_tac
    obtain ⟨a, ha, hm⟩ := hy h
    refine ⟨.Err (.RegionAlreadyRegistered region), s, by
      simp only [CoordinatorState.region_index, hi, bind_ok, hl, ↓reduceIte], hc,
      Or.inr ⟨⟨_, rfl⟩, fun hr => hr a (List.mem_of_getElem? ha) hm, rfl⟩⟩
  · have h : ¬ i.val < s.regions.val.length := by scalar_tac
    have hnew : ∀ a ∈ s.regions.val, a.region ≠ region := by
      simpa using hn (Nat.le_antisymm hle (Nat.le_of_not_lt h))
    obtain ⟨w, hw, hwv⟩ := push_ok s.regions ⟨region, alloc.vec.Vec.new S⟩ hf.regions
    refine ⟨.Ok (), { s with regions := w }, by
      simp only [CoordinatorState.region_index, hi, bind_ok, hl, ↓reduceIte, hw], ?_,
      Or.inl ⟨rfl, hnew, ⟨_, hwv, rfl, by simp⟩⟩⟩
    constructor
    · simp only [hwv]
      exact List.pairwise_append.mpr ⟨hc.regionsUnique, by simp, by
        intro a ha b hb; rw [List.mem_singleton] at hb; subst hb; exact hnew a ha⟩
    · simp only [hwv]
      exact List.pairwise_append.mpr ⟨hc.homesUnique, by simp, by
        intro a ha b hb; rw [List.mem_singleton] at hb; subst hb; simp⟩
    · intro x hx a ha
      simp only [hwv, List.mem_append, List.mem_singleton] at ha
      rcases ha with ha | rfl
      · exact hc.homeless x hx a ha
      · simp
    · exact hc.forgotten

omit [DecidableEq S] in
theorem register_proxy_outcome (hR : LawfulEq eqR) (s : CoordinatorState R S) (proxy : R) (hc : Consistent s)
    (hf : Fits s) :
    Outcome s (.ShardRegionProxyRegistered proxy) (CoordinatorState.register_proxy eqR eqS s proxy) := by
  unfold CoordinatorState.register_proxy
  by_cases h : proxy ∈ s.region_proxies.val
  · exact ⟨.Err (.RegionProxyAlreadyRegistered proxy), s, by
      simp only [contains_eq hR, deref_val, h, decide_true, bind_ok, ↓reduceIte], hc,
      Or.inr ⟨⟨_, rfl⟩, fun hr => hr h, rfl⟩⟩
  · obtain ⟨w, hw, hwv⟩ := push_ok s.region_proxies proxy hf.proxies
    exact ⟨.Ok (), { s with region_proxies := w }, by simp [contains_eq hR, deref_val, h, hw],
      ⟨hc.regionsUnique, hc.homesUnique, hc.homeless, hc.forgotten⟩, Or.inl ⟨rfl, h, hwv⟩⟩

omit [DecidableEq S] in
theorem terminate_proxy_outcome (hR : LawfulEq eqR) (s : CoordinatorState R S) (proxy : R) (hc : Consistent s) :
    Outcome s (.ShardRegionProxyTerminated proxy) (CoordinatorState.terminate_proxy eqR eqS s proxy) := by
  unfold CoordinatorState.terminate_proxy
  by_cases h : proxy ∈ s.region_proxies.val
  · obtain ⟨w, hw, hwv⟩ := remove_refines hR s.region_proxies proxy
    exact ⟨.Ok (), { s with region_proxies := w }, by simp [contains_eq hR, deref_val, h, hw],
      ⟨hc.regionsUnique, hc.homesUnique, hc.homeless, hc.forgotten⟩,
      Or.inl ⟨rfl, h, fun p => by simp [hwv]⟩⟩
  · exact ⟨.Err (.RegionProxyNotRegistered proxy), s, by simp [contains_eq hR, deref_val, h], hc,
      Or.inr ⟨⟨_, rfl⟩, h, rfl⟩⟩

theorem terminate_loop_refines (hR : LawfulEq eqR) (hS : LawfulEq eqS)
    (iter : alloc.vec.into_iter.IntoIter (RegionShards R S)) (kept : alloc.vec.Vec (RegionShards R S))
    (homeless : alloc.vec.Vec S) (remember : Bool) (region : R)
    (h1 : kept.val.length + (rest iter).length ≤ Usize.max)
    (h2 : homeless.val.length + ((rest iter).map fun a => a.shards.val.length).sum ≤ Usize.max) :
    ∃ k u, CoordinatorState.terminate_loop eqR eqS iter kept homeless remember region = ok (k, u) ∧
      k.val = kept.val ++ (rest iter).filter (fun a => decide (a.region ≠ region)) ∧
      ∀ x, x ∈ u.val ↔ x ∈ homeless.val ∨
        (remember = true ∧ ∃ a ∈ rest iter, a.region = region ∧ x ∈ a.shards.val) := by
  rw [CoordinatorState.terminate_loop]
  rcases hl : rest iter with _ | ⟨a, l⟩
  · rw [next_nil iter hl]
    exact ⟨kept, homeless, by simp, by simp, by simp⟩
  · obtain ⟨it, hn, hit⟩ := next_cons iter a l hl
    have hlen : (rest iter).length = l.length + 1 := by simp [hl]
    rw [hl, List.map_cons, List.sum_cons] at h2
    by_cases ha : a.region = region
    · cases remember
      · obtain ⟨k, u, hr, hk, hu⟩ := terminate_loop_refines hR hS it kept homeless false region
          (by rw [hit]; scalar_tac) (by rw [hit]; scalar_tac)
        exact ⟨k, u, by simp [hn, hR.ne, ha, hr], by rw [hk, hit]; simp [ha], by simpa using hu⟩
      · obtain ⟨sh, hsh, hshv⟩ := into_iter_ok a.shards
        obtain ⟨w, hw, hwx, hwl⟩ := add_missing_loop_refines hS sh homeless (by rw [hshv]; scalar_tac)
        rw [hshv] at hwx hwl
        obtain ⟨k, u, hr, hk, hu⟩ := terminate_loop_refines hR hS it kept w true region
          (by rw [hit]; scalar_tac) (by rw [hit]; scalar_tac)
        refine ⟨k, u, by simp [hn, hR.ne, ha, add_missing, hsh, hw, hr],
          by rw [hk, hit]; simp [ha], fun x => ?_⟩
        rw [hu, hwx, hit]
        simp [ha, or_assoc]
    · obtain ⟨w, hw, hwv⟩ := push_ok kept a (by scalar_tac)
      obtain ⟨k, u, hr, hk, hu⟩ := terminate_loop_refines hR hS it w homeless remember region
        (by rw [hit, hwv, List.length_append, List.length_singleton]; scalar_tac) (by rw [hit]; scalar_tac)
      refine ⟨k, u, by simp [hn, hR.ne, ha, hw, hr], by rw [hk, hit, hwv]; simp [ha], fun x => ?_⟩
      rw [hu, hit]
      simp [ha]
termination_by (rest iter).length
decreasing_by all_goals (rw [hit]; scalar_tac)

theorem pairwise_member {α : Type} {p : α → α → Prop} (hsym : ∀ a b, p a b → p b a) :
    ∀ {l : List α}, l.Pairwise p → ∀ {a b}, a ∈ l → b ∈ l → a = b ∨ p a b
  | c :: l, h, a, b, ha, hb => by
    rw [List.pairwise_cons] at h
    rcases List.mem_cons.mp ha with rfl | ha' <;> rcases List.mem_cons.mp hb with rfl | hb'
    · exact Or.inl rfl
    · exact Or.inr (h.1 b hb')
    · exact Or.inr (hsym _ _ (h.1 a ha'))
    · exact pairwise_member hsym h.2 ha' hb'

theorem terminate_outcome (hR : LawfulEq eqR) (hS : LawfulEq eqS) (s : CoordinatorState R S) (region : R)
    (hc : Consistent s) (hf : Fits s) :
    Outcome s (.ShardRegionTerminated region) (CoordinatorState.terminate eqR eqS s region) := by
  obtain ⟨i, hi, hle, hn, hy⟩ := region_index_loop_refines hR s region 0#usize (by simp)
  unfold CoordinatorState.terminate
  by_cases h : i.val < s.regions.val.length
  · have hl : ¬ i = alloc.vec.Vec.len s.regions := by
      intro he; rw [he] at h; simp at h
    obtain ⟨a, ha, hm⟩ := hy h
    obtain ⟨it, hit, hv⟩ := into_iter_ok s.regions
    obtain ⟨k, u, hr, hk, hu⟩ := terminate_loop_refines hR hS it (alloc.vec.Vec.new _)
      s.unallocated_shards s.remember_entities region (by rw [hv]; simp) (by rw [hv]; exact Nat.le_of_lt hf.shards)
    rw [hv] at hk hu
    have hk' : k.val = s.regions.val.filter (fun a => decide (a.region ≠ region)) := by simpa using hk
    refine ⟨.Ok (), { s with regions := k, unallocated_shards := u }, by
      simp [CoordinatorState.region_index, hi, hl, hit, hr], ?_,
      Or.inl ⟨rfl, ⟨a, List.mem_of_getElem? ha, hm⟩, fun b => by simp [hk'], hu⟩⟩
    constructor
    · simp only [hk']; exact hc.regionsUnique.filter _
    · simp only [hk']; exact hc.homesUnique.filter _
    · intro x hx b hb hxb
      simp only [hk', List.mem_filter, decide_eq_true_eq] at hb
      rcases (hu x).mp hx with hx | ⟨_, e, he, hreg, hxe⟩
      · exact hc.homeless x hx b hb.1 hxb
      · rcases pairwise_member (fun a b h x hb ha => h x ha hb) hc.homesUnique he hb.1 with rfl | hd
        · exact hb.2 hreg
        · exact hd x hxe hxb
    · intro hrem
      rw [List.eq_nil_iff_forall_not_mem]
      intro x hx
      rcases (hu x).mp hx with hx | ⟨ht, _⟩
      · rw [hc.forgotten hrem] at hx; simp at hx
      · rw [hrem] at ht; simp at ht
  · have he : i.val = s.regions.val.length := Nat.le_antisymm hle (Nat.le_of_not_lt h)
    have hl : i = alloc.vec.Vec.len s.regions := by scalar_tac
    refine ⟨.Err (.RegionNotRegistered region), s, by simp [CoordinatorState.region_index, hi, ← hl], hc,
      Or.inr ⟨⟨_, rfl⟩, ?_, rfl⟩⟩
    rintro ⟨a, ha, hm⟩
    exact hn he a (by simpa using ha) hm

theorem index_mut_ok {α : Type} (v : alloc.vec.Vec α) (i : Usize) (a : α) (h : v.val[i.val]? = some a) :
    alloc.vec.Vec.index_mut_usize v i = ok (a, alloc.vec.Vec.set v i) := by
  simp [alloc.vec.Vec.index_mut_usize, vec_index_some v i a h]

theorem allocate_outcome (hR : LawfulEq eqR) (hS : LawfulEq eqS) (s : CoordinatorState R S) (shard : S) (region : R)
    (hc : Consistent s) (hf : Fits s) :
    Outcome s (.ShardHomeAllocated shard region) (CoordinatorState.allocate eqR eqS s shard region) := by
  obtain ⟨i, hi, hle, hn, hy⟩ := region_index_loop_refines hR s region 0#usize (by simp)
  obtain ⟨j, hj, hjle, hjn, hjy⟩ := home_index_loop_refines hS s shard 0#usize (by simp)
  unfold CoordinatorState.allocate
  by_cases h : i.val < s.regions.val.length
  case neg =>
    have he : i.val = s.regions.val.length := Nat.le_antisymm hle (Nat.le_of_not_lt h)
    have hl : i = alloc.vec.Vec.len s.regions := by scalar_tac
    refine ⟨.Err (.RegionNotRegistered region), s, by simp [CoordinatorState.region_index, hi, ← hl], hc,
      Or.inr ⟨⟨_, rfl⟩, ?_, rfl⟩⟩
    rintro ⟨⟨a, ha, hm⟩, _⟩
    exact hn he a (by simpa using ha) hm
  have hl : ¬ i = alloc.vec.Vec.len s.regions := by
    intro he; rw [he] at h; simp at h
  obtain ⟨a, ha, hm⟩ := hy h
  by_cases hlj : j < alloc.vec.Vec.len s.regions
  · have hh : j.val < s.regions.val.length := by scalar_tac
    obtain ⟨b, hb, hsb⟩ := hjy hh
    refine ⟨.Err (.ShardAlreadyAllocated shard), s, by
      simp [CoordinatorState.region_index, CoordinatorState.home_index, hi, hl, hj, hh], hc,
      Or.inr ⟨⟨_, rfl⟩, fun hr => hr.2 b (List.mem_of_getElem? hb) hsb, rfl⟩⟩
  have hh : ¬ j.val < s.regions.val.length := by scalar_tac
  have hfree : ∀ b ∈ s.regions.val, shard ∉ b.shards.val := by
    simpa using hjn (Nat.le_antisymm hjle (Nat.le_of_not_lt hh))
  have hmem := List.mem_of_getElem? ha
  obtain ⟨w, hw, hwv⟩ := push_ok a.shards shard (by
    have := member_le_sum (fun a : RegionShards R S => a.shards.val.length) _ a hmem
    have := hf.shards
    scalar_tac)
  obtain ⟨u, hu, huv⟩ : ∃ u, (if s.remember_entities then remove eqS s.unallocated_shards shard
      else ok s.unallocated_shards) = ok u ∧
      (∀ x, x ∈ u.val ↔ x ∈ s.unallocated_shards.val ∧ x ≠ shard) := by
    cases hrem : s.remember_entities
    · exact ⟨s.unallocated_shards, by simp, by simp [hc.forgotten hrem]⟩
    · obtain ⟨u, hu, huv⟩ := remove_refines hS s.unallocated_shards shard
      exact ⟨u, by simp [hu], by simp [huv]⟩
  obtain ⟨l₁, l₂, h₁, h₂⟩ := set_split s.regions.val i.val a { a with shards := w } ha
  have hset : (alloc.vec.Vec.set s.regions i { a with shards := w }).val = l₁ ++ { a with shards := w } :: l₂ := by
    simpa using h₂
  refine ⟨.Ok (), { s with
      regions := alloc.vec.Vec.set s.regions i { a with shards := w }, unallocated_shards := u }, by
    simp [CoordinatorState.region_index, CoordinatorState.home_index, hi, hl, hj, hh, hu, index_mut_ok _ _ _ ha,
      hw], ?_,
    Or.inl ⟨rfl, ⟨⟨a, hmem, hm⟩, hfree⟩, ⟨{ a with shards := w }, by rw [hset]; simp, hm, by simp [hwv]⟩, by
      simp [huv]⟩⟩
  have hru := hc.regionsUnique
  have hhu := hc.homesUnique
  have hho := hc.homeless
  rw [h₁] at hru hhu hho hfree
  simp only [List.pairwise_append, List.pairwise_cons, List.mem_append, List.mem_cons] at hru hhu hho hfree
  constructor
  · simp only [hset, List.pairwise_append, List.pairwise_cons, List.mem_cons]
    refine ⟨hru.1, hru.2.1, fun x hx y hy => ?_⟩
    rcases hy with rfl | hy
    · exact hru.2.2 x hx a (Or.inl rfl)
    · exact hru.2.2 x hx y (Or.inr hy)
  · simp only [hset, List.pairwise_append, List.pairwise_cons, List.mem_cons]
    refine ⟨hhu.1, ⟨fun b hb x hx => ?_, hhu.2.1.2⟩, fun x hx y hy => ?_⟩
    · simp only [hwv, List.mem_append, List.mem_singleton] at hx
      rcases hx with hx | rfl
      · exact hhu.2.1.1 b hb x hx
      · exact hfree b (Or.inr (Or.inr hb))
    · rcases hy with rfl | hy
      · intro z hz hzw
        simp only [hwv, List.mem_append, List.mem_singleton] at hzw
        rcases hzw with hzw | rfl
        · exact hhu.2.2 x hx a (Or.inl rfl) z hz hzw
        · exact hfree x (Or.inl hx) hz
      · exact hhu.2.2 x hx y (Or.inr hy)
  · intro x hx b hb
    obtain ⟨hx, hne⟩ := (huv x).mp hx
    simp only [hset, List.mem_append, List.mem_cons] at hb
    rcases hb with hb | rfl | hb
    · exact hho x hx b (Or.inl hb)
    · simp only [hwv, List.mem_append, List.mem_singleton]
      rintro (h | h)
      · exact hho x hx a (Or.inr (Or.inl rfl)) h
      · exact hne h
    · exact hho x hx b (Or.inr (Or.inr hb))
  · intro hrem
    rw [List.eq_nil_iff_forall_not_mem]
    intro x hx
    have := ((huv x).mp hx).1
    rw [hc.forgotten hrem] at this; simp at this

omit [DecidableEq R] in
theorem deallocate_outcome (hS : LawfulEq eqS) (s : CoordinatorState R S) (shard : S) (hc : Consistent s)
    (hf : Fits s) : Outcome s (.ShardHomeDeallocated shard) (CoordinatorState.deallocate eqR eqS s shard) := by
  obtain ⟨i, hi, hle, hn, hy⟩ := home_index_loop_refines hS s shard 0#usize (by simp)
  unfold CoordinatorState.deallocate
  by_cases h : i.val < s.regions.val.length
  case neg =>
    have he : i.val = s.regions.val.length := Nat.le_antisymm hle (Nat.le_of_not_lt h)
    have hl : i = alloc.vec.Vec.len s.regions := by scalar_tac
    refine ⟨.Err (.ShardNotAllocated shard), s, by simp [CoordinatorState.home_index, hi, ← hl], hc,
      Or.inr ⟨⟨_, rfl⟩, ?_, rfl⟩⟩
    rintro ⟨a, ha, hm⟩
    exact hn he a (by simpa using ha) hm
  have hl : ¬ i = alloc.vec.Vec.len s.regions := by
    intro he; rw [he] at h; simp at h
  obtain ⟨a, ha, hm⟩ := hy h
  have hmem := List.mem_of_getElem? ha
  obtain ⟨w, hw, hwv⟩ := remove_refines hS a.shards shard
  obtain ⟨l₁, l₂, h₁, h₂⟩ := set_split s.regions.val i.val a { a with shards := w } ha
  have hset : (alloc.vec.Vec.set s.regions i { a with shards := w }).val = l₁ ++ { a with shards := w } :: l₂ := by
    simpa using h₂
  have hhome : shard ∉ s.unallocated_shards.val := fun hx => hc.homeless shard hx a hmem hm
  obtain ⟨u, hrun, huv⟩ : ∃ u, CoordinatorState.deallocate eqR eqS s shard = ok (.Ok (), { s with
      regions := alloc.vec.Vec.set s.regions i { a with shards := w }, unallocated_shards := u }) ∧
      (∀ x, x ∈ u.val ↔ x ∈ s.unallocated_shards.val ∨ (s.remember_entities = true ∧ x = shard)) := by
    unfold CoordinatorState.deallocate
    cases hrem : s.remember_entities
    · exact ⟨s.unallocated_shards, by
        simp [CoordinatorState.home_index, hi, hl, index_mut_ok _ _ _ ha, hw], by simp⟩
    · obtain ⟨u, hu, huv⟩ := push_ok s.unallocated_shards shard (by have := hf.shards; scalar_tac)
      exact ⟨u, by
        simp [CoordinatorState.home_index, hi, hl, index_mut_ok _ _ _ ha, hw, contains_eq hS, deref_val, hhome, hu], by simp [huv]⟩
  unfold CoordinatorState.deallocate at hrun
  have hru := hc.regionsUnique
  have hhu := hc.homesUnique
  have hho := hc.homeless
  rw [h₁] at hru hhu hho
  simp only [List.pairwise_append, List.pairwise_cons, List.mem_append, List.mem_cons] at hru hhu hho
  have hgone : ∀ b, b ∈ l₁ ∨ b = { a with shards := w } ∨ b ∈ l₂ → shard ∉ b.shards.val := by
    rintro b (hb | rfl | hb) hx
    · exact hhu.2.2 b hb a (Or.inl rfl) shard hx hm
    · simp [hwv] at hx
    · exact hhu.2.1.1 b hb shard hm hx
  have hsub : ∀ x, x ∈ w.val → x ∈ a.shards.val := by
    intro x hx; rw [hwv] at hx; exact (List.mem_filter.mp hx).1
  refine ⟨_, _, hrun, ?_, Or.inl ⟨rfl, ⟨a, hmem, hm⟩, ?_, fun hr => (huv shard).mpr (Or.inr ⟨hr, rfl⟩)⟩⟩
  · constructor
    · simp only [hset, List.pairwise_append, List.pairwise_cons, List.mem_cons]
      refine ⟨hru.1, hru.2.1, fun x hx y hy => ?_⟩
      rcases hy with rfl | hy
      · exact hru.2.2 x hx a (Or.inl rfl)
      · exact hru.2.2 x hx y (Or.inr hy)
    · simp only [hset, List.pairwise_append, List.pairwise_cons, List.mem_cons]
      refine ⟨hhu.1, ⟨fun b hb x hx => hhu.2.1.1 b hb x (hsub x hx), hhu.2.1.2⟩, fun x hx y hy => ?_⟩
      rcases hy with rfl | hy
      · exact fun z hz hzw => hhu.2.2 x hx a (Or.inl rfl) z hz (hsub z hzw)
      · exact hhu.2.2 x hx y (Or.inr hy)
    · intro x hx b hb
      simp only [hset, List.mem_append, List.mem_cons] at hb
      rcases (huv x).mp hx with hx | ⟨_, rfl⟩
      · rcases hb with hb | rfl | hb
        · exact hho x hx b (Or.inl hb)
        · exact fun hz => hho x hx a (Or.inr (Or.inl rfl)) (hsub x hz)
        · exact hho x hx b (Or.inr (Or.inr hb))
      · exact hgone b hb
    · intro hrem
      rw [List.eq_nil_iff_forall_not_mem]
      intro x hx
      rcases (huv x).mp hx with hx | ⟨ht, _⟩
      · rw [hc.forgotten hrem] at hx; simp at hx
      · rw [hrem] at ht; simp at ht
  · intro b hb
    simp only [hset, List.mem_append, List.mem_cons] at hb
    exact hgone b hb

/-- Every event, accepted or refused, keeps the state consistent; it is refused exactly when a `require`
of Pekko fails, and then the state stays as it was (`ShardCoordinator.scala:524-560`). -/
theorem updated_outcome (hR : LawfulEq eqR) (hS : LawfulEq eqS) (s : CoordinatorState R S)
    (event : CoordinatorDomainEvent R S) (hc : Consistent s) (hf : Fits s) :
    Outcome s event (CoordinatorState.updated eqR eqS s event) := by
  cases event with
  | ShardRegionRegistered region => exact register_outcome (eqS := eqS) hR s region hc hf
  | ShardRegionProxyRegistered proxy => exact register_proxy_outcome (eqS := eqS) hR s proxy hc hf
  | ShardRegionTerminated region => exact terminate_outcome hR hS s region hc hf
  | ShardRegionProxyTerminated proxy => exact terminate_proxy_outcome (eqS := eqS) hR s proxy hc
  | ShardHomeAllocated shard region => exact allocate_outcome hR hS s shard region hc hf
  | ShardHomeDeallocated shard => exact deallocate_outcome (eqR := eqR) hS s shard hc hf
  | ShardCoordinatorInitialized => exact ⟨.Ok (), s, rfl, hc, Or.inl ⟨rfl, trivial, rfl⟩⟩

omit [DecidableEq R] [DecidableEq S] in
/-- The first state is consistent, with and without remembered entities
(`ShardCoordinator.scala:495-517`). -/
theorem first_state_consistent (remember : Bool) :
    ∃ s t, CoordinatorState.new R S = ok s ∧ CoordinatorState.with_remember_entities s remember = ok t ∧
      Consistent t := by
  cases remember
  · exact ⟨_, _, rfl, rfl, ⟨by simp, by simp, by simp, by simp⟩⟩
  · exact ⟨_, _, rfl, rfl, ⟨by simp, by simp, by simp, by simp⟩⟩

end ClusterShardingDomain.Proofs
