/- Proofs about the registers, the pruning states and the majority size of
`fraktor-distributed-data-kernel-domain` (#884). The names of `Spec` cite the lines of Apache Pekko v2.0.0. -/
import DistributedDataDomain.JoinMap

namespace DistributedDataDomain.Decisions

open Aeneas Aeneas.Std Result fraktor_distributed_data_kernel_domain DistributedDataDomain.Spec

variable {N A : Type _} [LinearOrder N] (ord : core.cmp.Ord N)

/- Registers -/

/- `LWWRegister.merge` (`LWWRegister.scala:174-178`), for every pair of registers. -/
theorem lww_merge_refines (lawful : LawfulOrd ord) (a b : lww_register.LwwRegister N A) :
    ∃ changed, lww_register.LwwRegister.merge ord a b = ok (changed, lwwMerge a b) ∧
      (changed = true ↔ lwwMerge a b ≠ a) := by
  have other : ∀ x y : lww_register.LwwRegister N A, x.timestamp ≠ y.timestamp ∨ x.node ≠ y.node → x ≠ y := by
    rintro x y h rfl; simp at h
  unfold lww_register.LwwRegister.merge lwwMerge
  simp only [lawful.cmp]
  by_cases h : b.timestamp > a.timestamp
  · exact ⟨true, by simp [h, show b.timestamp.val > a.timestamp.val by scalar_tac],
      by simp [show b.timestamp.val > a.timestamp.val by scalar_tac, other b a (.inl (ne_of_gt h))]⟩
  · by_cases e : b.timestamp = a.timestamp
    · rcases lt_trichotomy b.node a.node with n | n | n
      · exact ⟨true, by simp [e, n, compare_lt_iff_lt.2 n], by simp [e, n, other b a (.inr (ne_of_lt n))]⟩
      · exact ⟨false, by simp [e, n], by simp [e, n]⟩
      · exact ⟨false, by simp [e, compare_gt_iff_gt.2 n, not_lt_of_gt n], by simp [e, not_lt_of_gt n]⟩
    · have less : b.timestamp.val < a.timestamp.val := by scalar_tac
      exact ⟨false, by simp [h, e, less, not_lt_of_gt less], by simp [less, not_lt_of_gt less]⟩

theorem lww_merge_idempotent (a : lww_register.LwwRegister N A) : lwwMerge a a = a := by simp [lwwMerge]

theorem lww_merge_associative (a b c : lww_register.LwwRegister N A) :
    lwwMerge (lwwMerge a b) c = lwwMerge a (lwwMerge b c) := by
  unfold lwwMerge
  split_ifs <;> first | rfl | (exfalso; order)

/- Exactly when the order of two registers does not matter. Two values that one node wrote at one time
keep the register that the merge started from (`LWWRegister.scala:174-178`). -/
theorem lww_merge_commutative_iff (a b : lww_register.LwwRegister N A) :
    lwwMerge a b = lwwMerge b a ↔ ¬ SameWriteOtherValue a b := by
  obtain ⟨n1, v1, t1⟩ := a
  obtain ⟨n2, v2, t2⟩ := b
  unfold lwwMerge SameWriteOtherValue
  rcases lt_trichotomy t1.val t2.val with t | t | t
  · have : t1 ≠ t2 := by scalar_tac
    simp [t, not_lt_of_gt t, this]
  · have : t1 = t2 := by scalar_tac
    subst this
    rcases lt_trichotomy n1 n2 with n | n | n
    · simp [n, not_lt_of_gt n, ne_of_lt n]
    · subst n; simp
    · simp [n, not_lt_of_gt n, ne_of_gt n]
  · have : t1 ≠ t2 := by scalar_tac
    simp [t, not_lt_of_gt t, this]

/- `defaultClock` (`LWWRegister.scala:33-39`), and when it leaves the present timestamp behind. -/
theorem default_clock_refines (now current : I64) :
    ∃ clock t, lww_register.default_clock.DefaultClock.at now = ok clock ∧
      lww_register.default_clock.DefaultClock.after clock current = ok t ∧
      t.val = defaultClock now.val current.val ∧
      (current.val ≠ I64.max → current.val < t.val) := by
  have sum : (core.num.I64.wrapping_add current 1#i64).val = wrap64 (current.val + 1) := by
    simp [core.num.I64.wrapping_add_val_eq, wrap64]
  have rises : current.val ≠ I64.max → wrap64 (current.val + 1) = current.val + 1 := by
    intro h; rw [wrap64, Int.bmod_def]; split_ifs <;> scalar_tac
  simp only [lww_register.default_clock.DefaultClock.at, lww_register.default_clock.DefaultClock.after, lift,
    bind_ok, defaultClock, ← sum] at rises ⊢
  generalize core.num.I64.wrapping_add current 1#i64 = next at rises ⊢
  by_cases c : now < next
  · exact ⟨⟨now⟩, next, rfl, by simp [c], by scalar_tac, fun h => by have := rises h; scalar_tac⟩
  · exact ⟨⟨now⟩, now, rfl, by simp [c], by scalar_tac, fun h => by have := rises h; scalar_tac⟩

/- `reverseClock` (`LWWRegister.scala:41-47`), and when it goes below the present timestamp. -/
theorem reverse_clock_refines (now current : I64) :
    ∃ clock t, lww_register.reverse_clock.ReverseClock.at now = ok clock ∧
      lww_register.reverse_clock.ReverseClock.before clock current = ok t ∧
      t.val = reverseClock now.val current.val ∧
      (current.val ≠ I64.min → t.val < current.val) := by
  have turned : (core.num.I64.wrapping_sub 0#i64 now).val = wrap64 (-now.val) := by
    simp [core.num.I64.wrapping_sub_val_eq, wrap64]
  have diff : (core.num.I64.wrapping_sub current 1#i64).val = wrap64 (current.val - 1) := by
    simp [core.num.I64.wrapping_sub_val_eq, wrap64]
  have falls : current.val ≠ I64.min → wrap64 (current.val - 1) = current.val - 1 := by
    intro h; rw [wrap64, Int.bmod_def]; split_ifs <;> scalar_tac
  obtain ⟨reversed, hr⟩ : ∃ x, x = core.num.I64.wrapping_sub 0#i64 now := ⟨_, rfl⟩
  obtain ⟨next, hn⟩ : ∃ x, x = core.num.I64.wrapping_sub current 1#i64 := ⟨_, rfl⟩
  have body : lww_register.reverse_clock.ReverseClock.before ⟨now⟩ current =
      if reversed < next then ok reversed else ok next := by
    rw [hr, hn]; exact (bind_ok _ _).trans (bind_ok _ _)
  rw [← hr] at turned
  rw [← hn] at diff
  rw [← diff] at falls
  simp only [reverseClock, ← turned, ← diff]
  by_cases c : reversed < next
  · exact ⟨⟨now⟩, reversed, rfl, by rw [body, ite_eq_left c], by scalar_tac,
      fun h => lt_trans (show reversed.val < next.val from c) (by rw [falls h]; exact Int.sub_one_lt_of_le le_rfl)⟩
  · exact ⟨⟨now⟩, next, rfl, by rw [body, ite_eq_right c], by scalar_tac,
      fun h => by rw [falls h]; exact Int.sub_one_lt_of_le le_rfl⟩

/- A register takes the timestamp of its clock: after 0 when it is created (`LWWRegister.scala:59-60`), and
after its own timestamp when it is written (`:147-148`). -/
omit [LinearOrder N] in
theorem lww_new_takes_clock {T : Type _} (inst : lww_register.lww_register_clock.LwwRegisterClock T A)
    (node : N) (value : A) (clock : T) (t : I64) (h : inst.next_timestamp clock 0#i64 value = ok t) :
    lww_register.LwwRegister.new inst node value clock = ok ⟨node, value, t⟩ := by
  simp [lww_register.LwwRegister.new, h]

omit [LinearOrder N] in
theorem lww_with_value_takes_clock {T : Type _} (inst : lww_register.lww_register_clock.LwwRegisterClock T A)
    (r : lww_register.LwwRegister N A) (node : N) (value : A) (clock : T) (t : I64)
    (h : inst.next_timestamp clock r.timestamp value = ok t) :
    lww_register.LwwRegister.with_value inst r node value clock = ok ⟨node, value, t⟩ := by
  simp [lww_register.LwwRegister.with_value, h]

/- The majority -/

/- `calculateMajority` (`Replicator.scala:2622-2625`) for every `Int` that a caller can give. -/
theorem majority_size_refines (n m k : I32) :
    ∃ r, majority.majority_size n m k = ok r ∧ r.val = calculateMajority m.val n.val k.val := by
  obtain ⟨half, h1, v1⟩ := IScalar.div_spec (x := n) (y := 2#i32) (by simp) (by simp)
  have v1' : half.val = n.val.tdiv 2 := v1
  have low : -2147483648 ≤ half.val ∧ half.val ≤ 1073741823 := by
    rw [v1', Int.tdiv_eq_ediv, show Int.sign 2 = 1 from rfl]; split_ifs <;> scalar_tac
  obtain ⟨more, h2, v2⟩ := JoinMap.ok_of_spec (I32.add_spec (x := half) (y := 1#i32) (by scalar_tac) (by scalar_tac))
  have sum := core.num.I32.wrapping_add_val_eq more k
  have sum' : (core.num.I32.wrapping_add more k).val = wrap32 (n.val.tdiv 2 + 1 + k.val) := by
    rw [sum, wrap32, v2, v1']; simp
  simp only [majority.majority_size, h1, h2, bind_ok, lift, calculateMajority, ← sum']
  generalize core.num.I32.wrapping_add more k = w
  by_cases c1 : w < m
  · by_cases c2 : m < n
    · exact ⟨m, by rw [ite_eq_left c1, bind_ok, ite_eq_left c2], by scalar_tac⟩
    · exact ⟨n, by rw [ite_eq_left c1, bind_ok, ite_eq_right c2], by scalar_tac⟩
  · by_cases c2 : w < n
    · exact ⟨w, by rw [ite_eq_right c1, bind_ok, ite_eq_left c2], by scalar_tac⟩
    · exact ⟨n, by rw [ite_eq_right c1, bind_ok, ite_eq_right c2], by scalar_tac⟩

/- Never more than all nodes, and never less than the lower bound that the caller asks for, as far as there
are nodes. This holds for every number, also when the sum wraps. -/
theorem majority_size_bounds (n m k r : I32) (h : majority.majority_size n m k = ok r) :
    r.val ≤ n.val ∧ min n.val m.val ≤ r.val := by
  obtain ⟨r', h', v⟩ := majority_size_refines n m k
  rw [h, ok.injEq] at h'
  subst h'
  rw [v, calculateMajority]
  exact ⟨min_le_left _ _, min_le_min_left _ (le_max_right _ _)⟩

/- What a majority is for: `additional` nodes above more than half of them, or all of them. The sum of an
`Int` that wraps loses this, and then the answer is the lower bound alone (next theorem). -/
theorem majority_size_is_majority (n m k r : I32) (h : majority.majority_size n m k = ok r)
    (count : 0 ≤ n.val) (exact_sum : n.val / 2 + 1 + k.val ≤ I32.max) (above : I32.min ≤ n.val / 2 + 1 + k.val) :
    r.val = n.val ∨ n.val < 2 * (r.val - k.val) := by
  obtain ⟨r', h', v⟩ := majority_size_refines n m k
  rw [h, ok.injEq] at h'
  subst h'
  have whole : wrap32 (n.val.tdiv 2 + 1 + k.val) = n.val / 2 + 1 + k.val := by
    rw [Int.tdiv_eq_ediv_of_nonneg count, wrap32, Int.bmod_def]; split_ifs <;> scalar_tac
  rw [calculateMajority, whole] at v
  scalar_tac

/- No smaller number does both. -/
theorem majority_size_is_least (n m k r : I32) (h : majority.majority_size n m k = ok r)
    (count : 0 ≤ n.val) (exact_sum : n.val / 2 + 1 + k.val ≤ I32.max) (above : I32.min ≤ n.val / 2 + 1 + k.val)
    (s : Int) (enough : n.val < 2 * (s - k.val)) (lower : m.val ≤ s) : r.val ≤ s := by
  obtain ⟨r', h', v⟩ := majority_size_refines n m k
  rw [h, ok.injEq] at h'
  subst h'
  have whole : wrap32 (n.val.tdiv 2 + 1 + k.val) = n.val / 2 + 1 + k.val := by
    rw [Int.tdiv_eq_ediv_of_nonneg count, wrap32, Int.bmod_def]; split_ifs <;> scalar_tac
  rw [calculateMajority, whole] at v
  scalar_tac

theorem majority_size_wrapped (n m k r : I32) (h : majority.majority_size n m k = ok r)
    (count : 0 ≤ n.val) (lower : 0 ≤ m.val) (wraps : I32.max < n.val / 2 + 1 + k.val) :
    r.val = min n.val m.val := by
  obtain ⟨r', h', v⟩ := majority_size_refines n m k
  rw [h, ok.injEq] at h'
  subst h'
  have low : wrap32 (n.val.tdiv 2 + 1 + k.val) < 0 := by
    rw [Int.tdiv_eq_ediv_of_nonneg count, wrap32, Int.bmod_def]; split_ifs <;> scalar_tac
  rw [v, calculateMajority, max_eq_right (le_trans (le_of_lt low) lower)]

/- Pruning states -/

section Pruning

open pruning_state pruning_state.pruning_initialized

/- What every `PruningState` keeps, and what it says: the seen addresses as a set. -/
def Valid [LinearOrder A] : PruningState N A → Prop
  | .Initialized p => Sorted p.seen.entries.val
  | .Performed _ => True
def view [LinearOrder A] : PruningState N A → Spec.Pruning N A
  | .Initialized p => .initialized p.owner {a | lookup p.seen.entries.val a ≠ ⊥}
  | .Performed p => .performed p.obsolete_time.val
/- The entries that a merge has to hold: the addresses of both states, if one node owns them. -/
def together [LinearOrder A] : PruningState N A → PruningState N A → Finset A
  | .Initialized p, .Initialized q =>
    if p.owner = q.owner then JoinMap.keys p.seen.entries.val ∪ JoinMap.keys q.seen.entries.val else ∅
  | _, _ => ∅

private instance : LinearOrder seen.Seen := inferInstanceAs (LinearOrder Unit)

private theorem seen_ord : LawfulOrd (K := seen.Seen) seen.Seen.Insts.CoreCmpOrd := by
  refine ⟨fun a b => ?_⟩
  cases a; cases b
  change ok Ordering.eq = ok (compare (() : seen.Seen) ())
  rw [compare_eq_iff_eq.2 rfl]

variable [LinearOrder A] (inst : addressed_node.AddressedNode N A) (address : N → A)

omit [LinearOrder N] in
/- Two states that say the same are equal, so the laws of `Spec.Pruning` are laws of the states. -/
theorem pruning_view_injective (a b : PruningState N A) (va : Valid a) (vb : Valid b)
    (same : view a = view b) : a = b := by
  cases a with
  | Performed p =>
    cases b with
    | Performed q =>
      simp only [view, Spec.Pruning.performed.injEq] at same
      cases p; cases q; simp only at same; congr 2; scalar_tac
    | Initialized q => simp [view] at same
  | Initialized p =>
    cases b with
    | Performed q => simp [view] at same
    | Initialized q =>
      simp only [view, Spec.Pruning.initialized.injEq] at same
      obtain ⟨owner, seen⟩ := same
      have maps := JoinMap.joinMap_ext p.seen q.seen va vb fun k => by
        have := Set.ext_iff.1 seen k
        simp only [Set.mem_ofPred_eq] at this
        cases h1 : lookup p.seen.entries.val k with
        | bot => rw [h1] at this; symm; simpa using this
        | coe x =>
          cases h2 : lookup q.seen.entries.val k with
          | bot => rw [h1, h2] at this; simp at this
          | coe y => rfl
      cases p; cases q; simp_all

/- `PruningState.merge` (`PruningState.scala:48-60`). It fails only if the addresses of both states do not
fit into a `Vec`. -/
theorem pruning_merge_refines (lawful : LawfulOrd ord) (lawfulA : LawfulOrd inst.corecmpOrdInst)
    (copies : LawfulClone inst.corecloneCloneInst) (at_address : ∀ n, inst.address n = ok (address n))
    (a b : PruningState N A) (va : Valid a) (vb : Valid b) :
    ((together a b).card ≤ Usize.max → ∃ changed r, PruningState.merge inst ord a b = ok (changed, r)) ∧
    ∀ changed r, PruningState.merge inst ord a b = ok (changed, r) →
      Valid r ∧ (changed = true ↔ r ≠ a) ∧ view r = Spec.Pruning.merge address (view a) (view b) := by
  have one : ∀ (c : Bool) (s : PruningState N A), PruningState.merge inst ord a b = ok (c, s) →
      Valid s → (c = true ↔ s ≠ a) → view s = Spec.Pruning.merge address (view a) (view b) →
      ((together a b).card ≤ Usize.max → ∃ changed r, PruningState.merge inst ord a b = ok (changed, r)) ∧
      ∀ changed r, PruningState.merge inst ord a b = ok (changed, r) →
        Valid r ∧ (changed = true ↔ r ≠ a) ∧ view r = Spec.Pruning.merge address (view a) (view b) := by
    intro c s h h1 h2 h3
    refine ⟨fun _ => ⟨c, s, h⟩, fun changed r hr => ?_⟩
    rw [h, ok.injEq, Prod.mk.injEq] at hr
    obtain ⟨rfl, rfl⟩ := hr
    exact ⟨h1, h2, h3⟩
  cases a with
  | Performed p =>
    cases b with
    | Performed q =>
      by_cases later : p.obsolete_time < q.obsolete_time
      · refine one true (.Performed q) ?_ trivial ?_ ?_
        · simp [PruningState.merge, pruning_performed.PruningPerformed.merge, later]
        · simp only [true_iff, ne_eq, PruningState.Performed.injEq]; rintro rfl; simp at later
        · simp only [view, Spec.Pruning.merge]; rw [ite_eq_right]; scalar_tac
      · refine one false (.Performed p) ?_ trivial (by simp) ?_
        · simp [PruningState.merge, pruning_performed.PruningPerformed.merge, later]
        · simp only [view, Spec.Pruning.merge]; rw [ite_eq_left]; scalar_tac
    | Initialized q => exact one false (.Performed p) (by simp [PruningState.merge]) trivial (by simp) rfl
  | Initialized p =>
    cases b with
    | Performed q => exact one true (.Performed q) (by simp [PruningState.merge]) trivial (by simp) rfl
    | Initialized q =>
      by_cases owner : p.owner = q.owner
      · rcases JoinMap.merge_outcome inst.corecmpOrdInst inst.corecloneCloneInst seen.Seen.Insts.CoreCmpOrd
            seen.Seen.Insts.CoreMarkerCopy lawfulA copies seen_ord p.seen q.seen va vb with
          ⟨c, jm, hj, merged⟩ | ⟨full, e, he⟩
        · refine one c (.Initialized { p with seen := jm }) (by
            simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, owner, hj]) merged.sorted ?_ ?_
          · rw [merged.changed]
            simp only [Bool.false_eq_true, false_or]
            constructor
            · rintro ⟨k, less⟩ h
              have same : jm = p.seen := by
                simp only [PruningState.Initialized.injEq] at h; rw [← h]
              have := merged.lookup k
              rw [same] at this
              exact absurd (max_eq_left_iff.1 this.symm) (not_le_of_gt less)
            · intro h
              by_contra none
              push Not at none
              have := JoinMap.joinMap_ext jm p.seen merged.sorted va fun k =>
                (merged.lookup k).trans (max_eq_left (none k))
              rw [this] at h; exact h rfl
          · simp only [view, Spec.Pruning.merge, owner, ↓reduceIte, Spec.Pruning.initialized.injEq, true_and]
            ext k
            simp only [Set.mem_ofPred_eq, Set.mem_union, merged.lookup, ne_eq, max_eq_bot]; tauto
        · constructor
          · intro fits
            rw [JoinMap.total_keys _ _ va vb] at full
            simp only [together, owner, ↓reduceIte] at fits
            exact absurd fits (Nat.not_le_of_lt full)
          · intro changed r hr
            simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, owner, he] at hr
      · by_cases lower : address q.owner < address p.owner
        · refine one true (.Initialized q) ?_ vb ?_ ?_
          · rcases lt_or_gt_of_ne owner with o | o
            · simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                compare_lt_iff_lt.2 o, compare_gt_iff_gt.2 lower]
            · simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                compare_gt_iff_gt.2 o, compare_gt_iff_gt.2 lower]
          · simp only [true_iff, ne_eq, PruningState.Initialized.injEq]; rintro rfl; exact owner rfl
          · simp [view, Spec.Pruning.merge, owner, lower]
        · refine one false (.Initialized p) ?_ va (by simp) ?_
          · have order : compare (address p.owner) (address q.owner) ≠ .gt := fun h =>
              lower (compare_gt_iff_gt.1 h)
            rcases lt_or_gt_of_ne owner with o | o
            · cases c : compare (address p.owner) (address q.owner) with
              | gt => exact absurd c order
              | lt => simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                  compare_lt_iff_lt.2 o, c]
              | eq => simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                  compare_lt_iff_lt.2 o, c]
            · cases c : compare (address p.owner) (address q.owner) with
              | gt => exact absurd c order
              | lt => simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                  compare_gt_iff_gt.2 o, c]
              | eq => simp [PruningState.merge, PruningInitialized.merge, lawful.cmp, at_address, lawfulA.cmp,
                  compare_gt_iff_gt.2 o, c]
          · simp [view, Spec.Pruning.merge, owner, lower]

omit [LinearOrder N] in
theorem pruning_merge_idempotent (p : Spec.Pruning N A) : Spec.Pruning.merge address p p = p := by
  cases p <;> simp [Spec.Pruning.merge]

/- Exactly when the order of two states does not matter: a node and its restarted successor have one
address, and then each side keeps its own owner (`PruningState.scala:56-59`). -/
theorem pruning_merge_commutative_iff (p q : Spec.Pruning N A) :
    Spec.Pruning.merge address p q = Spec.Pruning.merge address q p ↔ ¬ Spec.Pruning.Rivals address p q := by
  cases p with
  | performed t1 =>
    cases q with
    | performed t2 =>
      simp only [Spec.Pruning.merge, Spec.Pruning.Rivals, not_false_eq_true, iff_true]
      split_ifs <;> simp only [Spec.Pruning.performed.injEq] <;> order
    | initialized o2 s2 => simp [Spec.Pruning.merge, Spec.Pruning.Rivals]
  | initialized o1 s1 =>
    cases q with
    | performed t2 => simp [Spec.Pruning.merge, Spec.Pruning.Rivals]
    | initialized o2 s2 =>
      by_cases o : o1 = o2
      · simp [Spec.Pruning.merge, Spec.Pruning.Rivals, o, Set.union_comm]
      · rcases lt_trichotomy (address o1) (address o2) with l | l | l
        · simp [Spec.Pruning.merge, Spec.Pruning.Rivals, o, Ne.symm o, l, not_lt_of_gt l, ne_of_lt l]
        · simp [Spec.Pruning.merge, Spec.Pruning.Rivals, o, Ne.symm o, l]
        · simp [Spec.Pruning.merge, Spec.Pruning.Rivals, o, Ne.symm o, l, not_lt_of_gt l, ne_of_gt l]

/- Exactly when the grouping of three states does not matter. It does if a state of a rival owner stands
between two states of one owner: grouped to the right, the rival takes the place of the last state, and the
addresses that only the last state has are lost. -/
theorem pruning_merge_associative_iff (p q r : Spec.Pruning N A) :
    Spec.Pruning.merge address (Spec.Pruning.merge address p q) r =
        Spec.Pruning.merge address p (Spec.Pruning.merge address q r) ↔
      ¬ ∃ o o' s s' s'', p = .initialized o s ∧ q = .initialized o' s' ∧ r = .initialized o s'' ∧
        o ≠ o' ∧ address o = address o' ∧ ¬ s'' ⊆ s := by
  cases p with
  | performed t1 =>
    refine iff_of_true ?_ (by simp)
    cases q <;> cases r <;> simp only [Spec.Pruning.merge] <;> split_ifs <;>
      simp only <;> split_ifs <;>
      first | rfl | (simp only [Spec.Pruning.performed.injEq]; order)
  | initialized o1 s1 =>
    cases q with
    | performed t2 =>
      refine iff_of_true ?_ (by simp)
      cases r <;> simp only [Spec.Pruning.merge]
      split_ifs <;> simp only
    | initialized o2 s2 =>
      cases r with
      | performed t3 =>
        refine iff_of_true ?_ (by simp)
        simp only [Spec.Pruning.merge]
        split_ifs <;> simp only
      | initialized o3 s3 =>
        by_cases a : o1 = o2
        · subst a
          refine iff_of_true ?_ (by rintro ⟨_, _, _, _, _, h1, h2, -, ne, -⟩; simp_all)
          by_cases b : o1 = o3
          · subst b; simp [Spec.Pruning.merge, Set.union_assoc]
          · by_cases l : address o3 < address o1 <;> simp [Spec.Pruning.merge, b, l]
        · by_cases b : o2 = o3
          · subst b
            refine iff_of_true ?_ (by rintro ⟨_, _, _, _, _, h1, h2, h3, ne, -⟩; simp_all)
            by_cases l : address o2 < address o1 <;> simp [Spec.Pruning.merge, a, l]
          · by_cases c : o1 = o3
            · subst c
              rcases lt_trichotomy (address o1) (address o2) with l | l | l
              · refine iff_of_true ?_ ?_
                · simp [Spec.Pruning.merge, a, b, l, not_lt_of_gt l]
                · rintro ⟨_, _, _, _, _, h1, h2, h3, ne, same, -⟩
                  simp only [Spec.Pruning.initialized.injEq] at h1 h2
                  rw [← h1.1, ← h2.1] at same; exact ne_of_lt l same
              · have left : Spec.Pruning.merge address (Spec.Pruning.merge address (.initialized o1 s1)
                    (.initialized o2 s2)) (.initialized o1 s3) = .initialized o1 (s1 ∪ s3) := by
                  simp [Spec.Pruning.merge, a, l]
                have right : Spec.Pruning.merge address (.initialized o1 s1) (Spec.Pruning.merge address
                    (.initialized o2 s2) (.initialized o1 s3)) = .initialized o1 s1 := by
                  simp [Spec.Pruning.merge, a, b, l]
                rw [left, right, Spec.Pruning.initialized.injEq]
                simp only [true_and, Set.union_eq_left]
                constructor
                · rintro inside ⟨_, _, _, _, _, h1, h2, h3, -, -, out⟩
                  simp only [Spec.Pruning.initialized.injEq] at h1 h3
                  rw [← h1.2, ← h3.2] at out; exact out inside
                · intro none
                  by_contra out
                  exact none ⟨o1, o2, s1, s2, s3, rfl, rfl, rfl, a, l, out⟩
              · refine iff_of_true ?_ ?_
                · simp [Spec.Pruning.merge, a, b, l, not_lt_of_gt l]
                · rintro ⟨_, _, _, _, _, h1, h2, h3, ne, same, -⟩
                  simp only [Spec.Pruning.initialized.injEq] at h1 h2
                  rw [← h1.1, ← h2.1] at same; exact ne_of_gt l same
            · refine iff_of_true ?_ ?_
              · simp only [Spec.Pruning.merge, a, b, ↓reduceIte]
                split_ifs <;> simp only [a, b, c, ↓reduceIte] <;> split_ifs <;>
                  first | rfl | (exfalso; order)
              · rintro ⟨_, _, _, _, _, h1, h2, h3, ne, -⟩
                simp only [Spec.Pruning.initialized.injEq] at h1 h3
                exact c (h1.1.trans h3.1.symm)

omit [LinearOrder N] in
/- `addSeen` (`PruningState.scala:29-32`, `:37`). -/
theorem pruning_add_seen_refines (lawfulA : LawfulOrd inst.corecmpOrdInst)
    (at_address : ∀ n, inst.address n = ok (address n)) (a : PruningState N A) (va : Valid a) (node : A)
    (fits : ∀ p, a = .Initialized p → (JoinMap.keys p.seen.entries.val ∪ {node}).card ≤ Usize.max) :
    ∃ changed r, PruningState.add_seen inst ord a node = ok (changed, r) ∧ Valid r ∧
      view r = Spec.Pruning.addSeen address node (view a) ∧ (changed = true ↔ r ≠ a) := by
  cases a with
  | Performed p => exact ⟨false, .Performed p, rfl, trivial, rfl, by simp⟩
  | Initialized p =>
    by_cases own : address p.owner = node
    · exact ⟨false, .Initialized p,
        by simp [PruningState.add_seen, PruningInitialized.add_seen, at_address, lawfulA.cmp, own], va,
        by simp [view, Spec.Pruning.addSeen, own], by simp⟩
    · rcases JoinMap.put_outcome inst.corecmpOrdInst inst.corecloneCloneInst seen.Seen.Insts.CoreCmpOrd
          seen.Seen.Insts.CoreMarkerCopy lawfulA p.seen va node () with
        ⟨previous, m, hm, before, sorted, content⟩ | ⟨absent, full, -⟩
      · have run : PruningState.add_seen inst ord (.Initialized p) node =
            ok (previous.isNone, .Initialized { p with seen := m }) := by
          rcases lt_or_gt_of_ne own with h | h
          · simp [PruningState.add_seen, PruningInitialized.add_seen, at_address, lawfulA.cmp, hm,
              compare_lt_iff_lt.2 h]
          · simp [PruningState.add_seen, PruningInitialized.add_seen, at_address, lawfulA.cmp, hm,
              compare_gt_iff_gt.2 h]
        refine ⟨_, _, run, sorted, ?_, ?_⟩
        · simp only [view, Spec.Pruning.addSeen, Set.mem_ofPred_eq, own, or_false]
          split_ifs with held
          · congr 1; ext k
            simp only [Set.mem_ofPred_eq, content]
            by_cases e : k = node <;> simp [e, held]
          · congr 1; ext k
            simp only [Set.mem_ofPred_eq, Set.mem_insert_iff, content]
            by_cases e : k = node <;> simp [e]
        · cases previous with
          | none =>
            simp only [Option.isNone_none, true_iff, ne_eq, PruningState.Initialized.injEq]
            intro same
            have : m = p.seen := by rw [← same]
            have c := content node
            rw [this, ← before] at c
            simp [Spec.read] at c
          | some x =>
            simp only [Option.isNone_some, Bool.false_eq_true, false_iff, not_not, PruningState.Initialized.injEq]
            have : m = p.seen := JoinMap.joinMap_ext m p.seen sorted va fun k => by
              rw [content]
              by_cases e : k = node
              · rw [ite_eq_left e, e, ← before]; rfl
              · rw [ite_eq_right e]
            rw [this]
      · exfalso
        have new : node ∉ JoinMap.keys p.seen.entries.val := by rw [JoinMap.mem_keys, not_not]; exact absent
        have count := JoinMap.total_keys p.seen.entries.val [] va List.Pairwise.nil
        have := fits p rfl
        rw [Finset.card_union_of_disjoint (by simpa using new)] at this
        simp [JoinMap.keys, missing] at count this
        scalar_tac

omit [LinearOrder N] in
/- `initialized.seen(address)` (`Replicator.scala:2577`) of a new and of any other state. -/
theorem pruning_new_refines (owner : N) :
    ∃ p, PruningInitialized.new inst owner = ok p ∧ Valid (.Initialized p) ∧
      view (.Initialized p) = .initialized owner ∅ :=
  ⟨⟨owner, ⟨alloc.vec.Vec.new _⟩⟩, by simp [PruningInitialized.new, join_map.JoinMap.new],
    by simp [Valid, Sorted], by simp [view, lookup]⟩

omit [LinearOrder N] in
theorem pruning_is_seen_by_refines (lawfulA : LawfulOrd inst.corecmpOrdInst) (p : PruningInitialized N A)
    (va : Valid (.Initialized p)) (node : A) :
    ∃ answer, PruningInitialized.is_seen_by inst p node = ok answer ∧
      (answer = true ↔ lookup p.seen.entries.val node ≠ ⊥) := by
  obtain ⟨answer, hg, hr⟩ := JoinMap.get_ok inst.corecmpOrdInst inst.corecloneCloneInst
    seen.Seen.Insts.CoreCmpOrd seen.Seen.Insts.CoreMarkerCopy lawfulA p.seen va node
  exact ⟨answer.isSome, by simp [PruningInitialized.is_seen_by, hg], by rw [← hr]; cases answer <;> simp [Spec.read]⟩

/- `isObsolete` (`PruningState.scala:36`). -/
theorem pruning_is_obsolete_refines (p : pruning_performed.PruningPerformed) (now : I64) :
    pruning_performed.PruningPerformed.is_obsolete p now = ok (decide (p.obsolete_time.val ≤ now.val)) := rfl

end Pruning

end DistributedDataDomain.Decisions
