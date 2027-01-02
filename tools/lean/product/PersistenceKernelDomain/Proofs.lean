/- Proofs about `fraktor-persistence-domain` (#940) against Apache Pekko v2.0.0 persistence semantics. -/
import PersistenceKernelDomain.Types
import PersistenceKernelDomain.Funs

namespace PersistenceKernelDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_domain
open event_sourcing.persist_refusal event_sourcing.sequence_nr event_sourcing.snapshot_selection_criteria event_sourcing.recovery
open clear_generation durable_state_revision
open at_least_once_delivery.delivery_window at_least_once_delivery.redelivery_policy
open effector.effector_phase effector.effector_event effector.command_decision
open effector.eventsourced_mode effector.stash_overflow_strategy
open journal.replay_filter_bounds journal.replay_filter_config_error
open journal.replay_session journal.response_order journal.stored_numbers
open slice.persistence_id_hash slice.slice_ranges
open offset_sequence plugin_selection

private theorem u64_saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

private theorem u64_saturating_add_val (x y : U64) :
    (core.num.U64.saturating_add x y).val = min U64.max (x.val + y.val) := by
  simp only [core.num.U64.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  have hmax : UScalar.max .U64 = U64.max := by scalar_tac
  rw [hmax]
  have hlt : U64.max < 2 ^ UScalarTy.numBits .U64 := by scalar_tac
  exact Nat.mod_eq_of_lt (lt_of_le_of_lt (Nat.min_le_left _ _) hlt)

/- `SequenceNr::next` advances by exactly one and has no successor exactly at `u64::MAX`. -/
theorem sequence_nr_next_spec (s : SequenceNr) :
    SequenceNr.next s ⦃ r => (r = none ↔ s.raw.val = U64.max) ∧
      ∀ n, r = some n → n.raw.val = s.raw.val + 1 ∧ s.raw.val < n.raw.val ⦄ := by
  unfold SequenceNr.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec s.raw 1#u64
  cases h : U64.checked_add s.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
    refine ⟨by scalar_tac, ?_⟩
    intro n hn
    subst hn
    exact ⟨by scalar_tac, by scalar_tac⟩

/- A snapshot matches exactly within its inclusive bounds (`SnapshotProtocol.scala:189-191`). -/
theorem criteria_matches_spec (c : SnapshotSelectionCriteria) (s t : U64) :
    SnapshotSelectionCriteria.matches c s t ⦃ r =>
      r = true ↔ (c.min_sequence_nr.val ≤ s.val ∧ s.val ≤ c.max_sequence_nr.val ∧
        c.min_timestamp.val ≤ t.val ∧ t.val ≤ c.max_timestamp.val) ⦄ := by
  unfold SnapshotSelectionCriteria.matches
  split_ifs <;> simp only [WP.spec_ok, decide_eq_true_eq, Bool.false_eq_true, false_iff] <;>
    scalar_tac

/- `limit` lowers the sequence upper bound to `min(max, bound)` and keeps the other bounds. -/
theorem criteria_limit_spec (c : SnapshotSelectionCriteria) (bound : U64) :
    SnapshotSelectionCriteria.limit c bound ⦃ c' =>
      c'.max_sequence_nr.val = min c.max_sequence_nr.val bound.val ∧
      c'.max_timestamp = c.max_timestamp ∧ c'.min_sequence_nr = c.min_sequence_nr ∧
      c'.min_timestamp = c.min_timestamp ⦄ := by
  unfold SnapshotSelectionCriteria.limit SnapshotSelectionCriteria.new
  split_ifs <;> simp <;> scalar_tac

/- `NONE` matches no saved snapshot: saved snapshots carry a sequence number of at least `1`. -/
theorem none_criteria_matches_no_saved_snapshot (s t : U64) (hs : 0 < s.val) :
    (do let c ← SnapshotSelectionCriteria.NONE; SnapshotSelectionCriteria.matches c s t)
      ⦃ r => r = false ⦄ := by
  unfold SnapshotSelectionCriteria.NONE SnapshotSelectionCriteria.new SnapshotSelectionCriteria.matches
  have h : s.val ≠ 0 := by scalar_tac
  simp [h]

/- Recovery never loads a snapshot beyond its replay upper bound (`SnapshotStore.scala:55`). -/
theorem recovery_snapshot_within_replay_bound (r : Recovery) :
    Recovery.snapshot_criteria r ⦃ c =>
      ∀ bound, Recovery.to_sequence_nr r = ok bound → c.max_sequence_nr.val ≤ bound.val ⦄ := by
  cases r <;>
    simp only [Recovery.snapshot_criteria, Recovery.from_snapshot, Recovery.to_sequence_nr,
      SnapshotSelectionCriteria.LATEST, SnapshotSelectionCriteria.NONE,
      SnapshotSelectionCriteria.limit, SnapshotSelectionCriteria.new, bind_ok] <;>
    split_ifs <;> simp only [WP.spec_ok, ok.injEq] <;> intro bound hbound <;> subst hbound <;>
    scalar_tac

/- `Recovery::None` replays nothing and loads no saved snapshot (`PersistentActor.scala:112`);
`Recovery::Default` loads with `LATEST` and bounds neither replay length nor sequence. -/
theorem recovery_none_and_default_bounds :
    Recovery.to_sequence_nr Recovery.None = ok 0#u64 ∧
    Recovery.to_sequence_nr Recovery.Default = ok core.num.U64.MAX ∧
    Recovery.replay_max Recovery.Default = ok core.num.U64.MAX ∧
    Recovery.snapshot_criteria Recovery.None ⦃ c => c.max_sequence_nr.val = 0 ∧ c.max_timestamp.val = 0 ⦄ ∧
    Recovery.snapshot_criteria Recovery.Default ⦃ c =>
      c.max_sequence_nr.val = U64.max ∧ c.max_timestamp.val = U64.max ∧
      c.min_sequence_nr.val = 0 ∧ c.min_timestamp.val = 0 ⦄ := by
  refine ⟨rfl, rfl, rfl, ?_, ?_⟩ <;>
    simp [Recovery.snapshot_criteria, Recovery.from_snapshot, Recovery.to_sequence_nr,
      SnapshotSelectionCriteria.LATEST, SnapshotSelectionCriteria.NONE, SnapshotSelectionCriteria.new,
      SnapshotSelectionCriteria.limit, core.num.U64.MAX, U64.max_eq, U64.rMax]

/- A write is accepted exactly for the stored revision plus one (`DurableStateUpdateStore.scala:50-63`). -/
theorem revision_accepts_only_successor (current proposed : DurableStateRevision) :
    DurableStateRevision.accepts current proposed ⦃ b =>
      b = true ↔ proposed.raw.val = current.raw.val + 1 ⦄ := by
  unfold DurableStateRevision.accepts
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac
  | some expected =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_true_eq]
    constructor
    · intro he
      subst he
      scalar_tac
    · intro hv
      exact UScalar.eq_of_val_eq (by scalar_tac)

/- A stale write, naming the stored revision or an older one, is rejected. -/
theorem revision_rejects_stale (current proposed : DurableStateRevision)
    (hstale : proposed.raw.val ≤ current.raw.val) :
    DurableStateRevision.accepts current proposed ⦃ b => b = false ⦄ := by
  unfold DurableStateRevision.accepts
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none => simp
  | some expected =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_false_iff_not]
    intro he
    subst he
    scalar_tac

/- The successor revision is strictly greater and is the one a write must name. -/
theorem revision_next_is_accepted (current : DurableStateRevision) :
    DurableStateRevision.next current ⦃ r =>
      ∀ n, r = some n → current.raw.val < n.raw.val ∧ DurableStateRevision.accepts current n = ok true ⦄ := by
  unfold DurableStateRevision.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none => simp
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok]
    intro n hn
    cases hn
    refine ⟨by scalar_tac, ?_⟩
    simp [DurableStateRevision.accepts, lift, h]

/- `next` counts each clear once and has no successor exactly at `u64::MAX`. -/
theorem clear_generation_next_spec (g : ClearGeneration) :
    ClearGeneration.next g ⦃ r => (r = none ↔ g.raw.val = U64.max) ∧
      ∀ n, r = some n → n.raw.val = g.raw.val + 1 ⦄ := by
  unfold ClearGeneration.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec g.raw 1#u64
  cases h : U64.checked_add g.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
    refine ⟨by scalar_tac, ?_⟩
    intro n hn
    subst hn
    scalar_tac

/- Pekko's store has a write when the call returns (`PersistenceTestKitDurableStateStore.scala:81-88`),
so a write survives exactly when the last clear of the store and the last clear of its persistence id
(`PersistenceTestKitDurableStateStore.scala:56-62`) both came no later than its beginning. -/
theorem clear_overtakes_iff_later (begun all id : ClearGeneration) :
    ClearGeneration.is_overtaken begun all id ⦃ r =>
      r = false ↔ max all.raw.val id.raw.val ≤ begun.raw.val ⦄ := by
  unfold ClearGeneration.is_overtaken
  split_ifs <;> simp <;> scalar_tac

/- The clear that follows the beginning of a write overtakes it, whether it clears the store or the
persistence id, and whatever the other clear was. -/
theorem next_clear_overtakes_open_write (begun other : ClearGeneration) :
    ClearGeneration.next begun ⦃ r => ∀ n, r = some n →
      ClearGeneration.is_overtaken begun n other = ok true ∧
      ClearGeneration.is_overtaken begun other n = ok true ⦄ := by
  apply WP.spec_mono (clear_generation_next_spec begun)
  intro r hr n hn
  have hlt := hr.2 n hn
  constructor
  · have h : begun.raw < n.raw := by scalar_tac
    simp [ClearGeneration.is_overtaken, h]
  · have h : begun.raw < n.raw := by scalar_tac
    simp [ClearGeneration.is_overtaken, h]

/- A write that begins at the current generation is not overtaken by any clear up to then. This
includes a store that was never cleared, and the generation `u64::MAX`. -/
theorem past_clears_spare_new_write (current all id : ClearGeneration)
    (hall : all.raw.val ≤ current.raw.val) (hid : id.raw.val ≤ current.raw.val) :
    ClearGeneration.is_overtaken current all id ⦃ r => r = false ⦄ := by
  apply WP.spec_mono (clear_overtakes_iff_later current all id)
  intro r hr
  exact hr.mpr (Nat.max_le.mpr ⟨hall, hid⟩)

/- After a clear of the whole store, the older clears of single persistence ids decide nothing, so the
store may forget them (`PersistenceTestKitDurableStateStore.scala:56-58`). -/
theorem clear_all_dominates_older_clears (begun all id never : ClearGeneration)
    (hid : id.raw.val ≤ all.raw.val) (hnever : never.raw.val = 0) :
    ClearGeneration.is_overtaken begun all id = ClearGeneration.is_overtaken begun all never := by
  have hn : ¬ begun.raw < never.raw := by scalar_tac
  unfold ClearGeneration.is_overtaken
  split_ifs with h
  · rfl
  · have hi : ¬ begun.raw < id.raw := by scalar_tac
    simp [hi, hn]

/- An overtaken write stays overtaken by later clears, and so does every write that began earlier. -/
theorem overtaken_is_monotone (begun earlier all all' id id' : ClearGeneration)
    (hbegun : earlier.raw.val ≤ begun.raw.val) (hall : all.raw.val ≤ all'.raw.val)
    (hid : id.raw.val ≤ id'.raw.val)
    (h : ClearGeneration.is_overtaken begun all id = ok true) :
    ClearGeneration.is_overtaken earlier all' id' = ok true := by
  unfold ClearGeneration.is_overtaken at h ⊢
  split_ifs at h ⊢ <;> simp_all <;> scalar_tac

/- A new window has issued nothing and has zero unconfirmed deliveries. -/
theorem window_new_invariant (max : U64) :
    DeliveryWindow.new max ⦃ w =>
      w.last_delivery_id.val = 0 ∧ w.unconfirmed.val = 0 ∧ w.max_unconfirmed = max ⦄ := by
  simp [DeliveryWindow.new]

/- `restore` takes the snapshot as-is for every `(last, unconfirmed, max)`, including when
`unconfirmed > last` or `unconfirmed > max` (`AtLeastOnceDelivery.scala:371-377`). -/
theorem window_restore_spec (last unconfirmed max : U64) :
    DeliveryWindow.restore last unconfirmed max ⦃ w =>
      w.last_delivery_id = last ∧ w.unconfirmed = unconfirmed ∧ w.max_unconfirmed = max ⦄ := by
  simp [DeliveryWindow.restore]

/- `deliver_with_existing` refuses exactly at the cap or at `u64::MAX`, advances `last_delivery_id`
by one, keeps `unconfirmed` when replacing an existing entry, and increments `unconfirmed` by one
otherwise (`AtLeastOnceDelivery.scala:263-288`). -/
theorem deliver_with_existing_spec (w : DeliveryWindow) (replaces : Bool) :
    DeliveryWindow.deliver_with_existing w replaces ⦃ r =>
      (r = none ↔ (w.max_unconfirmed.val ≤ w.unconfirmed.val ∨ w.last_delivery_id.val = U64.max)) ∧
      ∀ w', r = some w' → w'.last_delivery_id.val = w.last_delivery_id.val + 1 ∧
        w'.unconfirmed.val = (if replaces then w.unconfirmed.val else w.unconfirmed.val + 1) ∧
        w'.max_unconfirmed = w.max_unconfirmed ⦄ := by
  unfold DeliveryWindow.deliver_with_existing
  by_cases hcap : w.unconfirmed ≥ w.max_unconfirmed
  · simp only [hcap, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true,
      and_true]
    left
    scalar_tac
  · simp only [hcap, ↓reduceIte, lift, bind_ok]
    have hspec := U64.checked_add_bv_spec w.last_delivery_id 1#u64
    cases h : U64.checked_add w.last_delivery_id 1#u64 with
    | none =>
      rw [h] at hspec
      simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      right
      scalar_tac
    | some next =>
      rw [h] at hspec
      cases replaces with
      | true =>
        simp only [↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
        refine ⟨by scalar_tac, ?_⟩
        intro w' hw'
        subst hw'
        exact ⟨by scalar_tac, rfl, rfl⟩
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        step as ⟨ i, hi ⟩
        simp only [reduceCtorEq, false_iff, Option.some.injEq]
        refine ⟨by scalar_tac, ?_⟩
        intro w' hw'
        subst hw'
        exact ⟨by scalar_tac, by scalar_tac, rfl⟩

/- `deliver` refuses exactly at the cap or at the last id, and otherwise issues the id one above the
last one and increments `unconfirmed` by one (`AtLeastOnceDelivery.scala:263-277`). -/
theorem deliver_spec (w : DeliveryWindow) :
    DeliveryWindow.deliver w ⦃ r =>
      (r = none ↔ (w.max_unconfirmed.val ≤ w.unconfirmed.val ∨ w.last_delivery_id.val = U64.max)) ∧
      ∀ w', r = some w' → w'.last_delivery_id.val = w.last_delivery_id.val + 1 ∧
        w'.unconfirmed.val = w.unconfirmed.val + 1 ∧ w'.max_unconfirmed = w.max_unconfirmed ⦄ := by
  unfold DeliveryWindow.deliver
  simpa using deliver_with_existing_spec w false

/- `deliver` never goes over the cap. -/
theorem deliver_preserves_invariant (w w' : DeliveryWindow)
    (h : DeliveryWindow.deliver w = ok (some w')) :
    w'.unconfirmed.val ≤ w'.max_unconfirmed.val := by
  have hs := deliver_spec w
  rw [h] at hs
  simp only [WP.spec_ok, reduceCtorEq, false_iff] at hs
  have ⟨_, hu, hm⟩ := hs.2 w' rfl
  have hcap := hs.1
  simp only [not_or, Nat.not_le] at hcap
  rw [hm]
  scalar_tac

/- `confirm` counts a delivery as confirmed whenever it is present in the unconfirmed table (even if
its id is `0` or exceeds `last_delivery_id` after restoring a snapshot); a duplicate or unknown id
leaves the window unchanged (`AtLeastOnceDelivery.scala:309-315`). -/
theorem confirm_spec (w : DeliveryWindow) (id : U64) (pending : Bool) :
    DeliveryWindow.confirm w id pending ⦃ r =>
      (r = none ↔ (pending = false ∨ w.unconfirmed.val = 0)) ∧
      ∀ w', r = some w' → w'.unconfirmed.val + 1 = w.unconfirmed.val ∧
        w'.last_delivery_id = w.last_delivery_id ∧ w'.max_unconfirmed = w.max_unconfirmed ⦄ := by
  unfold DeliveryWindow.confirm
  cases pending
  · simp
  · by_cases hu : w.unconfirmed = 0#u64
    · simp [hu]
    · simp only [ne_eq, hu, not_false_eq_true, bne_iff_ne, ↓reduceIte]
      step as ⟨ i, hi ⟩
      simp only [reduceCtorEq, false_iff, Option.some.injEq]
      refine ⟨by scalar_tac, ?_⟩
      intro w' hw'
      subst hw'
      exact ⟨by scalar_tac, rfl, rfl⟩

/- A duplicate confirm is a no-op: once the caller's table dropped the id, confirming it again
returns `none`. -/
theorem confirm_is_idempotent (w : DeliveryWindow) (id : U64) :
    DeliveryWindow.confirm w id false = ok none := by
  simp [DeliveryWindow.confirm]

/- `confirm` strictly decreases `unconfirmed` and keeps `last_delivery_id` and `max_unconfirmed`. -/
theorem confirm_preserves_invariant (w w' : DeliveryWindow) (id : U64) (pending : Bool)
    (h : DeliveryWindow.confirm w id pending = ok (some w')) :
    w'.unconfirmed.val < w.unconfirmed.val ∧ w'.last_delivery_id = w.last_delivery_id := by
  have hs := confirm_spec w id pending
  rw [h] at hs
  simp only [WP.spec_ok] at hs
  have ⟨hu, hl, _⟩ := hs.2 w' rfl
  exact ⟨by scalar_tac, hl⟩

/- A delivery that was never sent is overdue at any time, and any other exactly when its interval has
passed since it was sent (`AtLeastOnceDelivery.scala:323-330`); a tick redelivers below the burst limit and warns at
exactly the configured attempt (`AtLeastOnceDelivery.scala:330-336`). -/
theorem redelivery_policy_spec (p : RedeliveryPolicy) (sent_at now n : U64) :
    RedeliveryPolicy.is_overdue p none now ⦃ b => b = true ⦄ ∧
    RedeliveryPolicy.is_overdue p (some sent_at) now ⦃ b =>
      b = true ↔ sent_at.val + p.redeliver_interval.val ≤ now.val ⦄ ∧
    RedeliveryPolicy.within_burst p n ⦃ b => b = true ↔ n.val < p.burst_limit.val ⦄ ∧
    RedeliveryPolicy.warns_at p n ⦃ b => b = true ↔ n = p.warn_after_attempts ⦄ := by
  refine ⟨by simp [RedeliveryPolicy.is_overdue], ?_, by simp [RedeliveryPolicy.within_burst], by simp [RedeliveryPolicy.warns_at]⟩
  unfold RedeliveryPolicy.is_overdue
  simp only [lift, bind_ok]
  have hspec := U64.checked_sub_bv_spec now p.redeliver_interval
  cases h : U64.checked_sub now p.redeliver_interval with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac
  | some deadline =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_true_eq]
    scalar_tac

/- Phases where a stop was requested; once entered, no event leaves them. -/
def StopPending : EffectorPhase → Prop
  | .Recovering s | .Persisting s => s = true
  | .Ready => False
  | .Draining | .Stopping | .Stopped => True

/- A write starts only where commands are handled, never during a recovery or another write, and it
keeps a requested stop (`Running.scala:719-728,882-890`). -/
theorem persist_starts_only_from_ready (p : EffectorPhase) (n : U64) :
    EffectorPhase.on_event p EffectorEvent.PersistStarted n ⦃ r =>
      ∀ q, r = some q →
        (p = EffectorPhase.Ready ∧ q = EffectorPhase.Persisting false) ∨
        (p = EffectorPhase.Draining ∧ q = EffectorPhase.Persisting true) ⦄ := by
  cases p <;> simp [EffectorPhase.on_event]

/- `Stopped` is terminal, and `Stopped` is reached only from `Stopping`. -/
theorem stopped_is_terminal (p : EffectorPhase) (e : EffectorEvent) (n : U64) :
    EffectorPhase.on_event EffectorPhase.Stopped e n = ok none ∧
    EffectorPhase.on_event p e n ⦃ r =>
      r = some EffectorPhase.Stopped → p = EffectorPhase.Stopping ∧ e = EffectorEvent.Terminated ⦄ := by
  cases p <;> cases e <;> simp [EffectorPhase.on_event] <;> split_ifs <;> simp

/- A requested stop is never forgotten: no event returns the effector to `Ready`. -/
theorem stop_request_is_kept (p : EffectorPhase) (e : EffectorEvent) (n : U64) (hp : StopPending p) :
    EffectorPhase.on_event p e n ⦃ r => ∀ q, r = some q → StopPending q ⦄ := by
  cases p <;> cases e <;> simp_all [StopPending, EffectorPhase.on_event] <;> split_ifs <;> simp

/- The effector begins to stop only while no command waits in the stash
(`Running.scala:287-290,1020-1023`, `ReplayingEvents.scala:307-331`). -/
theorem stop_waits_for_the_stash (p : EffectorPhase) (e : EffectorEvent) (n : U64)
    (running : p ≠ EffectorPhase.Stopping) :
    EffectorPhase.on_event p e n ⦃ r => r = some EffectorPhase.Stopping → n.val = 0 ⦄ := by
  cases p <;> cases e <;> simp_all [EffectorPhase.on_event] <;> split_ifs <;> simp_all

/- Work that completes with a stop pending ends in the stop exactly when the stash is empty, and
otherwise goes on with the stash (`Running.scala:1020-1023`, `StashManagement.scala:75-88`). -/
theorem completed_work_drains_the_stash (n : U64) :
    let next := if n.val = 0 then EffectorPhase.Stopping else EffectorPhase.Draining
    EffectorPhase.on_event (EffectorPhase.Recovering true) EffectorEvent.RecoveryCompleted n = ok (some next) ∧
    EffectorPhase.on_event (EffectorPhase.Persisting true) EffectorEvent.PersistCompleted n = ok (some next) ∧
    EffectorPhase.on_event EffectorPhase.Draining EffectorEvent.CommandHandled n = ok (some next) := by
  have zero : n = 0#u64 ↔ n.val = 0 := ⟨fun h => by simp [h], fun h => UScalar.eq_of_val_eq (h.trans (by simp))⟩
  by_cases h : n.val = 0 <;> simp [EffectorPhase.on_event, zero, h]

/- `Ready` and `Draining` handle commands; recovery and writes stash below the capacity and overflow at
it; every other phase with a pending stop discards (`StashManagement.scala:43-88`,
`Running.scala:758-765`). -/
theorem command_gate_spec (p : EffectorPhase) (n c : U64) :
    EffectorPhase.on_command p n c ⦃ d =>
      (d = CommandDecision.Handle ↔ p = EffectorPhase.Ready ∨ p = EffectorPhase.Draining) ∧
      (d = CommandDecision.Stash → n.val < c.val) ∧
      (d = CommandDecision.Overflow → c.val ≤ n.val) ∧
      (d = CommandDecision.Discard ↔ StopPending p ∧ p ≠ EffectorPhase.Draining) ⦄ := by
  cases p <;> simp only [EffectorPhase.on_command, StopPending] <;> (try split_ifs) <;> simp_all

/- Classic FIFO command admission (`Eventsourced.scala:280-313`, `Stash.scala:148-186`):
- `Handle` iff `Ready` with an empty stash (`n = 0`);
- `Discard` iff a stop is pending (`StopPending p`);
- `Stash` iff `Ready` with a non-empty stash or actively recovering/persisting, and either unbounded
  (`cap = none`) or strictly below capacity (`n < c`);
- `Overflow` iff `Ready` with a non-empty stash or actively recovering/persisting, and bounded at or
  above capacity (`cap = some c` with `c ≤ n`). -/
theorem command_with_backlog_gate_spec (p : EffectorPhase) (n : U64) (cap : Option U64) :
    EffectorPhase.on_command_with_backlog p n cap ⦃ d =>
      (d = CommandDecision.Handle ↔ p = EffectorPhase.Ready ∧ n.val = 0) ∧
      (d = CommandDecision.Discard ↔ StopPending p) ∧
      (d = CommandDecision.Stash ↔
        ((p = EffectorPhase.Ready ∧ 0 < n.val) ∨
          p = EffectorPhase.Recovering false ∨
          p = EffectorPhase.Persisting false) ∧
        ∀ c, cap = some c → n.val < c.val) ∧
      (d = CommandDecision.Overflow ↔
        ((p = EffectorPhase.Ready ∧ 0 < n.val) ∨
          p = EffectorPhase.Recovering false ∨
          p = EffectorPhase.Persisting false) ∧
        ∃ c, cap = some c ∧ c.val ≤ n.val) ⦄ := by
  cases p with
  | Recovering b =>
    cases b with
    | true =>
      simp [EffectorPhase.on_command_with_backlog, StopPending]
    | false =>
      cases cap with
      | none =>
        simp [EffectorPhase.on_command_with_backlog, StopPending]
      | some c =>
        unfold EffectorPhase.on_command_with_backlog
        simp only [StopPending, Bool.false_eq_true, ↓reduceIte]
        split_ifs with hlt
        · simp only [WP.spec_ok, reduceCtorEq, false_and, iff_false, false_iff, true_iff, not_false_eq_true,
            Option.some.injEq, forall_eq', exists_eq_left', or_true, true_or, true_and]
          exact ⟨by scalar_tac, fun hle => by scalar_tac⟩
        · simp only [WP.spec_ok, reduceCtorEq, false_and, iff_false, false_iff, true_iff, not_false_eq_true,
            Option.some.injEq, forall_eq', exists_eq_left', or_true, true_or, true_and]
          exact ⟨fun hlt' => by scalar_tac, by scalar_tac⟩
  | Ready =>
    unfold EffectorPhase.on_command_with_backlog
    simp only [StopPending]
    split_ifs with hz
    · have hzv : n.val = 0 := by simp [hz]
      simp [hzv]
    · have hpos : 0 < n.val := by
        have hne : n.val ≠ 0 := fun h => hz (UScalar.eq_of_val_eq (h.trans (by simp)))
        scalar_tac
      have hne0 : n.val ≠ 0 := by scalar_tac
      cases cap with
      | none =>
        simp [hpos, hne0]
      | some c =>
        dsimp only
        split_ifs with hlt
        · simp only [WP.spec_ok, reduceCtorEq, hpos, hne0, and_false, iff_false, false_iff, true_iff,
            not_false_eq_true, Option.some.injEq, forall_eq', exists_eq_left', true_and, true_or]
          exact ⟨by scalar_tac, fun hle => by scalar_tac⟩
        · simp only [WP.spec_ok, reduceCtorEq, hpos, hne0, and_false, iff_false, false_iff, true_iff,
            not_false_eq_true, Option.some.injEq, forall_eq', exists_eq_left', true_and, true_or]
          exact ⟨fun hlt' => by scalar_tac, by scalar_tac⟩
  | Persisting b =>
    cases b with
    | true =>
      simp [EffectorPhase.on_command_with_backlog, StopPending]
    | false =>
      cases cap with
      | none =>
        simp [EffectorPhase.on_command_with_backlog, StopPending]
      | some c =>
        unfold EffectorPhase.on_command_with_backlog
        simp only [StopPending, Bool.false_eq_true, ↓reduceIte]
        split_ifs with hlt
        · simp only [WP.spec_ok, reduceCtorEq, false_and, iff_false, false_iff, true_iff, not_false_eq_true,
            Option.some.injEq, forall_eq', exists_eq_left', or_true, true_and]
          exact ⟨by scalar_tac, fun hle => by scalar_tac⟩
        · simp only [WP.spec_ok, reduceCtorEq, false_and, iff_false, false_iff, true_iff, not_false_eq_true,
            Option.some.injEq, forall_eq', exists_eq_left', or_true, true_and]
          exact ⟨fun hlt' => by scalar_tac, by scalar_tac⟩
  | Draining =>
    simp [EffectorPhase.on_command_with_backlog, StopPending]
  | Stopping =>
    simp [EffectorPhase.on_command_with_backlog, StopPending]
  | Stopped =>
    simp [EffectorPhase.on_command_with_backlog, StopPending]

/- An unbounded stash (`cap = none`) never overflows in any phase, even at `u64::MAX` (`Stash.scala:148-186`). -/
theorem command_with_backlog_unbounded_never_overflows (p : EffectorPhase) (n : U64) :
    EffectorPhase.on_command_with_backlog p n none ⦃ d => d ≠ CommandDecision.Overflow ⦄ := by
  cases p <;> simp only [EffectorPhase.on_command_with_backlog] <;> (try split_ifs) <;> simp

/- Only `StashOverflowStrategy::Fail` stops the actor on overflow; `Discard` and `Reply` preserve
the current phase (`Eventsourced.scala:222-235`, `persistence/src/main/resources/reference.conf:20-23`). -/
theorem stash_overflow_strategy_spec (p : EffectorPhase) (s : StashOverflowStrategy) :
    StashOverflowStrategy.stops_actor s ⦃ stops => stops = true ↔ s = StashOverflowStrategy.Fail ⦄ ∧
    EffectorPhase.on_stash_overflow p s ⦃ p' =>
      (s = StashOverflowStrategy.Fail → p' = EffectorPhase.Stopped) ∧
      (s ≠ StashOverflowStrategy.Fail → p' = p) ⦄ := by
  cases s <;>
    simp [StashOverflowStrategy.stops_actor, EffectorPhase.on_stash_overflow, bind_ok]

/- Classic `stash-capacity` interprets every non-positive `i64` (`I64.min..=0`) as unbounded (`none`)
and every positive `i64` (`1..=I64.max`) as an exact positive `u64` bound
(`Stash.scala:148-186`). -/
theorem classic_stash_capacity_spec (limit : I64) :
    EffectorPhase.classic_stash_capacity limit ⦃ r =>
      (r = none ↔ limit.val ≤ 0) ∧
      ∀ c, r = some c → 0 < c.val ∧ (c.val : Int) = limit.val ⦄ := by
  unfold EffectorPhase.classic_stash_capacity
  split_ifs with hle
  · simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  · have hpos : 0 < limit.val := by scalar_tac
    have hbounds : 0 ≤ limit.val ∧ limit.val ≤ UScalar.max .U64 := by scalar_tac
    have hcast := IScalar.hcast_inBounds_spec .U64 limit hbounds
    simp only [lift, bind_ok, WP.spec_ok] at hcast ⊢
    refine ⟨?_, ?_⟩
    · simp only [reduceCtorEq, false_iff]
      scalar_tac
    · intro c hc
      injection hc with hEq
      subst hEq
      exact ⟨by scalar_tac, hcast⟩

/- A response is delivered only right after its predecessor (`AsyncWriteJournal.scala:591-594`). So none is
skipped, and none comes twice. -/
theorem response_deliver_spec (o : ResponseOrder) (n : U64) :
    ResponseOrder.deliver o n ⦃ r => (r = none ↔ n.val ≠ o.delivered.val + 1) ∧
      ∀ o', r = some o' → o'.delivered = n ⦄ := by
  unfold ResponseOrder.deliver ResponseOrder.awaited
  simp only [bind_ok]
  have hspec := U64.checked_add_bv_spec o.delivered 1#u64
  cases h : U64.checked_add o.delivered 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  | some awaited =>
    rw [h] at hspec
    have hv : awaited.val = o.delivered.val + 1 := by scalar_tac
    by_cases ha : awaited = n
    · subst ha
      simp only [↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
      refine ⟨fun hn => hn hv, ?_⟩
      intro o' ho
      subst ho
      rfl
    · simp only [ha, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      exact fun hn => ha (UScalar.eq_of_val_eq (hv.trans hn.symm))

/- The first response has the number 1 (`AsyncWriteJournal.scala:583`). -/
theorem response_order_starts_at_one :
    ResponseOrder.new ⦃ o => o.delivered.val = 0 ⦄ := by
  simp [ResponseOrder.new]

/- A replay in batches ends at the lower of the requested and the highest number. There is nothing to replay
when that is 0 or below the first number, or when no event is asked for (`AsyncWriteJournal.scala:380-388`). -/
theorem replay_session_new_spec (first last limit highest : U64) :
    ReplaySession.new first last limit highest ⦃ r =>
      (r = none ↔ (min last.val highest.val = 0 ∨ min last.val highest.val < first.val ∨ limit.val = 0)) ∧
      ∀ s, r = some s → s.next = first ∧ s.to.val = min last.val highest.val ∧ s.remaining = limit ∧
        s.awaiting_ack = false ⦄ := by
  have hto : ∃ u : U64, u.val = min last.val highest.val ∧
      (if last < highest then ok last else ok highest : Result U64) = ok u := by
    by_cases hlt : last < highest
    · exact ⟨last, by scalar_tac, by simp only [hlt, ↓reduceIte]⟩
    · exact ⟨highest, by scalar_tac, by simp only [hlt, ↓reduceIte]⟩
  obtain ⟨u, hu, he⟩ := hto
  unfold ReplaySession.new
  rw [he]
  simp only [bind_ok]
  rw [← hu]
  by_cases h0 : u = 0#u64
  · simp only [h0, ↓reduceIte]
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    exact Or.inl (by simp)
  · simp only [h0, ↓reduceIte]
    have hv : u.val ≠ 0 := fun h => h0 (UScalar.eq_of_val_eq (h.trans (by simp)))
    by_cases h1 : first > u
    · simp only [h1, ↓reduceIte]
      have hf : u.val < first.val := by scalar_tac
      simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      exact Or.inr (Or.inl hf)
    · simp only [h1, ↓reduceIte]
      have hf : ¬ u.val < first.val := by scalar_tac
      by_cases h2 : limit = 0#u64
      · simp only [h2, ↓reduceIte]
        simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
        exact Or.inr (Or.inr (by simp))
      · simp only [h2, ↓reduceIte]
        have hl : limit.val ≠ 0 := fun h => h2 (UScalar.eq_of_val_eq (h.trans (by simp)))
        simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
        refine ⟨fun hc => hc.elim hv (fun hc => hc.elim hf hl), ?_⟩
        intro s hs
        subst hs
        exact ⟨rfl, rfl, rfl, rfl⟩

/- A batch covers `batch_size` numbers, but never goes beyond the replay, and its end does not overflow
(`AsyncWriteJournal.scala:168-174`). -/
theorem replay_batch_end_spec (s : ReplaySession) (batch_size : U64) :
    ReplaySession.batch_end s batch_size ⦃ e =>
      e.val = min s.to.val (s.next.val + (batch_size.val - 1)) ⦄ := by
  unfold ReplaySession.batch_end
  simp only [lift, bind_ok]
  have hsub := u64_saturating_sub_val batch_size 1#u64
  have hadd := u64_saturating_add_val s.next (core.num.U64.saturating_sub batch_size 1#u64)
  have hone : (1#u64).val = 1 := by simp
  have hmax : s.to.val ≤ U64.max := by scalar_tac
  rw [hsub, hone] at hadd
  by_cases h : core.num.U64.saturating_add s.next (core.num.U64.saturating_sub batch_size 1#u64) < s.to
  · simp only [h, ↓reduceIte]
    have hlt : (core.num.U64.saturating_add s.next (core.num.U64.saturating_sub batch_size 1#u64)).val
        < s.to.val := by scalar_tac
    simp only [WP.spec_ok]
    rw [hadd] at hlt ⊢
    scalar_tac
  · simp only [h, ↓reduceIte]
    have hge : s.to.val ≤
        (core.num.U64.saturating_add s.next (core.num.U64.saturating_sub batch_size 1#u64)).val := by
      scalar_tac
    simp only [WP.spec_ok]
    rw [hadd] at hge
    scalar_tac

/- The next batch begins right after the last one, so no number is skipped or read twice. It is within the
replay, asks for no more events than are left, and waits for its acknowledgement. The replay is complete at its
limit or at its last number (`AsyncWriteJournal.scala:391-404`). -/
theorem replay_complete_batch_spec (s : ReplaySession) (batch_end replayed : U64) :
    ReplaySession.complete_batch s batch_end replayed ⦃ r =>
      (r = none ↔ (s.remaining.val ≤ replayed.val ∨ s.to.val ≤ batch_end.val)) ∧
      ∀ s', r = some s' → s'.next.val = batch_end.val + 1 ∧ s'.next.val ≤ s'.to.val ∧ s'.to = s.to ∧
        s'.remaining.val + replayed.val = s.remaining.val ∧ s'.awaiting_ack = true ⦄ := by
  unfold ReplaySession.complete_batch
  simp only [lift, bind_ok]
  have hrem := u64_saturating_sub_val s.remaining replayed
  by_cases h0 : core.num.U64.saturating_sub s.remaining replayed = 0#u64
  · simp only [h0, ↓reduceIte]
    have hv : (0#u64).val = s.remaining.val - replayed.val := by rw [← h0]; exact hrem
    have hz : (0#u64).val = 0 := by simp
    have hle : s.remaining.val ≤ replayed.val := Nat.le_of_sub_eq_zero (hv.symm.trans hz)
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    exact Or.inl hle
  · simp only [h0, ↓reduceIte]
    have hv : ¬ s.remaining.val ≤ replayed.val := fun h =>
      h0 (UScalar.eq_of_val_eq ((hrem.trans (Nat.sub_eq_zero_of_le h)).trans (by simp)))
    by_cases h1 : batch_end ≥ s.to
    · simp only [h1, ↓reduceIte]
      have hle : s.to.val ≤ batch_end.val := by scalar_tac
      simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      exact Or.inr hle
    · simp only [h1, ↓reduceIte]
      have hlt : batch_end.val < s.to.val := by scalar_tac
      have hspec := U64.checked_add_bv_spec batch_end 1#u64
      cases h : U64.checked_add batch_end 1#u64 with
      | none =>
        rw [h] at hspec
        exfalso
        scalar_tac
      | some following =>
        rw [h] at hspec
        have hf : following.val = batch_end.val + 1 := by scalar_tac
        simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
        refine ⟨fun hc => hc.elim hv (Nat.not_le_of_lt hlt), ?_⟩
        intro s' hs
        subst hs
        refine ⟨hf, ?_, rfl, ?_, rfl⟩
        · show following.val ≤ s.to.val
          rw [hf]
          exact hlt
        · show (core.num.U64.saturating_sub s.remaining replayed).val + replayed.val = s.remaining.val
          rw [hrem]
          exact Nat.sub_add_cancel (Nat.le_of_not_le hv)

/- Only an awaited acknowledgement counts, and it changes nothing about what is left to replay
(`AsyncWriteJournal.scala:406-413`). -/
theorem replay_acknowledge_spec (s : ReplaySession) :
    ReplaySession.acknowledge s ⦃ r => (r = none ↔ s.awaiting_ack = false) ∧
      ∀ s', r = some s' → s'.next = s.next ∧ s'.to = s.to ∧ s'.remaining = s.remaining ∧
        s'.awaiting_ack = false ⦄ := by
  unfold ReplaySession.acknowledge
  cases hb : s.awaiting_ack <;> simp

/- A second acknowledgement of the same batch is stale. -/
theorem replay_acknowledged_once (s s' : ReplaySession) (h : ReplaySession.acknowledge s = ok (some s')) :
    ReplaySession.acknowledge s' = ok none := by
  have hs := replay_acknowledge_spec s
  rw [h] at hs
  simp only [WP.spec_ok] at hs
  have hw := (hs.2 s' rfl).2.2.2
  simp [ReplaySession.acknowledge, hw]

/- `ReplayFilterBounds::new` enforces Pekko's strict positivity requirements (`ReplayFilter.scala:40-41`,
`persistence_replay_filter_contract.qnt`: `positiveBoundsOnly`, `zeroConfigRefused`):
- `ZeroWindowSize` iff `window_size = 0`;
- `ZeroMaxOldWriters` iff `window_size > 0` and `max_old_writers = 0`;
- `Ok b` iff both are strictly positive, preserving both bounds. -/
theorem replay_filter_bounds_spec (w m : U64) :
    ReplayFilterBounds.new w m ⦃ r =>
      (r = core.result.Result.Err ReplayFilterConfigError.ZeroWindowSize ↔ w.val = 0) ∧
      (r = core.result.Result.Err ReplayFilterConfigError.ZeroMaxOldWriters ↔ 0 < w.val ∧ m.val = 0) ∧
      (∀ b, r = core.result.Result.Ok b ↔ 0 < w.val ∧ 0 < m.val ∧ b.window_size = w ∧ b.max_old_writers = m) ⦄ := by
  unfold ReplayFilterBounds.new
  by_cases hw : w = 0#u64
  · subst hw
    simp
  · have hw_pos : 0 < w.val := by
      have hne : w.val ≠ 0 := fun h => hw (UScalar.eq_of_val_eq (h.trans (by simp)))
      scalar_tac
    have hw_ne0 : w.val ≠ 0 := by scalar_tac
    by_cases hm : m = 0#u64
    · subst hm
      simp [hw, hw_ne0, hw_pos]
    · have hm_pos : 0 < m.val := by
        have hne : m.val ≠ 0 := fun h => hm (UScalar.eq_of_val_eq (h.trans (by simp)))
        scalar_tac
      have hm_ne0 : m.val ≠ 0 := by scalar_tac
      simp only [hw, hm, ↓reduceIte, WP.spec_ok, reduceCtorEq, hw_ne0, hm_ne0, hw_pos, hm_pos,
        and_false, true_and, core.result.Result.Ok.injEq, iff_false, not_false_eq_true]
      intro b
      constructor
      · intro hb
        subst hb
        exact ⟨rfl, rfl⟩
      · rintro ⟨hbw, hbm⟩
        cases b
        simp only at hbw hbm
        subst hbw
        subst hbm
        rfl

/- Pekko's default replay-filter bounds (`window-size = 100`, `max-old-writers = 10`,
`persistence/src/main/resources/reference.conf:252-253`) are accepted by `ReplayFilterBounds::new`. -/
theorem replay_filter_bounds_default_valid :
    ReplayFilterBounds.new ReplayFilterBounds.DEFAULT.window_size ReplayFilterBounds.DEFAULT.max_old_writers =
      ok (core.result.Result.Ok ReplayFilterBounds.DEFAULT) := by
  simp [ReplayFilterBounds.new, ReplayFilterBounds.DEFAULT]

/- Classic `Eventsourced` cannot persist while recovery is running (`Eventsourced.scala:405,425,455,473,496,512,572-575`),
and `Stopped` neither recovers nor persists. -/
theorem eventsourced_mode_recovery_and_persist_disjoint (m : EventsourcedMode) :
    EventsourcedMode.recovery_running m ⦃ rec =>
      EventsourcedMode.can_persist m ⦃ per =>
        ¬(rec = true ∧ per = true) ∧
        (m = EventsourcedMode.Stopped → rec = false ∧ per = false) ⦄ ⦄ := by
  cases m <;> simp [EventsourcedMode.recovery_running, EventsourcedMode.can_persist]

/- The number that the last one of `count` events gets in Pekko, without a limit. `internalPersist` and
`internalPersistAll` call `nextSequenceNr()` once for each event, and each call adds one to the number of
the event before it (`Eventsourced.scala:357-360,404-414,424-438,454-462,472-484`). `enqueue` and
`enqueueBatch` of `persistence_classic_eventsourced_contract.qnt` number their events in the same way. -/
def numberOfLastEvent (sequenceNr : Nat) : Nat → Nat
  | 0 => sequenceNr
  | count + 1 => numberOfLastEvent sequenceNr count + 1

theorem number_of_last_event_eq (s n : Nat) : numberOfLastEvent s n = s + n := by
  induction n with
  | zero => rfl
  | succ n ih => rw [numberOfLastEvent, ih, Nat.add_assoc]

/- What an actor that may persist gets: a number that fits, or the refusal for one that does not. -/
private theorem last_sequence_nr_when_persisting (m : EventsourcedMode) (s : U64) (c : Usize)
    (hm : m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents) :
    EventsourcedMode.last_sequence_nr_of m s c ⦃ r =>
      (r = core.result.Result.Err PersistRefusal.SequenceNrOverflow ∧
        U64.max < numberOfLastEvent s.val c.val) ∨
      (∃ last, r = core.result.Result.Ok last ∧ last.val = numberOfLastEvent s.val c.val ∧
        numberOfLastEvent s.val c.val ≤ U64.max) ⦄ := by
  have hcan : EventsourcedMode.can_persist m = ok true := by
    rcases hm with h | h <;> subst h <;> rfl
  have hcast : (UScalar.cast .U64 c).val = c.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq .U64 c (by
      rcases System.Platform.numBits_eq with h | h <;> simp [UScalarTy.numBits, h])
  unfold EventsourcedMode.last_sequence_nr_of
  simp only [hcan, bind_ok, ↓reduceIte, lift, number_of_last_event_eq]
  have hspec := U64.checked_add_bv_spec s (UScalar.cast .U64 c)
  cases h : U64.checked_add s (UScalar.cast .U64 c) with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_and, reduceCtorEq, false_and, exists_false, or_false]
    scalar_tac
  | some last =>
    rw [h] at hspec
    simp only [WP.spec_ok, reduceCtorEq, false_and, false_or]
    exact ⟨last, rfl, by scalar_tac, by scalar_tac⟩

/- `persist` and `persistAll` refuse every number of events, also none, as long as `recoveryRunning`
is true (`Eventsourced.scala:404,424,454,472,572-575`; 615, 668 and 765-794 for the three states of the
recovery). `refusedCallsAnswerTest` of `classic_persistence_leftover_drop_boundary.qnt` refuses such calls.
An actor that has stopped persists nothing either. No other state gives this refusal. -/
theorem eventsourced_last_sequence_nr_refuses_iff_not_persisting
    (m : EventsourcedMode) (s : U64) (c : Usize) :
    EventsourcedMode.last_sequence_nr_of m s c ⦃ r =>
      r = core.result.Result.Err PersistRefusal.DuringReplay ↔
        m = EventsourcedMode.WaitingRecoveryPermit ∨ m = EventsourcedMode.RecoveryStarted ∨
        m = EventsourcedMode.Recovering ∨ m = EventsourcedMode.Stopped ⦄ := by
  by_cases hm : m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents
  · refine WP.spec_mono (last_sequence_nr_when_persisting m s c hm) ?_
    rintro r (⟨hr, _⟩ | ⟨last, hr, _⟩) <;> subst hr <;> rcases hm with h | h <;> subst h <;> simp
  · cases m <;> simp [EventsourcedMode.last_sequence_nr_of, EventsourcedMode.can_persist] at hm ⊢

/- An actor that may persist refuses a batch exactly when Pekko's counter would pass `u64::MAX` within it. -/
theorem eventsourced_last_sequence_nr_overflows_iff_above_max
    (m : EventsourcedMode) (s : U64) (c : Usize) :
    EventsourcedMode.last_sequence_nr_of m s c ⦃ r =>
      r = core.result.Result.Err PersistRefusal.SequenceNrOverflow ↔
        (m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents) ∧
        U64.max < numberOfLastEvent s.val c.val ⦄ := by
  by_cases hm : m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents
  · refine WP.spec_mono (last_sequence_nr_when_persisting m s c hm) ?_
    rintro r (⟨hr, h⟩ | ⟨last, hr, _, h⟩) <;> subst hr
    · exact iff_of_true rfl ⟨hm, h⟩
    · exact iff_of_false (by simp) (fun hlt => Nat.not_lt_of_le h hlt.2)
  · cases m <;> simp [EventsourcedMode.last_sequence_nr_of, EventsourcedMode.can_persist] at hm ⊢

/- Every accepted batch ends at the number that Pekko's counter reaches after one step for each event. -/
theorem eventsourced_last_sequence_nr_counts_every_event
    (m : EventsourcedMode) (s : U64) (c : Usize) :
    EventsourcedMode.last_sequence_nr_of m s c ⦃ r =>
      ∀ last, r = core.result.Result.Ok last ↔
        (m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents) ∧
        last.val = numberOfLastEvent s.val c.val ⦄ := by
  by_cases hm : m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents
  · refine WP.spec_mono (last_sequence_nr_when_persisting m s c hm) ?_
    rintro r (⟨hr, h⟩ | ⟨n, hr, hn, _⟩) last <;> subst hr
    · refine iff_of_false (by simp) (fun hl => ?_)
      have hle : last.val ≤ U64.max := by scalar_tac
      exact Nat.not_lt_of_le hle (hl.2 ▸ h)
    · rw [core.result.Result.Ok.injEq]
      exact ⟨fun h => h ▸ ⟨hm, hn⟩, fun h => UScalar.eq_of_val_eq (hn.trans h.2.symm)⟩
  · cases m <;> simp [EventsourcedMode.last_sequence_nr_of, EventsourcedMode.can_persist] at hm ⊢

/- The ends of the range for an actor that may persist. No events keep every number, `u64::MAX` included.
One event gets the next number, which is `1` after `0` and `u64::MAX` after `u64::MAX - 1`. After
`u64::MAX` no event gets one. -/
theorem eventsourced_last_sequence_nr_at_its_bounds
    (m : EventsourcedMode) (s : U64) (c : Usize)
    (hm : m = EventsourcedMode.ProcessingCommands ∨ m = EventsourcedMode.PersistingEvents) :
    EventsourcedMode.last_sequence_nr_of m s c ⦃ r =>
      (c.val = 0 → r = core.result.Result.Ok s) ∧
      (c.val = 1 → s.val = 0 → r = core.result.Result.Ok 1#u64) ∧
      (c.val = 1 → s.val + 1 = U64.max → ∃ last, r = core.result.Result.Ok last ∧ last.val = U64.max) ∧
      (0 < c.val → s.val = U64.max → r = core.result.Result.Err PersistRefusal.SequenceNrOverflow) ⦄ := by
  refine WP.spec_mono (last_sequence_nr_when_persisting m s c hm) ?_
  rintro r (⟨hr, h⟩ | ⟨last, hr, hl, h⟩) <;> subst hr <;> rw [number_of_last_event_eq] at h
  · refine ⟨fun h0 => ?_, fun h1 h0 => ?_, fun h1 h0 => ?_, fun _ _ => rfl⟩ <;> scalar_tac
  · rw [number_of_last_event_eq] at hl
    refine ⟨fun h0 => ?_, fun h1 h0 => ?_, fun h1 h0 => ⟨last, rfl, by scalar_tac⟩, fun h1 h0 => ?_⟩
    · exact congrArg _ (UScalar.eq_of_val_eq (by scalar_tac))
    · exact congrArg _ (UScalar.eq_of_val_eq (by scalar_tac))
    · scalar_tac

/- `EventsourcedMode::next_processing_mode` enters `PersistingEvents` iff at least one stashing
handler invocation is pending, and `ProcessingCommands` otherwise (`Eventsourced.scala:837-841,954-959,989-992`). -/
theorem eventsourced_next_processing_mode_spec (pending : U64) :
    EventsourcedMode.next_processing_mode pending ⦃ mode =>
      (mode = EventsourcedMode.PersistingEvents ↔ 0 < pending.val) ∧
      (mode = EventsourcedMode.ProcessingCommands ↔ pending.val = 0) ⦄ := by
  unfold EventsourcedMode.next_processing_mode
  split_ifs with h
  · have hpos : 0 < pending.val := by scalar_tac
    simp [hpos, Nat.ne_of_gt hpos]
  · have hzero : pending.val = 0 := by scalar_tac
    simp [hzero]

/- Completing one stashing invocation decrements the pending count saturating at 0 (`Eventsourced.scala:979-987`). -/
theorem eventsourced_stashing_complete_decrements (pending : U64) :
    EventsourcedMode.on_stashing_complete pending ⦃ rem =>
      rem.val = pending.val - 1 ∧ (0 < pending.val → rem.val < pending.val) ⦄ := by
  unfold EventsourcedMode.on_stashing_complete
  simp only [WP.spec_ok, u64_saturating_sub_val]
  constructor
  · scalar_tac
  · intro hpos
    scalar_tac

/- `deleteMessages(toSequenceNr)` is allowed iff `toSequenceNr = u64::MAX` (delete all) or
`toSequenceNr <= lastSequenceNr` (`Eventsourced.scala:536-544`). -/
theorem eventsourced_delete_messages_allowed_spec (toSeq lastSeq : U64) :
    EventsourcedMode.delete_messages_allowed toSeq lastSeq ⦃ allowed =>
      allowed = true ↔ toSeq.val = U64.max ∨ toSeq.val ≤ lastSeq.val ⦄ := by
  unfold EventsourcedMode.delete_messages_allowed
  have hmax_val : core.num.U64.MAX.val = U64.max := by
    simp [core.num.U64.MAX, U64.max_eq, U64.rMax]
  by_cases hmax : toSeq = core.num.U64.MAX
  · subst hmax
    simp [hmax_val]
  · have hne : toSeq.val ≠ U64.max := by
      intro hval
      apply hmax
      apply UScalar.eq_of_val_eq
      exact hval.trans hmax_val.symm
    simp only [hmax, ↓reduceIte, WP.spec_ok, decide_eq_true_eq, hne, false_or]
    constructor <;> intro h <;> scalar_tac

/- Internal stash admits a command when unbounded or strictly below capacity, and overflows
at or above capacity (`Eventsourced.scala:222-235`). -/
theorem eventsourced_internal_stash_decision_spec (stashed : U64) (cap : Option U64) :
    EventsourcedMode.internal_stash_decision stashed cap ⦃ d =>
      match cap with
      | none => d = CommandDecision.Stash
      | some c =>
        (d = CommandDecision.Stash ↔ stashed.val < c.val) ∧
        (d = CommandDecision.Overflow ↔ c.val ≤ stashed.val) ⦄ := by
  unfold EventsourcedMode.internal_stash_decision
  cases cap with
  | none => simp
  | some c =>
    dsimp only
    split_ifs with h
    · have hlt : stashed.val < c.val := by scalar_tac
      simp [hlt, Nat.not_le_of_gt hlt]
    · have hge : c.val ≤ stashed.val := by scalar_tac
      simp [hge, Nat.not_lt_of_ge hge]

/- `s[0]*31^(n-1) + ... + s[n-1]`, the documented value of `String.hashCode`, which
`Persistence.scala:470` takes of the persistence id, before it wraps to 32 bits. -/
def idPolynomial : List U16 → Int
  | [] => 0
  | unit :: units => unit.val * 31 ^ units.length + idPolynomial units

/- What the kernel does with the code units of a persistence id. -/
def hashUnits : List U16 → PersistenceIdHash → Result PersistenceIdHash
  | [], h => ok h
  | unit :: units, h => do
    let h ← PersistenceIdHash.with_unit h unit
    hashUnits units h

private theorem hash_with_unit_val (h : PersistenceIdHash) (unit : U16) :
    PersistenceIdHash.with_unit h unit ⦃ h' =>
      h'.value.val = Int.bmod (h.value.val * 31 + unit.val) (2 ^ 32) ⦄ := by
  unfold PersistenceIdHash.with_unit
  simp only [lift, bind_ok, WP.spec_ok]
  have hcast : (UScalar.hcast .I32 unit).val = (unit.val : Int) := by
    have hspec := UScalar.hcast_inBounds_spec .I32 unit (by scalar_tac)
    simpa only [lift, WP.spec_ok] using hspec
  rw [core.num.I32.wrapping_add_val_eq, core.num.I32.wrapping_mul_val_eq, hcast]
  simp

private theorem hash_units_from (units : List U16) : ∀ h : PersistenceIdHash,
    hashUnits units h ⦃ h' =>
      Int.bmod h'.value.val (2 ^ 32) =
        Int.bmod (h.value.val * 31 ^ units.length + idPolynomial units) (2 ^ 32) ⦄ := by
  induction units with
  | nil =>
    intro h
    simp [hashUnits, idPolynomial]
  | cons unit units ih =>
    intro h
    unfold hashUnits
    apply WP.spec_bind (hash_with_unit_val h unit)
    intro h1 h1_val
    apply WP.spec_mono (ih h1)
    intro h2 h2_val
    rw [h2_val, h1_val]
    simp only [idPolynomial, List.length_cons]
    rw [← Int.bmod_add_bmod, ← Int.bmod_mul_bmod, Int.bmod_bmod, Int.bmod_mul_bmod, Int.bmod_add_bmod]
    congr 1
    ring

/- The hash of every persistence id is its `hashCode` (`Persistence.scala:470`), wrapped to 32 bits. -/
theorem persistence_id_hash_spec (units : List U16) :
    hashUnits units PersistenceIdHash.EMPTY ⦃ h =>
      h.value.val = Int.bmod (idPolynomial units) (2 ^ 32) ⦄ := by
  apply WP.spec_mono (hash_units_from units PersistenceIdHash.EMPTY)
  intro h hv
  have hempty : PersistenceIdHash.EMPTY.value.val = 0 := by simp [PersistenceIdHash.EMPTY]
  rw [hempty, Int.zero_mul, Int.zero_add] at hv
  rw [← hv]
  exact (bmod_pow_numBits_eq_of_lt .I32 h.value.val (by scalar_tac) (by scalar_tac)).symm

/- The slice is `math.abs(hashCode % numberOfSlices)` for every hash, `Int.MinValue` too, and always
one of the 1024 slices (`Persistence.scala:462,469-470`). -/
theorem persistence_id_slice_spec (h : PersistenceIdHash) :
    PersistenceIdHash.slice h ⦃ s =>
      (s.val : Int) = |Int.tmod h.value.val 1024| ∧ s.val < 1024 ⦄ := by
  unfold PersistenceIdHash.slice
  apply WP.spec_bind (I32.rem_spec h.value (y := 1024#i32) (by simp))
  intro r hr
  have hmod : (1024#i32 : I32).val = 1024 := by simp
  rw [hmod] at hr
  have hlo : -1024 < r.val := by rw [hr]; exact Int.lt_tmod_of_pos _ (by decide)
  have hhi : r.val < 1024 := by rw [hr]; exact Int.tmod_lt_of_pos _ (by decide)
  rw [← hr]
  by_cases hneg : r < 0#i32
  · simp only [hneg, ↓reduceIte]
    have hnv : r.val < 0 := by scalar_tac
    apply WP.spec_bind (IScalar.neg_step r (by intro he; rw [he] at hlo; simp at hlo; scalar_tac))
    intro n hn
    have hcast := IScalar.hcast_inBounds_spec .Usize n (by scalar_tac)
    simp only [lift, WP.spec_ok] at hcast ⊢
    rw [abs_of_neg hnv]
    exact ⟨by scalar_tac, by scalar_tac⟩
  · simp only [hneg, ↓reduceIte]
    have hnv : 0 ≤ r.val := by scalar_tac
    have hcast := IScalar.hcast_inBounds_spec .Usize r (by scalar_tac)
    simp only [lift, WP.spec_ok] at hcast ⊢
    rw [abs_of_nonneg hnv]
    exact ⟨by scalar_tac, by scalar_tac⟩

/- A number of ranges is accepted exactly when it is a whole number divisor of 1024, for every
number, 0 and those above 1024 too (`Persistence.scala:479-482`). -/
theorem slice_ranges_new_spec (n : Usize) :
    SliceRanges.new n ⦃ r => (r = none ↔ ¬ n.val ∣ 1024) ∧
      ∀ s, r = some s → s.number_of_ranges = n ∧ n.val * s.range_size.val = 1024 ⦄ := by
  have htotal : slice.NUMBER_OF_SLICES.val = 1024 := by simp [slice.NUMBER_OF_SLICES]
  unfold SliceRanges.new
  by_cases h0 : n = 0#usize
  · subst h0
    simp
  · simp only [h0, ↓reduceIte]
    have hn : n.val ≠ 0 := fun h => h0 (UScalar.eq_of_val_eq (h.trans (by simp)))
    apply WP.spec_bind (core.num.Usize.is_multiple_of.spec slice.NUMBER_OF_SLICES n)
    intro b hb
    rw [htotal] at hb
    by_cases hdiv : n.val ∣ 1024
    · have hbt : b = true := by rw [hb]; exact Nat.mod_eq_zero_of_dvd hdiv
      simp only [hbt, ↓reduceIte]
      apply WP.spec_bind (Usize.div_spec slice.NUMBER_OF_SLICES hn)
      intro size hsize
      rw [htotal] at hsize
      simp only [WP.spec_ok, reduceCtorEq, false_iff, not_not, Option.some.injEq]
      refine ⟨hdiv, ?_⟩
      intro s hs
      subst hs
      exact ⟨rfl, by rw [hsize]; exact Nat.mul_div_cancel' hdiv⟩
    · have hbf : ¬ (b = true) := by rw [hb]; exact fun h => hdiv (Nat.dvd_of_mod_eq_zero h)
      simp only [hbf, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      exact hdiv

/- The range `i` is `i * rangeSize until i * rangeSize + rangeSize`, for every accepted number of
ranges and every index, and nothing overflows (`Persistence.scala:483-485`). -/
theorem slice_ranges_bounds_spec (s : SliceRanges) (i : Usize)
    (hs : s.number_of_ranges.val * s.range_size.val = 1024) :
    SliceRanges.bounds s i ⦃ r => (r = none ↔ s.number_of_ranges.val ≤ i.val) ∧
      ∀ first last, r = some (first, last) →
        first.val = i.val * s.range_size.val ∧ last.val + 1 = first.val + s.range_size.val ∧
        last.val < 1024 ⦄ := by
  unfold SliceRanges.bounds
  by_cases h : i ≥ s.number_of_ranges
  · simp only [h, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  · simp only [h, ↓reduceIte]
    have hi : i.val < s.number_of_ranges.val := by scalar_tac
    have hsize : 0 < s.range_size.val := by
      rcases Nat.eq_zero_or_pos s.range_size.val with hz | hp
      · rw [hz] at hs
        simp at hs
      · exact hp
    have hend : i.val * s.range_size.val + s.range_size.val ≤ 1024 := by
      rw [← hs, ← Nat.succ_mul]
      exact Nat.mul_le_mul_right _ hi
    apply WP.spec_bind (Usize.mul_spec (x := i) (y := s.range_size) (by scalar_tac))
    intro first hfirst
    apply WP.spec_bind (Usize.sub_spec (x := s.range_size) (y := 1#usize) (by scalar_tac))
    intro rest hrest
    apply WP.spec_bind (Usize.add_spec (x := first) (y := rest) (by scalar_tac))
    intro last hlast
    simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq, Prod.mk.injEq]
    refine ⟨by scalar_tac, ?_⟩
    rintro f l ⟨hf, hl⟩
    subst hf hl
    exact ⟨hfirst, by scalar_tac, by scalar_tac⟩

open plugin_drain.plugin_drain_state plugin_drain.plugin_drain_phase plugin_drain.plugin_drain_action

/- persistence_plugin_termination_contract.qnt, initial. No call predates plugin startup. -/
theorem plugin_drain_initial :
    PluginDrainState.new ⦃ s => s.phase = .Running ∧ s.in_flight = 0#u64 ⦄ := by
  simp [PluginDrainState.new]

/- persistence_plugin_termination_contract.qnt, submitCall and noLateStartAfterDrain.
Admission conserves the number of outstanding calls, even at capacity. -/
theorem plugin_accept_spec (s : PluginDrainState) :
    s.accept ⦃ r => r.2.phase = s.phase ∧
      (r.1 = true ↔ s.phase = .Running ∧ s.in_flight.val < U64.max) ∧
      r.2.in_flight.val = s.in_flight.val + (if r.1 then 1 else 0) ⦄ := by
  rcases s with ⟨p, n⟩
  cases p <;> simp [PluginDrainState.accept]
  have hm : core.num.U64.MAX.val = U64.max := by
    simp [core.num.U64.MAX, U64.max_eq, U64.rMax]
  by_cases h : n = core.num.U64.MAX
  · subst n
    simp [hm]
  · have hne : n.val ≠ U64.max := by
      intro hv
      exact h (UScalar.eq_of_val_eq (hv.trans hm.symm))
    have hlt : n.val < U64.max := by scalar_tac
    simp only [h, ↓reduceIte]
    apply WP.spec_bind (U64.add_spec (x := n) (y := 1#u64) (by scalar_tac))
    intro next hn
    simp [hlt, hn]

/- ActorRefProvider.scala:348-375 and beginPluginDrain. A request closes admission,
preserves outstanding work and acknowledges an idle plugin at most once. -/
theorem never_drains_with_open_calls (s : PluginDrainState) :
    s.request_drain ⦃ r => r.2.in_flight = s.in_flight ∧ r.2.phase ≠ .Running ∧
      (r.1 = .ReplyDone ↔ s.phase ≠ .Drained ∧ s.in_flight = 0#u64) ∧
      (r.2.phase = .Drained ↔ s.phase = .Drained ∨ s.in_flight = 0#u64) ⦄ := by
  rcases s with ⟨p, n⟩
  cases p <;> by_cases h : n = 0#u64 <;>
    simp [PluginDrainState.request_drain, PluginDrainState.notify_if_idle, h]

/- completeCall and terminationLosesNoAcceptedCall. The unique notification belongs
to a waiting hook when the remaining count reaches zero, in every input phase. -/
theorem reply_done_iff_zero_inflight_when_draining (s : PluginDrainState) :
    s.finish ⦃ r => r.2.in_flight.val = s.in_flight.val - 1 ∧
      (r.1 = .ReplyDone ↔ s.phase = .Draining ∧ r.2.in_flight = 0#u64) ∧
      (r.2.phase = .Drained ↔ s.phase = .Drained ∨ r.1 = .ReplyDone) ⦄ := by
  rcases s with ⟨p, n⟩
  have count : (core.num.U64.saturating_sub n 1#u64).val = n.val - 1 :=
    u64_saturating_sub_val n 1#u64
  cases p <;> by_cases h : core.num.U64.saturating_sub n 1#u64 = 0#u64 <;>
    simp [PluginDrainState.finish, lift, PluginDrainState.notify_if_idle, h] at count ⊢ <;>
    exact count

/- A spurious completion cannot create a new obligation (natural subtraction at zero). -/
theorem no_underflow (s : PluginDrainState) :
    s.finish ⦃ r => s.in_flight.val = 0 → r.2.in_flight.val = 0 ⦄ := by
  apply WP.spec_mono (reply_done_iff_zero_inflight_when_draining s)
  intro r hr hz
  simp [hr.1, hz]

open query_cursor

/- persistence_query_cursor_contract.qnt, first and second. A pull never requests a
   new page while a buffered row can satisfy it. -/
theorem query_pull_buffered (rows : Usize) (g : U64) :
    QueryCursor.on_pull .Idle rows g ⦃ r =>
      (r = .EmitBuffered ↔ rows.val > 0) ∧ (r = .Fetching g ↔ rows.val = 0) ⦄ := by
  by_cases h : rows = 0#usize <;> simp [QueryCursor.on_pull, h]
  scalar_tac

theorem query_never_fetches_zero_limit (n : Usize) :
    QueryCursor.limit n ⦃ r => 0 < r.val ∧ r.val = max 1 n.val ⦄ := by
  unfold QueryCursor.limit
  split <;> simp <;> scalar_tac

/- persistence_query_cursor_contract.qnt, cancel and late. The page operation
   cannot change the delivery count, which is held separately by the subscriber. -/
theorem query_cancelled_ignores_late_page (g : U64) (n cap : Usize) (live : Bool) :
    QueryCursor.on_page_received .Cancelled g n cap live = ok .Cancelled := by
  simp [QueryCursor.on_page_received, QueryCursor.accepts]

theorem query_stale_generation_ignored (active g : U64) (n cap : Usize) (live : Bool) :
    active ≠ g → QueryCursor.on_page_received (.Fetching active) g n cap live = ok (.Fetching active) := by
  intro h
  simp [QueryCursor.on_page_received, QueryCursor.accepts, h]

/- persistence_query_cursor_contract.qnt, finite and live. -/
theorem query_finite_completes_on_empty_page (g : U64) (cap : Usize) :
    QueryCursor.on_page_received (.Fetching g) g 0#usize cap false = ok .Completed := by
  have h : ¬ (0#usize > cap) := by scalar_tac
  simp [QueryCursor.on_page_received, QueryCursor.accepts, h]

theorem query_live_polls_on_empty_page (g : U64) (cap : Usize) :
    QueryCursor.on_page_received (.Fetching g) g 0#usize cap true = ok .WaitingPoll := by
  have h : ¬ (0#usize > cap) := by scalar_tac
  simp [QueryCursor.on_page_received, QueryCursor.accepts, h]

theorem query_page_bound (g : U64) (n cap : Usize) (live : Bool) :
    QueryCursor.on_page_received (.Fetching g) g n cap live ⦃ r =>
      (r = .Failed ↔ cap.val < n.val) ∧ (r = .EmitBuffered ↔ 0 < n.val ∧ n.val ≤ cap.val) ⦄ := by
  cases live <;> simp [QueryCursor.on_page_received, QueryCursor.accepts] <;>
    split_ifs <;> simp <;> scalar_tac

/- persistence_query_cursor_contract.qnt, first, second and upper. Count delivered
   events up to the representable maximum, including the final inclusive row. -/
theorem query_cursor_advances_only_on_delivery (q : QueryCursor) (n : U64) (upper : Bool) :
    q.on_deliver n upper ⦃ r =>
      (q = .EmitBuffered → r.2.val = min U64.max (n.val + 1)) ∧
      (q ≠ .EmitBuffered → r.2 = n ∧ r.1 = q) ⦄ := by
  cases q <;> cases upper <;> simp [QueryCursor.on_deliver, lift, u64_saturating_add_val]

theorem query_upper_bound_completes_even_when_live (n : U64) :
    QueryCursor.on_deliver .EmitBuffered n true ⦃ r => r.1 = .Completed ⦄ := by
  simp [QueryCursor.on_deliver, lift]

/- EventsByPersistenceIdQuery.scala:28-40 and Offset.scala:56-61. -/
theorem query_inclusive_range (lo row hi : U64) :
    QueryCursor.in_range lo row hi ⦃ r => r = true ↔ 0 < row.val ∧ lo.val ≤ row.val ∧ row.val ≤ hi.val ⦄ := by
  unfold QueryCursor.in_range
  split_ifs <;> simp <;> scalar_tac

/- EventsByPersistenceIdStage.scala:121-127. The query ends with the row at its upper
   bound, and the next read starts right after the row, without passing the last number. -/
theorem query_after_row_spec (row last : U64) :
    QueryCursor.after_row row last ⦃ r =>
      r.1.val = min U64.max (row.val + 1) ∧ (r.2 = true ↔ row.val = last.val) ⦄ := by
  simp [QueryCursor.after_row, lift, u64_saturating_add_val]
  scalar_tac

/- EventsByTagStage.scala:120-133. Only a page without rows may lack an upper offset. -/
theorem query_reports_bound_spec (rows : Usize) (positioned : Bool) :
    QueryCursor.reports_bound rows positioned ⦃ r =>
      r = false ↔ 0 < rows.val ∧ positioned = false ⦄ := by
  unfold QueryCursor.reports_bound
  cases positioned <;> split_ifs <;> simp <;> scalar_tac

/- EventsByTagQuery.scala:31-45 and EventsByTagStage.scala:120-133. Neither a missing
   position nor an unchanged one resumes a query, and no row beyond its bound is taken. -/
theorem query_exclusive_resume (initial present later changed beyond : Bool) :
    QueryCursor.advances initial present later changed beyond ⦃ r =>
      r = true ↔ present = true ∧ beyond = false ∧
        (initial = true ∨ later = true ∨ changed = true) ⦄ := by
  cases initial <;> cases present <;> cases later <;> cases changed <;> cases beyond <;>
    simp [QueryCursor.advances]

/- EventsByPersistenceIdStage.scala:121-143 and EventsByTagStage.scala:120-141. A finite
   query looks for its end exactly when it has nothing left to deliver. -/
theorem query_reads_ahead_iff_finite_and_drained (q : QueryCursor) (rows : Usize) (live : Bool) :
    q.reads_ahead rows live ⦃ r => r = true ↔ q = .Idle ∧ rows.val = 0 ∧ live = false ⦄ := by
  cases q <;> cases live <;> simp [QueryCursor.reads_ahead]
  split_ifs <;> simp <;> scalar_tac

/- persistence_query_cursor_contract.qnt, exact. Delivering the last buffered row of a
   finite query starts the read that finds its end, and that read completes it. -/
theorem query_finite_ends_after_last_row (n g : U64) (cap : Usize) :
    (do
      let (q, _) ← QueryCursor.on_deliver .EmitBuffered n false
      let ahead ← q.reads_ahead 0#usize false
      let q ← if ahead then q.on_pull 0#usize g else ok q
      q.on_page_received g 0#usize cap false) = ok .Completed := by
  have h : ¬ (0#usize > cap) := by scalar_tac
  simp [QueryCursor.on_deliver, QueryCursor.reads_ahead, QueryCursor.on_pull,
    QueryCursor.on_page_received, QueryCursor.accepts, lift, h]

/- EventsByPersistenceIdStage.scala:125-127. A finite query ends at the smaller of the
   requested number and the highest stored one. A live query keeps the requested number. -/
theorem query_upper_bound_spec (want highest : U64) (live : Bool) :
    QueryCursor.upper_bound want highest live ⦃ r =>
      r.val = if live then want.val else min want.val highest.val ⦄ := by
  cases live <;> simp [QueryCursor.upper_bound]
  split_ifs <;> simp <;> scalar_tac

/- persistence_query_cursor_contract.qnt, write and drain. Whatever a later page reports,
   the bound taken from the first page is never passed. -/
theorem query_later_append_never_raises_bound (want first later : U64) :
    (do
      let bound ← QueryCursor.upper_bound want first false
      QueryCursor.upper_bound bound later false) ⦃ r =>
        r.val ≤ first.val ∧ (first.val ≤ later.val → r.val = min want.val first.val) ⦄ := by
  apply WP.spec_bind (query_upper_bound_spec want first false)
  intro bound hb
  apply WP.spec_mono (query_upper_bound_spec bound later false)
  intro r hr
  simp at hb hr
  scalar_tac

/- EventsByTagStage.scala:131-133. Only the first page of a finite query sets the offset. -/
theorem query_captures_bound_once (captured live : Bool) :
    QueryCursor.captures_bound captured live ⦃ r => r = true ↔ captured = false ∧ live = false ⦄ := by
  cases captured <;> cases live <;> simp [QueryCursor.captures_bound]

open persistence_id_scan

/- persistence_query_cursor_contract.qnt, createBelow and createBetween. A page that
   holds a name the subscriber has not received is always delivered. -/
theorem id_scan_emits_iff_fresh (rows fresh : Usize) (wrapped passed : Bool) :
    PersistenceIdScan.after_page rows fresh wrapped passed ⦃ r => r = .Emit ↔ 0 < fresh.val ⦄ := by
  unfold PersistenceIdScan.after_page
  split_ifs <;> simp <;> scalar_tac

/- AllPersistenceIdsStage.scala:65-69 loses no name. The scan rests only after it has
   read from the first name, up to its starting point or the end of the catalogue. -/
theorem id_scan_drained_iff_catalogue_read (rows fresh : Usize) (wrapped passed : Bool) :
    PersistenceIdScan.after_page rows fresh wrapped passed ⦃ r =>
      r = .Drained ↔ fresh.val = 0 ∧ wrapped = true ∧ (rows.val = 0 ∨ passed = true) ⦄ := by
  cases wrapped <;> cases passed <;> simp [PersistenceIdScan.after_page] <;>
    split_ifs <;> simp <;> scalar_tac

/- AllPersistenceIdsStage.scala:65-69. A scan that began in the middle returns to the
   first name exactly when it reaches the end, so it goes round at most once. -/
theorem id_scan_restarts_once_at_the_end (rows fresh : Usize) (wrapped passed : Bool) :
    PersistenceIdScan.after_page rows fresh wrapped passed ⦃ r =>
      r = .Restart ↔ fresh.val = 0 ∧ wrapped = false ∧ rows.val = 0 ⦄ := by
  cases wrapped <;> cases passed <;> simp [PersistenceIdScan.after_page] <;>
    split_ifs <;> simp <;> scalar_tac

/- AllPersistenceIdsStage.scala:65-69. Reading on needs a row to read on from. -/
theorem id_scan_next_has_a_position (rows fresh : Usize) (wrapped passed : Bool) :
    PersistenceIdScan.after_page rows fresh wrapped passed ⦃ r => r = .Next → 0 < rows.val ⦄ := by
  cases wrapped <;> cases passed <;> simp [PersistenceIdScan.after_page] <;>
    split_ifs <;> simp <;> scalar_tac

/- AllPersistenceIdsStage.scala:65-69. A page within its limit keeps the undelivered
   names only, and an oversized page keeps all of them. -/
theorem id_scan_keeps_spec (rows limit : Usize) (delivered : Bool) :
    PersistenceIdScan.keeps rows limit delivered ⦃ r =>
      r = false ↔ rows.val ≤ limit.val ∧ delivered = true ⦄ := by
  unfold PersistenceIdScan.keeps
  cases delivered <;> split_ifs <;> simp <;> scalar_tac

open persistence_id_name

private theorem is_persistence_id_loop_spec (text : Slice U8) (at_ : Usize)
    (hat : at_.val ≤ text.val.length)
    (hinv : ∀ i, i < at_.val → text.val[i]!.val ≤ 32) :
    is_persistence_id_loop text at_ ⦃ r => r = true ↔ ∃ b ∈ text.val, 32 < b.val ⦄ := by
  unfold is_persistence_id_loop
  by_cases h : at_ < Slice.len text
  · simp only [h, ite_true]
    have hlt : at_.val < text.val.length := by scalar_tac
    step as ⟨b, hb⟩
    by_cases hgt : b > 32#u8
    · simp only [hgt, ite_true, WP.spec_ok, true_iff]
      refine ⟨b, ?_, by scalar_tac⟩
      rw [hb]
      exact List.getElem_mem hlt
    · simp only [hgt, ite_false]
      step as ⟨next, hnext⟩
      apply is_persistence_id_loop_spec text next (by scalar_tac)
      intro i hi
      by_cases heq : i = at_.val
      · subst heq
        have : text.val[at_.val]! = b := by
          rw [hb]; exact getElem!_pos text.val at_.val hlt
        rw [this]
        scalar_tac
      · exact hinv i (by scalar_tac)
  · simp only [h, ite_false, WP.spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨b, hmem, hb⟩
    obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hmem
    have := hinv i (by scalar_tac)
    simp [hi] at this
    scalar_tac
termination_by text.val.length - at_.val
decreasing_by scalar_tac

/- PersistenceId.scala:159-160. A name of spaces and control characters only is rejected.
   Any other byte, also one of a character outside ASCII, makes the name valid. -/
theorem persistence_id_valid_iff_not_blank (text : Slice U8) :
    is_persistence_id text ⦃ r => r = true ↔ ∃ b ∈ text.val, 32 < b.val ⦄ := by
  unfold is_persistence_id
  exact is_persistence_id_loop_spec text 0#usize (by simp) (by simp)

open at_least_once_delivery.wildcard_selection

private theorem is_wildcard_selection_loop_spec (path : Slice U8) (at_ : Usize)
    (hat : at_.val ≤ path.val.length)
    (hinv : ∀ i, i < at_.val → path.val[i]!.val ≠ 42) :
    is_wildcard_selection_loop path at_ ⦃ r => r = true ↔ ∃ b ∈ path.val, b.val = 42 ⦄ := by
  unfold is_wildcard_selection_loop
  by_cases h : at_ < Slice.len path
  · simp only [h, ite_true]
    have hlt : at_.val < path.val.length := by scalar_tac
    step as ⟨b, hb⟩
    by_cases hstar : b = 42#u8
    · simp only [hstar, ite_true, WP.spec_ok, true_iff]
      refine ⟨b, ?_, by scalar_tac⟩
      rw [hb]
      exact List.getElem_mem hlt
    · simp only [hstar, ite_false]
      step as ⟨next, hnext⟩
      apply is_wildcard_selection_loop_spec path next (by scalar_tac)
      intro i hi
      by_cases heq : i = at_.val
      · subst heq
        have : path.val[at_.val]! = b := by
          rw [hb]; exact getElem!_pos path.val at_.val hlt
        rw [this]
        scalar_tac
      · exact hinv i (by scalar_tac)
  · simp only [h, ite_false, WP.spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨b, hmem, hb⟩
    obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hmem
    have := hinv i (by scalar_tac)
    simp [hi] at this
    scalar_tac
termination_by path.val.length - at_.val
decreasing_by scalar_tac

/- AtLeastOnceDelivery.scala:294. A selection is refused exactly when its path string contains
   the character `*` (U+002A), at any place. `?`, the other wildcard of a selection, is not refused. -/
theorem wildcard_selection_iff_star (path : Slice U8) :
    is_wildcard_selection path ⦃ r => r = true ↔ ∃ b ∈ path.val, b.val = 42 ⦄ := by
  unfold is_wildcard_selection
  exact is_wildcard_selection_loop_spec path 0#usize (by simp) (by simp)

open time_uuid

namespace Rfc4122

/-- RFC 4122, section 3: the characters `0-9`, `A-F` and `a-f`. -/
def IsHex (b : Nat) : Prop := (48 ≤ b ∧ b ≤ 57) ∨ (65 ≤ b ∧ b ≤ 70) ∨ (97 ≤ b ∧ b ≤ 102)

/-- Value of a hexadecimal character. -/
def hexVal (b : Nat) : Nat := if b ≤ 57 then b - 48 else if b ≤ 70 then b - 55 else b - 87

/-- Number written by hexadecimal characters, most significant first. -/
def hexNat (l : List U8) : Nat := l.foldl (fun n b => n * 16 + hexVal b.val) 0

/-- The characters left without the hyphens. -/
def digits (l : List U8) : List U8 := l.filter (fun b => b.val ≠ 45)

/-- Places of the hyphens between groups of 8, 4, 4, 4 and 12 characters. -/
def IsBreak (i : Nat) : Prop := i = 8 ∨ i = 13 ∨ i = 18 ∨ i = 23

/-- RFC 4122, section 3: 36 characters in canonical form. -/
def Canonical (l : List U8) : Prop :=
  l.length = 36 ∧ ∀ i, i < 36 → (IsBreak i → l[i]!.val = 45) ∧ (¬ IsBreak i → IsHex l[i]!.val)

/-- The 128 bits of a UUID text. -/
def bits (l : List U8) : Nat := hexNat (digits l)

/-- RFC 4122, section 4.1.3: the four bits above the high part of the timestamp. -/
def version (v : Nat) : Nat := v / 2 ^ 76 % 16

/-- RFC 4122, sections 4.1.2 and 4.1.4: 12 high bits, 16 middle bits and 32 low bits. -/
def timestamp (v : Nat) : Nat :=
  v / 2 ^ 64 % 2 ^ 12 * 2 ^ 48 + v / 2 ^ 80 % 2 ^ 16 * 2 ^ 32 + v / 2 ^ 96

end Rfc4122

open Rfc4122 in
private theorem digit_spec (b : U8) :
    digit b ⦃ r => (r = none → ¬ IsHex b.val) ∧
      ∀ d, r = some d → IsHex b.val ∧ d.val = hexVal b.val ∧ d.val < 16 ⦄ := by
  unfold digit IsHex hexVal
  split_ifs <;> (repeat step) <;> simp <;> scalar_tac

private theorem hyphen_at_spec (i : Usize) :
    hyphen_at i ⦃ r => r = true ↔ Rfc4122.IsBreak i.val ⦄ := by
  unfold hyphen_at Rfc4122.IsBreak
  split_ifs <;> simp <;> scalar_tac

private def breaksBefore (i : Nat) : Nat :=
  (if 8 < i then 1 else 0) + (if 13 < i then 1 else 0) +
    (if 18 < i then 1 else 0) + (if 23 < i then 1 else 0)

private theorem digits_take_succ (l : List U8) (i : Nat) (h : i < l.length) :
    Rfc4122.digits (l.take (i + 1)) =
      Rfc4122.digits (l.take i) ++ (if (l[i]!).val = 45 then [] else [l[i]!]) := by
  rw [List.take_add_one]
  simp only [Rfc4122.digits, List.filter_append, h, List.getElem?_eq_getElem, Option.toList,
    getElem!_pos]
  split_ifs with hb <;> simp [hb]

private theorem hexNat_append (l : List U8) (b : U8) :
    Rfc4122.hexNat (l ++ [b]) = Rfc4122.hexNat l * 16 + Rfc4122.hexVal b.val := by
  unfold Rfc4122.hexNat
  rw [List.foldl_append]
  rfl

private theorem breaks_at (i : Nat) (h : Rfc4122.IsBreak i) :
    breaksBefore (i + 1) = breaksBefore i + 1 := by
  rcases h with rfl | rfl | rfl | rfl <;> rfl

private theorem breaks_elsewhere (i : Nat) (h : ¬ Rfc4122.IsBreak i) :
    breaksBefore (i + 1) = breaksBefore i := by
  unfold Rfc4122.IsBreak at h
  unfold breaksBefore
  split_ifs <;> scalar_tac

private theorem digits_left (n i : Nat) (hi : i < 36) (h : n + breaksBefore i = i) : n < 32 := by
  unfold breaksBefore at h
  split_ifs at h <;> scalar_tac

open Rfc4122 in
private theorem bits_loop_spec (text : Slice U8) (value : U128) (at_ : Usize)
    (hlen : text.val.length = 36) (hat : at_.val ≤ 36)
    (hinv : ∀ i, i < at_.val →
      (IsBreak i → text.val[i]!.val = 45) ∧ (¬ IsBreak i → IsHex text.val[i]!.val))
    (hval : value.val = hexNat (digits (text.val.take at_.val)))
    (hbound : value.val < 16 ^ (digits (text.val.take at_.val)).length)
    (hcount : (digits (text.val.take at_.val)).length + breaksBefore at_.val = at_.val) :
    bits_loop text value at_ ⦃ r =>
      (r = none → ¬ Canonical text.val) ∧
      ∀ v, r = some v → Canonical text.val ∧ v.val = Rfc4122.bits text.val ⦄ := by
  unfold bits_loop
  by_cases h : at_ < 36#usize
  · simp only [h, ite_true]
    have hlt : at_.val < 36 := by scalar_tac
    step as ⟨b, hb⟩
    have hbyte : text.val[at_.val]! = b := by
      rw [hb]; exact getElem!_pos text.val at_.val (by rw [hlen]; exact hlt)
    have htake := digits_take_succ text.val at_.val (by rw [hlen]; exact hlt)
    rw [hbyte] at htake
    step with hyphen_at_spec as ⟨isBreak, hbreak⟩
    cases isBreak with
    | true =>
      have hbr : IsBreak at_.val := hbreak.mp rfl
      simp only [ite_true]
      by_cases hne : b != 45#u8
      · simp only [hne, ite_true, WP.spec_ok]
        refine ⟨fun _ hc => ?_, by simp⟩
        have := (hc.2 at_.val hlt).1 hbr
        rw [hbyte] at this
        simp at hne
        exact hne (by scalar_tac)
      · simp only [hne, Bool.false_eq_true, ite_false]
        have hb45 : b.val = 45 := by simp at hne; scalar_tac
        step as ⟨next, hnext⟩
        simp only [hb45, ite_true, List.append_nil] at htake
        apply bits_loop_spec text value next hlen (by scalar_tac)
        · intro i hi
          by_cases heq : i = at_.val
          · subst heq
            exact ⟨fun _ => by rw [hbyte]; exact hb45, fun hn => absurd hbr hn⟩
          · exact hinv i (by scalar_tac)
        · rw [hnext, htake]; exact hval
        · rw [hnext, htake]; exact hbound
        · rw [hnext, htake]
          have := breaks_at at_.val hbr
          scalar_tac
    | false =>
      have hbr : ¬ IsBreak at_.val := fun hb => by simpa using hbreak.mpr hb
      simp only [Bool.false_eq_true, ite_false]
      step with digit_spec as ⟨o, hnone, hsome⟩
      cases o with
      | none =>
        simp only [WP.spec_ok]
        refine ⟨fun _ hc => ?_, by simp⟩
        have := (hc.2 at_.val hlt).2 hbr
        rw [hbyte] at this
        exact hnone rfl this
      | some d =>
        obtain ⟨hhex, hd, hd16⟩ := hsome d rfl
        have hb45 : b.val ≠ 45 := by unfold IsHex at hhex; scalar_tac
        simp only [hb45, ite_false] at htake
        have hstep : (digits (text.val.take at_.val)).length < 32 :=
          digits_left _ _ hlt hcount
        have hpow : 16 ^ ((digits (text.val.take at_.val)).length + 1) ≤ 16 ^ 32 :=
          Nat.pow_le_pow_right (by decide) hstep
        have hnew : value.val * 16 + d.val <
            16 ^ ((digits (text.val.take at_.val)).length + 1) := by
          rw [Nat.pow_succ]
          exact lt_of_lt_of_le (Nat.add_lt_add_left hd16 _) (by
            rw [← Nat.succ_mul]; exact Nat.mul_le_mul_right 16 hbound)
        have hmax : value.val * 16 + d.val < 340282366920938463463374607431768211456 :=
          lt_of_lt_of_le hnew (hpow.trans (by decide))
        clear hpow hbound
        step as ⟨shifted, hshifted⟩
        step as ⟨wide, hwide⟩
        step as ⟨value1, hvalue1⟩
        step as ⟨next, hnext⟩
        have hv1 : value1.val = value.val * 16 + d.val := by scalar_tac
        apply bits_loop_spec text value1 next hlen (by scalar_tac)
        · intro i hi
          by_cases heq : i = at_.val
          · subst heq
            exact ⟨fun hn => absurd hn hbr, fun _ => by rw [hbyte]; exact hhex⟩
          · exact hinv i (by scalar_tac)
        · rw [hnext, htake, hv1, hval, hd]
          exact (hexNat_append _ b).symm
        · rw [hnext, htake, hv1, List.length_append]; exact hnew
        · rw [hnext, htake, List.length_append]
          have := breaks_elsewhere at_.val hbr
          simp only [List.length_singleton]
          scalar_tac
  · simp only [h, ite_false, WP.spec_ok]
    have heq : at_.val = 36 := by scalar_tac
    rw [heq] at hval hinv
    have hall : text.val.take 36 = text.val := List.take_of_length_le (by rw [hlen])
    rw [hall] at hval
    refine ⟨by simp, fun v hv => ?_⟩
    cases hv
    exact ⟨⟨hlen, hinv⟩, hval⟩
termination_by 36 - at_.val
decreasing_by all_goals scalar_tac

private theorem bits_spec (text : Slice U8) :
    time_uuid.bits text ⦃ r =>
      (r = none → ¬ Rfc4122.Canonical text.val) ∧
      ∀ v, r = some v → Rfc4122.Canonical text.val ∧ v.val = Rfc4122.bits text.val ⦄ := by
  unfold time_uuid.bits
  by_cases h : text.val.length = 36
  · have hl : ¬ (Slice.len text != 36#usize) = true := by simp; scalar_tac
    simp only [hl]
    exact bits_loop_spec text 0#u128 0#usize h (by simp) (by simp)
      (by simp [Rfc4122.hexNat, Rfc4122.digits]) (by simp [Rfc4122.digits])
      (by simp [Rfc4122.digits, breaksBefore])
  · have hl : (Slice.len text != 36#usize) = true := by simp; scalar_tac
    simp only [hl, ite_true, WP.spec_ok]
    exact ⟨fun _ hc => h hc.1, by simp⟩

private theorem from_bits_spec (value : U128) :
    TimeUuid.from_bits value ⦃ r =>
      (r = none ↔ Rfc4122.version value.val ≠ 1) ∧
      ∀ u, r = some u → u.timestamp.val = Rfc4122.timestamp value.val ∧
        u.tail.val = value.val % 2 ^ 64 ⦄ := by
  unfold TimeUuid.from_bits Rfc4122.version Rfc4122.timestamp
  step as ⟨i, hi⟩
  step as ⟨head, hhead⟩
  have hh : head.val = value.val / 18446744073709551616 := by
    rw [hhead, UScalar.cast_val_eq, hi]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  have hver : head.val / 4096 = value.val / 75557863725914323419136 := by
    rw [hh, Nat.div_div_eq_div_mul]
  have hmiddle : head.val / 65536 = value.val / 1208925819614629174706176 := by
    rw [hh, Nat.div_div_eq_div_mul]
  have hlowest : head.val / 4294967296 = value.val / 79228162514264337593543950336 := by
    rw [hh, Nat.div_div_eq_div_mul]
  step as ⟨i1, hi1⟩
  step as ⟨i2, hi2⟩
  by_cases h : i2 != 1#u64
  · simp only [h, ite_true, WP.spec_ok]
    simp at h
    refine ⟨by simp; scalar_tac, by simp⟩
  · simp only [h, Bool.false_eq_true, ite_false]
    simp at h
    step as ⟨low, hlow⟩
    step as ⟨i3, hi3⟩
    step as ⟨mid, hmid⟩
    step as ⟨high, hhigh⟩
    step as ⟨i4, hi4⟩
    step as ⟨i5, hi5⟩
    step as ⟨i6, hi6⟩
    step as ⟨timestamp, hts⟩
    step as ⟨i7, hi7⟩
    step as ⟨i8, hi8⟩
    have ht : i8.val = value.val % 18446744073709551616 := by
      rw [hi8, UScalar.cast_val_eq, hi7]
      exact Nat.mod_eq_of_lt (by scalar_tac)
    refine ⟨by simp; scalar_tac, fun u hu => ?_⟩
    cases hu
    exact ⟨by simp; scalar_tac, by simp; scalar_tac⟩

/- Offset.scala:56-59 takes a UUID of version one only and does not look at the variant.
   UUIDComparator.scala:35-38 reads the timestamp and the lower 64 bits, whose layout is
   that of RFC 4122, section 4.1.2. Every text of any length is covered. -/
theorem time_uuid_parse_spec (text : Slice U8) :
    TimeUuid.parse text ⦃ r =>
      (r = none ↔
        ¬ Rfc4122.Canonical text.val ∨ Rfc4122.version (Rfc4122.bits text.val) ≠ 1) ∧
      ∀ u, r = some u →
        u.timestamp.val = Rfc4122.timestamp (Rfc4122.bits text.val) ∧
        u.tail.val = Rfc4122.bits text.val % 2 ^ 64 ⦄ := by
  unfold TimeUuid.parse
  apply WP.spec_bind (bits_spec text)
  rintro (_ | v) ⟨hnone, hsome⟩
  · simp [hnone rfl]
  · obtain ⟨hc, hv⟩ := hsome v rfl
    apply WP.spec_mono (from_bits_spec v)
    intro r hr
    rw [← hv]
    simpa [hc] using hr

/- Offset.scala:57-59. A text of any other length has no position. -/
theorem time_uuid_rejects_wrong_length (text : Slice U8) :
    text.val.length ≠ 36 → TimeUuid.parse text ⦃ r => r = none ⦄ := by
  intro h
  apply WP.spec_mono (time_uuid_parse_spec text)
  intro r hr
  exact hr.1.mpr (Or.inl fun hc => h hc.1)

/- UUIDComparator.scala:35-38. The timestamp decides, and the lower 64 bits do so for
   equal timestamps. Both are compared without a sign. -/
theorem time_uuid_order_spec (a b : TimeUuid) :
    TimeUuid.order a b ⦃ r =>
      (r = .lt ↔ a.timestamp.val < b.timestamp.val ∨
        (a.timestamp.val = b.timestamp.val ∧ a.tail.val < b.tail.val)) ∧
      (r = .gt ↔ b.timestamp.val < a.timestamp.val ∨
        (a.timestamp.val = b.timestamp.val ∧ b.tail.val < a.tail.val)) ∧
      (r = .eq ↔ a = b) ⦄ := by
  have hext : a = b ↔ a.timestamp.val = b.timestamp.val ∧ a.tail.val = b.tail.val := by
    constructor
    · rintro rfl; exact ⟨rfl, rfl⟩
    · rintro ⟨h1, h2⟩
      cases a; cases b
      simp only [TimeUuid.mk.injEq]
      exact ⟨UScalar.eq_of_val_eq h1, UScalar.eq_of_val_eq h2⟩
  rw [hext]
  unfold TimeUuid.order
  split_ifs <;> simp <;> scalar_tac

/- UUIDComparator.scala:24-26 implements a comparator: exchanging the arguments
   exchanges the answer. -/
theorem time_uuid_order_antisymmetric (a b : TimeUuid) :
    (do let r ← TimeUuid.order a b
        let s ← TimeUuid.order b a
        ok (r, s)) ⦃ p => p.2 = p.1.swap ⦄ := by
  apply WP.spec_bind (time_uuid_order_spec a b)
  intro r hr
  apply WP.spec_bind (time_uuid_order_spec b a)
  intro s hs
  simp only [WP.spec_ok]
  cases r <;> cases s <;> simp [Ordering.swap] at hr hs ⊢ <;> scalar_tac

/- UUIDComparator.scala:24-26 implements a comparator, which orders a chain. -/
theorem time_uuid_order_transitive (a b c : TimeUuid) :
    (do let r ← TimeUuid.order a b
        let s ← TimeUuid.order b c
        let t ← TimeUuid.order a c
        ok (r, s, t)) ⦃ p => p.1 = .lt → p.2.1 = .lt → p.2.2 = .lt ⦄ := by
  apply WP.spec_bind (time_uuid_order_spec a b)
  intro r hr
  apply WP.spec_bind (time_uuid_order_spec b c)
  intro s hs
  apply WP.spec_bind (time_uuid_order_spec a c)
  intro t ht
  simp only [WP.spec_ok]
  intro h1 h2
  have h1 := hr.1.mp h1
  have h2 := hs.1.mp h2
  exact ht.1.mpr (by scalar_tac)

/- Every row takes the next offset (`PersistenceTestKitDurableStateStore.scala:72-79`). A write gets the
`count` offsets after the last one, and none exactly when it has no row or too few offsets are left. -/
theorem offset_reserve_spec (s : OffsetSequence) (count : U64) :
    OffsetSequence.reserve s count ⦃ r =>
      (r = none ↔ count.val = 0 ∨ U64.max < s.last.val + count.val) ∧
      ∀ first s', r = some (first, s') →
        first.val = s.last.val + 1 ∧ s'.last.val = s.last.val + count.val ⦄ := by
  unfold OffsetSequence.reserve
  by_cases h0 : count = 0#u64
  · simp [h0]
  · have hpos : 0 < count.val := by scalar_tac
    simp only [h0, ite_false, lift, bind_ok]
    have hspec := U64.checked_add_bv_spec s.last count
    cases h : U64.checked_add s.last count with
    | none =>
      rw [h] at hspec
      simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      scalar_tac
    | some last =>
      rw [h] at hspec
      step as ⟨i, hi⟩
      step as ⟨i1, hi1⟩
      refine ⟨by simp only [reduceCtorEq, false_iff]; scalar_tac, ?_⟩
      intro first s' he
      simp only [Option.some.injEq, Prod.mk.injEq] at he
      obtain ⟨rfl, rfl⟩ := he
      exact ⟨by scalar_tac, by scalar_tac⟩

/- A restarted store continues after the highest offset of its files. -/
theorem offset_recover_spec (s : OffsetSequence) (stored : U64) :
    OffsetSequence.recover s stored ⦃ r => r.last.val = max s.last.val stored.val ⦄ := by
  unfold OffsetSequence.recover
  split_ifs <;> simp only [WP.spec_ok] <;> scalar_tac

/- No write after a restart gets an offset that a file holds. -/
theorem offset_never_given_out_again (s : OffsetSequence) (stored count : U64) :
    (do let r ← OffsetSequence.recover s stored; OffsetSequence.reserve r count) ⦃ r =>
      ∀ first s', r = some (first, s') → stored.val < first.val ∧ s.last.val < first.val ⦄ := by
  step with offset_recover_spec as ⟨r, hr⟩
  apply WP.spec_mono (offset_reserve_spec r count)
  intro x hx first s' he
  have := (hx.2 first s' he).1
  exact ⟨by scalar_tac, by scalar_tac⟩

/- The lowest first offset of the open writes, which the file journal keeps in an ordered set. -/
def lowestOpen : List U64 → Option U64
  | [] => none
  | f :: fs => match lowestOpen fs with
    | none => some f
    | some m => if f.val ≤ m.val then some f else some m

private theorem lowestOpen_spec (writes : List U64) :
    (lowestOpen writes = none → writes = []) ∧
    ∀ m, lowestOpen writes = some m → m ∈ writes ∧ ∀ f ∈ writes, m.val ≤ f.val := by
  induction writes with
  | nil => simp [lowestOpen]
  | cons f fs ih =>
    cases h : lowestOpen fs with
    | none =>
      have := ih.1 h
      subst this
      simp [lowestOpen]
    | some m =>
      obtain ⟨hm, hle⟩ := ih.2 m h
      simp only [lowestOpen, h]
      split_ifs with hf
      · refine ⟨by simp, ?_⟩
        intro x hx
        cases hx
        refine ⟨by simp, ?_⟩
        intro g hg
        rcases List.mem_cons.mp hg with rfl | hg
        · exact Nat.le_refl _
        · exact Nat.le_trans hf (hle g hg)
      · refine ⟨by simp, ?_⟩
        intro x hx
        cases hx
        refine ⟨List.mem_cons_of_mem _ hm, ?_⟩
        intro g hg
        rcases List.mem_cons.mp hg with rfl | hg
        · exact Nat.le_of_lt (Nat.lt_of_not_le hf)
        · exact hle g hg

/- file_event_order_impl.qnt, readable. A query may read an offset exactly when it is given out and
every open write starts above it. This holds for any number of open writes, in any order. Offset
zero stands for no row, so it is always readable. -/
theorem offset_visible_iff (s : OffsetSequence) (writes : List U64) :
    OffsetSequence.visible s (lowestOpen writes) ⦃ r =>
      ∀ o : Nat, o ≤ r.val ↔ o ≤ s.last.val ∧ ∀ f ∈ writes, o < f.val ∨ o = 0 ⦄ := by
  obtain ⟨hnone, hsome⟩ := lowestOpen_spec writes
  unfold OffsetSequence.visible
  cases h : lowestOpen writes with
  | none =>
    have := hnone h
    subst this
    simp
  | some m =>
    obtain ⟨hm, hle⟩ := hsome m h
    dsimp only
    split_ifs with h0 hlast
    · simp only [WP.spec_ok]
      intro o
      constructor
      · intro ho
        have ho : o = 0 := by scalar_tac
        subst ho
        exact ⟨Nat.zero_le _, fun _ _ => Or.inr rfl⟩
      · rintro ⟨_, ho⟩
        rcases ho m hm with ho | ho <;> scalar_tac
    · have hpos : 0 < m.val := by scalar_tac
      step as ⟨r, o, hr⟩
      constructor
      · intro ho
        refine ⟨by scalar_tac, fun f hf => Or.inl ?_⟩
        have := hle f hf
        scalar_tac
      · rintro ⟨_, ho⟩
        rcases ho m hm with ho | ho <;> scalar_tac
    · simp only [WP.spec_ok]
      intro o
      constructor
      · intro ho
        refine ⟨ho, fun f hf => Or.inl ?_⟩
        have := hle f hf
        scalar_tac
      · exact fun ho => ho.1

/- file_event_order_impl.qnt, endWrite and failWrite. Writes end in any order, and no end hides an
offset that a query could read. -/
theorem offset_visible_grows_when_writes_end (s : OffsetSequence) (before after : List U64)
    (ended : ∀ f ∈ after, f ∈ before) :
    OffsetSequence.visible s (lowestOpen before) ⦃ r =>
      OffsetSequence.visible s (lowestOpen after) ⦃ r' => r.val ≤ r'.val ⦄ ⦄ := by
  apply WP.spec_mono (offset_visible_iff s before)
  intro r hr
  apply WP.spec_mono (offset_visible_iff s after)
  intro r' hr'
  obtain ⟨hlast, hopen⟩ := (hr r.val).mp (Nat.le_refl _)
  exact (hr' r.val).mpr ⟨hlast, fun f hf => hopen f (ended f hf)⟩

/- file_event_order_impl.qnt, beginWrite. A new write hides its own rows, and none that a query could
read before. -/
theorem offset_visible_keeps_when_a_write_begins (s : OffsetSequence) (count : U64)
    (writes : List U64) :
    OffsetSequence.visible s (lowestOpen writes) ⦃ r =>
      OffsetSequence.reserve s count ⦃ reserved => ∀ first s', reserved = some (first, s') →
        OffsetSequence.visible s' (lowestOpen (first :: writes)) ⦃ r' =>
          r.val ≤ r'.val ∧ r'.val < first.val ⦄ ⦄ ⦄ := by
  apply WP.spec_mono (offset_visible_iff s writes)
  intro r hr
  apply WP.spec_mono (offset_reserve_spec s count)
  intro reserved hreserved first s' he
  obtain ⟨hfirst, hs'⟩ := hreserved.2 first s' he
  apply WP.spec_mono (offset_visible_iff s' (first :: writes))
  intro r' hr'
  obtain ⟨hlast, hopen⟩ := (hr r.val).mp (Nat.le_refl _)
  refine ⟨(hr' r.val).mpr ⟨by scalar_tac, fun f hf => ?_⟩, ?_⟩
  · rcases List.mem_cons.mp hf with rfl | hf
    · exact Or.inl (by scalar_tac)
    · exact hopen f hf
  · rcases ((hr' r'.val).mp (Nat.le_refl _)).2 first (List.mem_cons_self) with h | h <;> scalar_tac

/- Without an open write a query may read every offset, and none before the first write. -/
theorem offset_visible_without_open_writes (s : OffsetSequence) :
    OffsetSequence.visible s none = ok s.last ∧
    OffsetSequence.visible OffsetSequence.START none = ok 0#u64 := by
  constructor <;> simp [OffsetSequence.visible, OffsetSequence.START]

/- The numbers of a persistence id in the in-memory journal. These theorems translate the actions
`added`, `deleted` and `replayed` and the invariants `everyStoredEventIsPublished`,
`deletionsStopAtTheHighest`, `deletedEventsAreGone` and `replaysKeepTheirBounds` of
`crates/persistence/kernel/specs/interface/inmem_journal_contract.qnt`. -/

/- A persistence id starts without events (`initial`). -/
theorem stored_numbers_none : StoredNumbers.impl.highest StoredNumbers.NONE = ok 0#u64 := by
  simp [StoredNumbers.impl.highest, StoredNumbers.NONE]

/- Storing a number makes the highest one the maximum, for every number, 0 too. So it never falls
(`added`). -/
theorem stored_numbers_store_spec (s : StoredNumbers) (n : U64) :
    StoredNumbers.store s n ⦃ s' => s'.highest.val = max s.highest.val n.val ⦄ := by
  unfold StoredNumbers.store
  split <;> simp only [WP.spec_ok] <;> scalar_tac

/- A deletion ends at the requested number or at the highest one, whichever is smaller
(`deletionsStopAtTheHighest`). -/
theorem stored_numbers_deletion_end_spec (s : StoredNumbers) (requested : U64) :
    StoredNumbers.deletion_end s requested ⦃ last => last.val = min requested.val s.highest.val ⦄ := by
  unfold StoredNumbers.deletion_end
  split <;> simp only [WP.spec_ok] <;> scalar_tac

/- A deletion takes exactly the numbers from 1 to its end (`deleted`). -/
theorem stored_numbers_deletes_spec (s : StoredNumbers) (requested n : U64) :
    StoredNumbers.deletes s requested n ⦃ b =>
      b = true ↔ 1 ≤ n.val ∧ n.val ≤ min requested.val s.highest.val ⦄ := by
  unfold StoredNumbers.deletes
  split
  · apply WP.spec_bind (stored_numbers_deletion_end_spec s requested)
    intro last hlast
    simp only [WP.spec_ok, decide_eq_true_eq]
    scalar_tac
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac

/- A replay hands over as many events as it asks for, but no more than `Int.MaxValue`, for every request
(`safeLongToInt`, `persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:194,202-203`). -/
theorem stored_numbers_replay_limit_spec (max : U64) :
    StoredNumbers.replay_limit max ⦃ limit => limit.val = min max.val (2 ^ 31 - 1) ⦄ := by
  unfold StoredNumbers.replay_limit
  split <;> simp only [WP.spec_ok] <;> simp_all [MOST_EVENTS]
  scalar_tac

/- A replay shows exactly the numbers between its bounds that are not above the highest one, and none
when no event was ever stored (`replayed`). -/
theorem stored_numbers_shows_spec (s : StoredNumbers) (first last n : U64) :
    StoredNumbers.shows s first last n ⦃ b =>
      b = true ↔ 0 < s.highest.val ∧ first.val ≤ n.val ∧ n.val ≤ min last.val s.highest.val ⦄ := by
  unfold StoredNumbers.shows
  split
  · split
    · split
      · simp only [WP.spec_ok, decide_eq_true_eq]
        scalar_tac
      · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
        scalar_tac
    · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      scalar_tac
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac

/- An event that is stored behind a deletion survives it, because its number is above the highest one
at that time (`deletedEventsAreGone`). -/
theorem stored_numbers_later_event_survives (s : StoredNumbers) (requested n : U64)
    (h : s.highest.val < n.val) : StoredNumbers.deletes s requested n ⦃ b => b = false ⦄ := by
  apply WP.spec_mono (stored_numbers_deletes_spec s requested n)
  intro b hb
  rw [← Bool.not_eq_true, hb]
  scalar_tac

/- The time that an expectation has left (`ExpectationBudget`, #3780). The definitions and statements
translate `crates/persistence/domain/specs/boundary/expectation_budget_boundary.qnt`:

| `expectation_budget_boundary.qnt` | theorem |
|---|---|
| `begun`, with an interval of 0 raised to one unit | `budget_new_spec` |
| `usedUp` | `budget_used_up_iff` |
| `waitOf`, `waitFits` | `budget_next_wait_spec`, `budget_waits_iff_time_is_left` |
| `leftAfter` | `budget_after_turn_spec` |
| `turned`, for any turns | `budget_is_used_up_iff_the_costs_cover_the_limit` |
| `contractHolds`, a used-up limit has passed | `budget_is_not_used_up_before_the_limit` |
| `contractHolds`, a used-up limit had its looks | `budget_allows_as_many_turns_as_intervals` |
| `contractHolds`, turns that waited as told end | `budget_ends_after_the_intervals_of_the_limit` |

The spec cites `TestKit.scala:329-358`. No theorem limits the budget or the times: `left`, `interval`
and `elapsed` are any 64-bit numbers, zero and the highest one among them. -/
namespace ExpectationBudgetSpec

/-- `leftAfter` of the spec. -/
def leftAfter (left interval took : Nat) : Nat := max 0 (left - min took interval)

/-- What is left after turns that took `times`. -/
def leftAfterAll (interval : Nat) : Nat → List Nat → Nat
  | left, [] => left
  | left, took :: times => leftAfterAll interval (leftAfter left interval took) times

/-- Each turn took at least as long as the budget told it to wait. -/
def WaitedAsTold (interval : Nat) : Nat → List Nat → Prop
  | _, [] => True
  | left, took :: times =>
    min left interval ≤ took ∧ WaitedAsTold interval (leftAfter left interval took) times

end ExpectationBudgetSpec

open expectation_budget ExpectationBudgetSpec

/-- The extracted turns, one after the other. -/
def budgetAfterTurns (b : ExpectationBudget) : List U64 → Result ExpectationBudget
  | [] => ok b
  | took :: times => do
    let b' ← ExpectationBudget.after_turn b took
    budgetAfterTurns b' times

/- The whole limit is left, and an interval below a millisecond is raised to one. -/
theorem budget_new_spec (limit interval : U64) :
    ExpectationBudget.new limit interval ⦃ b =>
      b.left = limit ∧ b.interval.val = max interval.val 1000000 ∧ 0 < b.interval.val ⦄ := by
  unfold ExpectationBudget.new
  split <;> simp only [WP.spec_ok, true_and] <;> simp_all [ExpectationBudget.LEAST_INTERVAL] <;>
    scalar_tac

theorem budget_used_up_iff (b : ExpectationBudget) :
    ExpectationBudget.is_used_up b ⦃ r => r = true ↔ b.left.val = 0 ⦄ := by
  unfold ExpectationBudget.is_used_up
  simp only [WP.spec_ok, decide_eq_true_eq]
  scalar_tac

/- The wait is the interval, or the rest of the time if that is shorter (`TestKit.scala:353`). -/
theorem budget_next_wait_spec (b : ExpectationBudget) :
    ExpectationBudget.next_wait b ⦃ w => w.val = min b.left.val b.interval.val ⦄ := by
  unfold ExpectationBudget.next_wait
  split <;> simp only [WP.spec_ok] <;> scalar_tac

/- Every budget that `new` makes waits for some time exactly while it is not used up. -/
theorem budget_waits_iff_time_is_left (limit interval : U64) :
    (do let b ← ExpectationBudget.new limit interval; ExpectationBudget.next_wait b) ⦃ w =>
      0 < w.val ↔ 0 < limit.val ⦄ := by
  apply WP.spec_bind (budget_new_spec limit interval)
  intro b hb
  apply WP.spec_mono (budget_next_wait_spec b)
  intro w hw
  obtain ⟨hleft, _, hpos⟩ := hb
  rw [hw, hleft]
  scalar_tac

/- A turn costs the time it took, but at most one interval, and never more than what is left. -/
theorem budget_after_turn_spec (b : ExpectationBudget) (took : U64) :
    ExpectationBudget.after_turn b took ⦃ r =>
      r.left.val = leftAfter b.left.val b.interval.val took.val ∧ r.interval = b.interval ⦄ := by
  unfold ExpectationBudget.after_turn leftAfter
  split <;> simp only [bind_ok, lift, WP.spec_ok, u64_saturating_sub_val, and_true] <;> scalar_tac

/- A turn that took no time costs nothing. One that took at least an interval costs just that. -/
theorem budget_turn_at_its_bounds (b : ExpectationBudget) (took : U64) :
    ExpectationBudget.after_turn b took ⦃ r =>
      (took.val = 0 → r = b) ∧
      (b.interval.val ≤ took.val → r.left.val = b.left.val - b.interval.val) ∧
      r.left.val ≤ b.left.val ⦄ := by
  apply WP.spec_mono (budget_after_turn_spec b took)
  intro r hr
  obtain ⟨hleft, hinterval⟩ := hr
  unfold leftAfter at hleft
  refine ⟨?_, ?_, ?_⟩
  · intro hzero
    have heq : r.left = b.left := by scalar_tac
    cases r
    cases b
    simp_all
  · intro hlong
    scalar_tac
  · scalar_tac

/- More time left stays more after the same turn, and a longer turn leaves no more. -/
theorem budget_after_turn_monotone (b c : ExpectationBudget) (short long : U64)
    (hinterval : b.interval = c.interval) (hleft : b.left.val ≤ c.left.val)
    (htook : short.val ≤ long.val) :
    ExpectationBudget.after_turn b long ⦃ r =>
      ExpectationBudget.after_turn c short ⦃ r' => r.left.val ≤ r'.left.val ⦄ ⦄ := by
  apply WP.spec_mono (budget_after_turn_spec b long)
  intro r hr
  apply WP.spec_mono (budget_after_turn_spec c short)
  intro r' hr'
  rw [hr.1, hr'.1, hinterval]
  unfold leftAfter
  scalar_tac

/- Any number of turns leaves what the spec says. -/
theorem budget_after_turns_spec (times : List U64) (b : ExpectationBudget) :
    budgetAfterTurns b times ⦃ r =>
      r.left.val = leftAfterAll b.interval.val b.left.val (times.map UScalar.val) ∧
      r.interval = b.interval ⦄ := by
  induction times generalizing b with
  | nil => simp [budgetAfterTurns, leftAfterAll]
  | cons took times ih =>
    unfold budgetAfterTurns
    apply WP.spec_bind (budget_after_turn_spec b took)
    intro b' hb'
    apply WP.spec_mono (ih b')
    intro r hr
    rw [hb'.1, hb'.2] at hr
    simpa [leftAfterAll] using hr

private theorem left_bounds (interval : Nat) (times : List Nat) (left : Nat) :
    left ≤ leftAfterAll interval left times + times.sum ∧
      left ≤ leftAfterAll interval left times + times.length * interval := by
  induction times generalizing left with
  | nil => simp [leftAfterAll]
  | cons took times ih =>
    obtain ⟨hsum, hlen⟩ := ih (leftAfter left interval took)
    have hcost : left ≤ leftAfter left interval took + min took interval := by
      unfold leftAfter
      scalar_tac
    have htook : min took interval ≤ took := Nat.min_le_left _ _
    have hinterval : min took interval ≤ interval := Nat.min_le_right _ _
    simp only [leftAfterAll, List.sum_cons, List.length_cons, Nat.add_mul, Nat.one_mul]
    constructor <;> scalar_tac

private theorem left_after_waiting (interval : Nat) (times : List Nat) (left : Nat)
    (hwaited : WaitedAsTold interval left times) :
    leftAfterAll interval left times ≤ left - times.length * interval := by
  induction times generalizing left with
  | nil => simp [leftAfterAll]
  | cons took times ih =>
    obtain ⟨htold, hrest⟩ := hwaited
    have hturn : leftAfter left interval took = left - interval := by
      unfold leftAfter
      scalar_tac
    have hle := ih _ hrest
    rw [hturn] at hle
    simp only [leftAfterAll, List.length_cons, Nat.add_mul, Nat.one_mul, hturn]
    rw [Nat.add_comm, ← Nat.sub_sub]
    exact hle

private theorem left_after_all_eq (interval : Nat) (times : List Nat) (left : Nat) :
    leftAfterAll interval left times = left - (times.map (min · interval)).sum := by
  induction times generalizing left with
  | nil => simp [leftAfterAll]
  | cons took times ih =>
    have hturn : leftAfter left interval took = left - min took interval :=
      Nat.max_eq_right (Nat.zero_le _)
    simp only [leftAfterAll, List.map_cons, List.sum_cons, ih, hturn, Nat.sub_sub]

/- Whatever the turns did, the time is up exactly when their times, each counted up to one interval,
cover the limit. So actors that never come to rest do not keep an expectation from its end. -/
theorem budget_is_used_up_iff_the_costs_cover_the_limit (b : ExpectationBudget) (times : List U64) :
    budgetAfterTurns b times ⦃ r =>
      r.left.val = 0 ↔
        b.left.val ≤ ((times.map UScalar.val).map (min · b.interval.val)).sum ⦄ := by
  apply WP.spec_mono (budget_after_turns_spec times b)
  intro r hr
  rw [hr.1, left_after_all_eq]
  exact Nat.sub_eq_zero_iff_le

/- `contractHolds`: the time is up only when the turns took the whole limit or more. -/
theorem budget_is_not_used_up_before_the_limit (b : ExpectationBudget) (times : List U64) :
    budgetAfterTurns b times ⦃ r =>
      r.left.val = 0 → b.left.val ≤ (times.map UScalar.val).sum ⦄ := by
  apply WP.spec_mono (budget_after_turns_spec times b)
  intro r hr hzero
  have hbound := (left_bounds b.interval.val (times.map UScalar.val) b.left.val).1
  rw [← hr.1, hzero, Nat.zero_add] at hbound
  exact hbound

/- `contractHolds`: the time is up only after as many turns as the limit has intervals, however long
each of them took. -/
theorem budget_allows_as_many_turns_as_intervals (b : ExpectationBudget) (times : List U64) :
    budgetAfterTurns b times ⦃ r =>
      r.left.val = 0 → b.left.val ≤ times.length * b.interval.val ⦄ := by
  apply WP.spec_mono (budget_after_turns_spec times b)
  intro r hr hzero
  have hbound := (left_bounds b.interval.val (times.map UScalar.val) b.left.val).2
  rw [← hr.1, hzero, Nat.zero_add, List.length_map] at hbound
  exact hbound

/- `contractHolds`: turns that took as long as they were told to wait have used the time up once
their intervals cover the limit, that is after `limit / interval` turns, rounded up. -/
theorem budget_ends_after_the_intervals_of_the_limit (b : ExpectationBudget) (times : List U64)
    (hwaited : WaitedAsTold b.interval.val b.left.val (times.map UScalar.val)) :
    budgetAfterTurns b times ⦃ r =>
      r.left.val = 0 ↔ b.left.val ≤ times.length * b.interval.val ⦄ := by
  apply WP.spec_mono (budget_after_turns_spec times b)
  intro r hr
  have hupper := left_after_waiting b.interval.val _ b.left.val hwaited
  have hlower := (left_bounds b.interval.val (times.map UScalar.val) b.left.val).2
  rw [← hr.1, List.length_map] at hupper hlower
  constructor
  · intro hzero
    rw [hzero, Nat.zero_add] at hlower
    exact hlower
  · intro hcovered
    rw [Nat.sub_eq_zero_of_le hcovered] at hupper
    exact Nat.le_zero.mp hupper

/- The number of those turns for every limit and interval that `new` accepts. -/
theorem budget_ends_after_ceil_turns (limit interval : U64) (times : List U64) :
    ExpectationBudget.new limit interval ⦃ b =>
      WaitedAsTold b.interval.val b.left.val (times.map UScalar.val) →
        budgetAfterTurns b times ⦃ r =>
          r.left.val = 0 ↔
            (limit.val + max interval.val 1000000 - 1) / max interval.val 1000000 ≤ times.length ⦄ ⦄ := by
  apply WP.spec_mono (budget_new_spec limit interval)
  intro b hb hwaited
  obtain ⟨hleft, hinterval, hpos⟩ := hb
  apply WP.spec_mono (budget_ends_after_the_intervals_of_the_limit b times hwaited)
  intro r hr
  rw [hr, hleft, ← hinterval]
  rw [Nat.div_le_iff_le_mul_add_pred hpos, Nat.mul_comm]
  constructor <;> intro h <;> scalar_tac

/- durable_state_store_registry_contract.qnt, selected and theDefaultComesFromTheSystem
(`Persistence.scala:196-199`, `DurableStateStoreRegistry.scala:64-69`). Only a lookup of the default
can miss it, whatever is configured. -/
theorem plugin_default_not_defined_iff (asksDefault isDefined inSystem inRuntime : Bool) :
    PluginSelection.of asksDefault isDefined inSystem inRuntime ⦃ r =>
      r = .DefaultNotDefined ↔ asksDefault = true ∧ isDefined = false ⦄ := by
  cases asksDefault <;> cases isDefined <;> cases inSystem <;> cases inRuntime <;>
    simp [PluginSelection.of]

/- durable_state_store_registry_contract.qnt, selected (`DurableStateStoreRegistry.scala:74-78`,
`Persistence.scala:188-194`). A named plugin needs one of the two configurations, and no default. -/
theorem plugin_named_configured_iff (isDefined inSystem inRuntime : Bool) :
    PluginSelection.of false isDefined inSystem inRuntime ⦃ r =>
      (r = .Configured ↔ inSystem = true ∨ inRuntime = true) ∧
      (r = .NotConfigured ↔ inSystem = false ∧ inRuntime = false) ⦄ := by
  cases isDefined <;> cases inSystem <;> cases inRuntime <;> simp [PluginSelection.of]

/- durable_state_store_registry_contract.qnt, theDefaultComesFromTheSystem
(`DurableStateStoreRegistry.scala:64-69`). The default plugin is found in the system only. -/
theorem plugin_default_configured_iff (isDefined inSystem inRuntime : Bool) :
    PluginSelection.of true isDefined inSystem inRuntime ⦃ r =>
      (r = .Configured ↔ isDefined = true ∧ inSystem = true) ∧
      (r = .NotConfigured ↔ isDefined = true ∧ inSystem = false) ⦄ := by
  cases isDefined <;> cases inSystem <;> cases inRuntime <;> simp [PluginSelection.of]

/- durable_state_store_registry_contract.qnt, missingDefaultTest. No configuration of a caller
changes the answer about the default plugin. -/
theorem plugin_default_ignores_runtime (isDefined inSystem r₁ r₂ : Bool) :
    PluginSelection.of true isDefined inSystem r₁ = PluginSelection.of true isDefined inSystem r₂ := by
  cases isDefined <;> cases inSystem <;> cases r₁ <;> cases r₂ <;> simp [PluginSelection.of]

end PersistenceKernelDomain.Proofs
