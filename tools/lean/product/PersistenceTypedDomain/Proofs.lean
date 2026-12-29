/- Proofs about `fraktor-persistence-typed-domain` (#940) against Apache Pekko v2.0.0 persistence semantics. -/
import PersistenceTypedDomain.Types
import PersistenceTypedDomain.Funs

namespace PersistenceTypedDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_typed_domain
open event_sourcing.retention_criteria persistence_mode
open effector.effector_lifecycle effector.effector_sequence_numbers effector.stash_overflow_strategy
open effector.typed_stash_overflow_strategy effector.typed_stash_overflow_outcome

private theorem u64_saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- `snapshot_every` rejects the zero counts Pekko's `require` rejects (`RetentionCriteriaImpl.scala:33-34`). -/
theorem snapshot_every_rejects_zero (n k : U64) (d : Bool) :
    RetentionCriteria.snapshot_every n k d ⦃ r =>
      (r = none ↔ (n.val = 0 ∨ k.val = 0)) ∧
      ∀ c, r = some c → c = RetentionCriteria.SnapshotEvery n k d ⦄ := by
  unfold RetentionCriteria.snapshot_every
  by_cases hn : n = 0#u64 <;> by_cases hk : k = 0#u64 <;> simp_all

/- An automatic snapshot is due exactly at the enabled multiples of `number_of_events`
(`RetentionCriteriaImpl.scala:36-37`). -/
theorem snapshot_when_spec (r : RetentionCriteria) (s : U64) :
    RetentionCriteria.snapshot_when r s ⦃ b =>
      b = true ↔ ∃ n k d, r = RetentionCriteria.SnapshotEvery n k d ∧ n.val ≠ 0 ∧ s.val % n.val = 0 ⦄ := by
  unfold RetentionCriteria.snapshot_when
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    by_cases hn : n = 0#u64
    · subst hn
      simp
    · have hv : n.val ≠ 0 := by scalar_tac
      simp [hv, core.num.U64.is_multiple_of, UScalar.is_multiple_of]

/- A recovery snapshot without retention is due exactly when retention is enabled with a positive
period and at least `number_of_events` events were replayed (`ReplayingEvents.scala:324-329`). -/
theorem snapshot_after_recovery_spec (r : RetentionCriteria) (replayed : U64) :
    RetentionCriteria.snapshot_after_recovery r replayed ⦃ b =>
      b = true ↔ ∃ n k d, r = RetentionCriteria.SnapshotEvery n k d ∧ 0 < n.val ∧ n.val ≤ replayed.val ⦄ := by
  unfold RetentionCriteria.snapshot_after_recovery
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    by_cases hn : n = 0#u64
    · subst hn
      simp
    · have hpos : 0 < n.val := by
        have hne : n.val ≠ 0 := fun h => hn (UScalar.eq_of_val_eq (h.trans (by simp)))
        scalar_tac
      simp [hn, hpos]

/- The retention deletion bound never exceeds the saved snapshot (`RetentionCriteriaImpl.scala:42-45`). -/
theorem delete_upper_never_beyond_snapshot (r : RetentionCriteria) (s : U64) :
    RetentionCriteria.delete_upper_sequence_nr r s ⦃ u => u.val ≤ s.val ⦄ := by
  unfold RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    simp only [lift, bind_ok]
    cases U64.checked_mul k n with
    | none => simp
    | some kept =>
      have := u64_saturating_sub_val s kept
      simp only [WP.spec_ok]
      scalar_tac

/- Deleting events after a snapshot never removes an event beyond it (`Running.scala:925-935`). -/
theorem events_to_delete_never_beyond_snapshot (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.events_to_delete r s only_one ⦃ res => ∀ u, res = some u → u.val ≤ s.val ⦄ := by
  unfold RetentionCriteria.events_to_delete RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
      try simp
    cases U64.checked_mul k n with
    | none => simp
    | some kept =>
      have := u64_saturating_sub_val s kept
      simp
      scalar_tac

/- Events are deleted only when retention is enabled with `delete_events_on_snapshot`. -/
theorem events_deleted_only_on_request (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.events_to_delete r s only_one ⦃ res =>
      res.isSome = true ↔ ∃ n k, r = RetentionCriteria.SnapshotEvery n k true ⦄ := by
  unfold RetentionCriteria.events_to_delete RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
      simp
    cases U64.checked_mul k n <;> simp

/- A saved snapshot deletes older ones at once only when no event is deleted, and keeps those of the
last `k` periods of `n` events (`Running.scala:936-943`). -/
theorem snapshots_after_save_spec (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.snapshots_to_delete_after_save r s only_one ⦃ res => ∀ u, res = some u →
      0 < u.val ∧ only_one = false ∧
        ∃ n k, r = RetentionCriteria.SnapshotEvery n k false ∧ u.val + k.val * n.val = s.val ⦄ := by
  unfold RetentionCriteria.snapshots_to_delete_after_save RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    have hspec := U64.checked_mul_bv_spec k n
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte]
    · cases h : U64.checked_mul k n with
      | none => simp
      | some kept =>
        rw [h] at hspec
        have := u64_saturating_sub_val s kept
        simp
        split <;> simp
        scalar_tac
    · cases U64.checked_mul k n <;> simp
    · simp
    · simp

/- Deleted events delete the snapshots below the last of them, and keep the one at it
(`Running.scala:1048-1066`). -/
theorem snapshots_after_events_spec (r : RetentionCriteria) (t : U64) (only_one : Bool) :
    RetentionCriteria.snapshots_to_delete_after_events r t only_one ⦃ res =>
      (∀ u, res = some u → u.val + 1 = t.val) ∧
      (res.isSome = true ↔ r ≠ RetentionCriteria.Disabled ∧ only_one = false ∧ 1 < t.val) ⦄ := by
  unfold RetentionCriteria.snapshots_to_delete_after_events
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases only_one <;> simp only [Bool.false_eq_true, ↓reduceIte]
    · by_cases h : t ≤ 1#u64
      · simp [h]; scalar_tac
      · simp only [h, ↓reduceIte]
        step as ⟨i, hi⟩
        simp; scalar_tac
    · simp

/- Only `Persisted` writes the journal, every journal write is retained, and `Deferred` retains nothing. -/
theorem persistence_mode_write_spec (m : PersistenceMode) :
    (PersistenceMode.writes_journal m = ok true ↔ m = PersistenceMode.Persisted) ∧
    (PersistenceMode.retains_writes m = ok false ↔ m = PersistenceMode.Deferred) ∧
    (PersistenceMode.writes_journal m = ok true → PersistenceMode.retains_writes m = ok true) := by
  cases m <;> simp [PersistenceMode.writes_journal, PersistenceMode.retains_writes]

/- The general policy of this crate stops the actor only for `Fail`. `Discard` and `Reply` keep it alive, as
`StashOverflowStrategy.Drop` does (`StashManagement.scala:60-70`). -/
theorem general_strategy_stops_only_on_fail (s : StashOverflowStrategy) :
    StashOverflowStrategy.stops_actor s ⦃ stops => stops = true ↔ s = StashOverflowStrategy.Fail ⦄ := by
  cases s <;> simp [StashOverflowStrategy.stops_actor]

/- Apache Pekko v2.0.0, persistence-typed/src/main/resources/reference.conf:31-39 and
   persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72.
   The dropReportsEveryOverflow and failStopsOnOverflow obligations of typed_stash_overflow_contract.qnt
   require distinct host actions. Only the default also owes the event stream a report. -/
theorem drop_strategy_never_fails_actor :
    decide_typed_stash_overflow .Drop = ok .DropAndPublish ∧
    TypedStashOverflowStrategy.stops_actor .Drop = ok false := by
  simp [decide_typed_stash_overflow, TypedStashOverflowStrategy.stops_actor, bind_ok]

theorem fail_strategy_always_fails_actor :
    decide_typed_stash_overflow .Fail = ok .FailActor ∧
    TypedStashOverflowStrategy.stops_actor .Fail = ok true := by
  simp [decide_typed_stash_overflow, TypedStashOverflowStrategy.stops_actor, bind_ok]

/- The shared settings must preserve the two choices of reference.conf:31-39 across storage.
   A shared reply policy has no typed equivalent and still preserves liveness. -/
theorem consistent_with_general_strategy (s : StashOverflowStrategy) :
    (do let typed ← TypedStashOverflowStrategy.from_general_strategy s
        decide_typed_stash_overflow typed) = ok .FailActor ↔
      s.stops_actor = ok true := by
  cases s <;> simp [TypedStashOverflowStrategy.from_general_strategy, StashOverflowStrategy.stops_actor,
    decide_typed_stash_overflow, TypedStashOverflowStrategy.stops_actor, bind_ok]

theorem typed_stash_setting_round_trip (s : TypedStashOverflowStrategy) :
    (do let encoded ← s.into_general_strategy
        TypedStashOverflowStrategy.from_general_strategy encoded) = ok s := by
  cases s <;> simp [TypedStashOverflowStrategy.into_general_strategy,
    TypedStashOverflowStrategy.from_general_strategy, bind_ok]

/- The phases in which Pekko delivers signals with `catchAndLog = true`
(`RequestingRecoveryPermit.scala:74`, `ReplayingSnapshot.scala:93,97`, `ReplayingEvents.scala:127`). -/
private def RecoveryPhase (p : EffectorLifecycle) : Prop :=
  p = .RequestingRecoveryPermit ∨ p = .ReplayingSnapshot ∨ p = .ReplayingEvents

/- The behaviors of `Running`, which deliver signals with `catchAndLog = false`
(`Running.scala:292,888,997`). -/
private def RunningPhase (p : EffectorLifecycle) : Prop :=
  p = .HandlingCommands ∨ p = .PersistingEvents ∨ p = .StoringSnapshot

/- Recovery and `Running` are classified exactly, no phase is both, and commands wait in every phase
of an incarnation that has not ended, except `HandlingCommands`
(`Running.scala:287-294,882-890,992-1001`). -/
theorem effector_lifecycle_phases_spec (p : EffectorLifecycle) :
    EffectorLifecycle.is_recovering p ⦃ r => r = true ↔ RecoveryPhase p ⦄ ∧
    EffectorLifecycle.is_running p ⦃ r => r = true ↔ RunningPhase p ⦄ ∧
    ¬(RecoveryPhase p ∧ RunningPhase p) ∧
    EffectorLifecycle.is_busy p ⦃ r =>
      r = true ↔ p ≠ .HandlingCommands ∧ ∀ b, p ≠ .Stopped b ⦄ := by
  cases p <;>
    simp [RecoveryPhase, RunningPhase, EffectorLifecycle.is_recovering, EffectorLifecycle.is_running,
      EffectorLifecycle.is_busy]

/- The error of a failing teardown handler is propagated exactly when the incarnation is in `Running`
or had entered it before it ended, and caught in every other phase (`BehaviorSetup.scala:170-186`;
`teardownErrorFollowsRecovery` in `persistence_typed_four_phase_contract.qnt`). -/
theorem teardown_failure_caught_iff_not_reached_running (p : EffectorLifecycle) :
    EffectorLifecycle.has_reached_running p ⦃ r => r = true ↔ RunningPhase p ∨ p = .Stopped true ⦄ ∧
    EffectorLifecycle.catches_teardown_failure p ⦃ c =>
      (c = false ↔ RunningPhase p ∨ p = .Stopped true) ∧
      (c = true ↔ RecoveryPhase p ∨ p = .Stopped false) ⦄ := by
  cases p with
  | Stopped b =>
    cases b <;>
      simp [RecoveryPhase, RunningPhase, EffectorLifecycle.has_reached_running,
        EffectorLifecycle.catches_teardown_failure]
  | _ =>
    simp [RecoveryPhase, RunningPhase, EffectorLifecycle.has_reached_running,
      EffectorLifecycle.catches_teardown_failure, EffectorLifecycle.is_running]

/- A failure or a stop ends every phase in `Stopped`, keeps what happens to a later teardown error,
and changes nothing when it comes again (`reachedRunning` of
`persistence_typed_four_phase_contract.qnt` changes only when `Running` begins or a new incarnation
starts). -/
theorem effector_lifecycle_end_preserves_teardown_verdict (p : EffectorLifecycle) :
    EffectorLifecycle.ended p ⦃ q =>
      (q = .Stopped true ↔ RunningPhase p ∨ p = .Stopped true) ∧
      (q = .Stopped false ↔ RecoveryPhase p ∨ p = .Stopped false) ∧
      EffectorLifecycle.catches_teardown_failure q = EffectorLifecycle.catches_teardown_failure p ∧
      EffectorLifecycle.ended q = ok q ⦄ := by
  cases p with
  | Stopped b =>
    cases b <;>
      simp [RecoveryPhase, RunningPhase, EffectorLifecycle.ended, EffectorLifecycle.has_reached_running,
        EffectorLifecycle.catches_teardown_failure]
  | _ =>
    simp [RecoveryPhase, RunningPhase, EffectorLifecycle.ended, EffectorLifecycle.has_reached_running,
      EffectorLifecycle.catches_teardown_failure, EffectorLifecycle.is_running]

/- No number is readable in the states before the replay. Only `ReplayingEvents` and `Running` are
`WithSeqNrAccessible`, and `lastSequenceNumber` throws in the others (`EventSourcedBehavior.scala:116-128`,
`ReplayingEvents.scala:91`, `Running.scala:260,740,905`). A signal that arrives while the permit is
requested or the snapshot is loaded makes none readable. -/
theorem sequence_number_unreadable_before_replay (p : EffectorLifecycle)
    (h : p = .RequestingRecoveryPermit ∨ p = .ReplayingSnapshot) :
    (do let s ← EffectorSequenceNumbers.initial
        let r ← s.settled p
        EffectorSequenceNumbers.impl.current r) = ok none := by
  rcases h with rfl | rfl <;>
    simp [EffectorSequenceNumbers.initial, EffectorSequenceNumbers.settled,
      EffectorSequenceNumbers.impl.current]

/- The replay starts at the number of the snapshot (`ReplayingSnapshot.scala:171,190`), so an empty journal
has the readable number 0. Each replayed event moves the number that the handlers read together with the
state (`ReplayingEvents.scala:91,146,336-337`). -/
theorem sequence_number_readable_at_replay (n : U64) :
    EffectorSequenceNumbers.at n ⦃ r =>
      EffectorSequenceNumbers.impl.state r = ok n ∧
      EffectorSequenceNumbers.impl.current r = ok (some n) ⦄ := by
  simp [EffectorSequenceNumbers.at, EffectorSequenceNumbers.impl.state, EffectorSequenceNumbers.impl.current]

/- The number moves to a stored event inside `handleEvent`, which runs once for each event that the adapter
made of it (`ReplayingEvents.scala:144-146,188-192`), and in the `catch` that ends the replay when the
adapter fails (`ReplayingEvents.scala:195-198`). So it stays exactly when the adapter made no event and did
not fail. This covers every pair of numbers, every stored number and every count of events. -/
theorem replayed_event_moves_number_unless_dropped (s : EffectorSequenceNumbers) (n : U64)
    (adapted : Option Usize) :
    EffectorSequenceNumbers.replayed s n adapted ⦃ r =>
      ((∃ k, adapted = some k ∧ k.val = 0) → r = s) ∧
      (adapted = none ∨ (∃ k, adapted = some k ∧ 0 < k.val) → r.state = n ∧ r.current = some n) ⦄ := by
  unfold EffectorSequenceNumbers.replayed EffectorSequenceNumbers.at
  cases adapted with
  | none => simp
  | some k =>
    dsimp only
    split <;> rename_i hk
    · simp [hk]
    · have hv : k.val ≠ 0 := hk
      simp [hv]

/- A new `HandlingCommands` sets `_currentSequenceNumber = state.seqNr` (`Running.scala:262,290,1010`).
`PersistingEvents` and `StoringSnapshot` only read it (`Running.scala:740,905`), and the recovery phases
and an ended incarnation create no `HandlingCommands`. No phase changes the number of the state. This
covers every phase and every pair of numbers, readable or not. -/
theorem sequence_number_settles_only_in_handling_commands (s : EffectorSequenceNumbers)
    (p : EffectorLifecycle) :
    EffectorSequenceNumbers.settled s p ⦃ r =>
      r.state = s.state ∧
      (p = .HandlingCommands → r.current = some s.state) ∧
      (p = .PersistingEvents ∨ p = .StoringSnapshot ∨ RecoveryPhase p ∨ (∃ b, p = .Stopped b) →
        r.current = s.current) ⦄ := by
  cases p <;> simp [RecoveryPhase, EffectorSequenceNumbers.settled, EffectorSequenceNumbers.at]

/- The number moves to an event before its handler runs (`Running.scala:544,617`). A failure does not take
it back (`Running.scala:541-589`), and a signal keeps the same `HandlingCommands` (`Running.scala:292`), so
the handlers read the refused event until the next `HandlingCommands` returns to the state. The state
never counts the refused event. -/
theorem refused_event_number_stays_until_settled (s : EffectorSequenceNumbers) (n : U64)
    (p : EffectorLifecycle) :
    EffectorSequenceNumbers.with_current s n ⦃ refused =>
      refused.state = s.state ∧ refused.current = some n ∧
      EffectorSequenceNumbers.settled refused p ⦃ r =>
        r.state = s.state ∧
        (p = .HandlingCommands → r.current = some s.state) ∧
        (p ≠ .HandlingCommands → r.current = some n) ⦄ ⦄ := by
  cases p <;>
    simp [EffectorSequenceNumbers.with_current, EffectorSequenceNumbers.settled, EffectorSequenceNumbers.at]

/- `updateLastSequenceNr` takes the higher number (`Running.scala:128-129,798`) and leaves
`_currentSequenceNumber` alone. -/
theorem confirmed_event_never_lowers_state (s : EffectorSequenceNumbers) (n : U64) :
    EffectorSequenceNumbers.confirmed s n ⦃ r =>
      r.state.val = Nat.max s.state.val n.val ∧ r.current = s.current ⦄ := by
  unfold EffectorSequenceNumbers.confirmed
  split <;> simp only [WP.spec_ok, and_true] <;> scalar_tac

/- The recovery ends at `Math.max(highestJournalSeqNr, state.seqNr)`, and the handlers read that number
(`ReplayingEvents.scala:204-208,336-337`). -/
theorem recovery_ends_at_highest_number (s : EffectorSequenceNumbers) (n : U64) :
    EffectorSequenceNumbers.recovered s n ⦃ r =>
      r.state.val = Nat.max s.state.val n.val ∧ r.current = some r.state ⦄ := by
  unfold EffectorSequenceNumbers.recovered EffectorSequenceNumbers.at
  split <;> simp only [WP.spec_ok, and_true] <;> scalar_tac

/- A stored event that the adapter dropped changes nothing that comes later: the recovery ends at the
highest number of the journal all the same (`ReplayingEvents.scala:191,206-208`). -/
theorem recovery_ends_the_same_after_dropped_event (s : EffectorSequenceNumbers) (n highest : U64) :
    (do let r ← EffectorSequenceNumbers.replayed s n (some 0#usize)
        EffectorSequenceNumbers.recovered r highest) ⦃ r =>
      r.state.val = Nat.max s.state.val highest.val ∧ r.current = some r.state ⦄ := by
  have dropped : EffectorSequenceNumbers.replayed s n (some 0#usize) = ok s := by
    simp [EffectorSequenceNumbers.replayed]
  simpa [dropped] using recovery_ends_at_highest_number s highest

/- Every state after the start of the replay is `WithSeqNrAccessible` (`ReplayingEvents.scala:91`,
`Running.scala:260,740,905`), so no later step makes the number unreadable again. -/
theorem readable_sequence_number_stays_readable (s : EffectorSequenceNumbers) (n : U64)
    (p : EffectorLifecycle) (h : s.current ≠ none) :
    EffectorSequenceNumbers.at n ⦃ r => r.current ≠ none ⦄ ∧
    (∀ adapted, EffectorSequenceNumbers.replayed s n adapted ⦃ r => r.current ≠ none ⦄) ∧
    EffectorSequenceNumbers.with_current s n ⦃ r => r.current ≠ none ⦄ ∧
    EffectorSequenceNumbers.confirmed s n ⦃ r => r.current ≠ none ⦄ ∧
    EffectorSequenceNumbers.recovered s n ⦃ r => r.current ≠ none ⦄ ∧
    EffectorSequenceNumbers.settled s p ⦃ r => r.current ≠ none ⦄ := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [EffectorSequenceNumbers.at]
  · intro adapted
    unfold EffectorSequenceNumbers.replayed EffectorSequenceNumbers.at
    split
    · simp
    · split <;> simp [h]
  · simp [EffectorSequenceNumbers.with_current]
  · unfold EffectorSequenceNumbers.confirmed
    split <;> simpa using h
  · unfold EffectorSequenceNumbers.recovered EffectorSequenceNumbers.at
    split <;> simp
  · cases p <;> simp [EffectorSequenceNumbers.settled, EffectorSequenceNumbers.at, h]

end PersistenceTypedDomain.Proofs
