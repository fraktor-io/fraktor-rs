import EventSourcedEffectBridge.Funs

namespace EventSourcedEffectBridge.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_typed_domain.event_sourcing.effect_bridge
open effect_dispatch_plan effect_kind

/- Apache Pekko v2.0.0, persistence-typed/internal/Running.scala:594-658.
   Empty batches complete synchronously. Every positive length needs a journal acknowledgement. -/
theorem persist_zero_events_writes_no_journal (stop drain : Bool) :
    classify_effect_dispatch (.Persist 0#usize) stop drain ⦃ p =>
      p.writes_journal = false ∧ p.valid = true ∧ p.stops_after_side_effects = stop ∧
      p.unstashes_after_side_effects = drain ⦄ := by
  cases stop <;> simp [classify_effect_dispatch]

theorem persist_nonempty_writes_journal (n : Usize) (stop drain : Bool) :
    classify_effect_dispatch (.Persist n) stop drain ⦃ p =>
      (p.writes_journal = true ↔ n.val > 0) ∧ p.publishes_unhandled = false ∧
      p.stashes_command = false ∧ p.valid = true ⦄ := by
  cases stop <;> simp [classify_effect_dispatch]

/- Effect.scala:81-83,196-205,237-246 and Running.scala:694-696.
   Even a request outside the reply type's capabilities cannot stop a stashed command. -/
theorem stash_never_writes_and_never_stops (stop drain : Bool) :
    classify_effect_dispatch .Stash stop drain ⦃ p =>
      p.writes_journal = false ∧ p.stashes_command = true ∧ p.stops_after_side_effects = false ∧
      (p.valid = true ↔ stop = false) ∧ p.unstashes_after_side_effects = drain ⦄ := by
  cases stop <;> simp [classify_effect_dispatch]

/- Running.scala:685-692. Reporting and ordinary reads both run their continuations. -/
theorem unhandled_publishes_and_never_writes (stop drain : Bool) :
    classify_effect_dispatch .Unhandled stop drain ⦃ p =>
      p.publishes_unhandled = true ∧ p.writes_journal = false ∧ p.stashes_command = false ∧
      p.stops_after_side_effects = stop ∧ p.unstashes_after_side_effects = drain ⦄ := by
  cases stop <;> simp [classify_effect_dispatch]

theorem read_only_does_not_dispose_command (stop drain : Bool) :
    classify_effect_dispatch .PersistNothing stop drain ⦃ p =>
      p.publishes_unhandled = false ∧ p.writes_journal = false ∧ p.stashes_command = false ∧
      p.stops_after_side_effects = stop ∧ p.unstashes_after_side_effects = drain ⦄ := by
  cases stop <;> simp [classify_effect_dispatch]

/- Running.scala:1009-1041 and StashManagement.scala:77-88. Stop selects the final
   behavior independently of whether a user-stash turn was requested. -/
theorem stop_preserves_drain_request (kind : EffectKind) (drain : Bool) :
    classify_effect_dispatch kind true drain ⦃ p =>
      p.unstashes_after_side_effects = drain ∧
      (p.valid = true ↔ p.stops_after_side_effects = true) ∧
      (p.stops_after_side_effects = true ↔ kind ≠ .Stash) ⦄ := by
  cases kind <;> simp [classify_effect_dispatch]

end EventSourcedEffectBridge.Proofs
