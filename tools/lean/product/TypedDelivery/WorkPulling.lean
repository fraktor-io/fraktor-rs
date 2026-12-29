import TypedDelivery.Generated

/-! # A work pulling producer controller

The theorems state the decisions of `WorkPullingProducerControllerImpl.scala` of Pekko v2.0.0 as
`crates/actor-typed/kernel/specs/interface/work_pulling_producer_controller_contract.qnt` has them:
`onMessage` and `beforeDurableQueue` for the route of a message, `isAskedAgain` and `delivered` for
the request to the producer, `eligible` and `selectWorker` for the worker, and `onAck` for a
confirmation. -/
namespace TypedDelivery.WorkPulling

open Aeneas Aeneas.Std Result
open fraktor_actor_typed_domain.work_pulling_request
open fraktor_actor_typed_domain.work_pulling_route
open fraktor_actor_typed_domain.work_pulling_worker

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:313-314`): only a controller without a
queue refuses a message, and only one that answers no request and comes from no stash. -/
theorem refused_iff_nobody_asked (durable requested stashed worker full : Bool) :
    WorkPullingRoute.decide durable requested stashed worker full = ok .Refuse ↔
      durable = false ∧ requested = false ∧ stashed = false := by
  cases durable <;> cases requested <;> cases stashed <;> cases worker <;> cases full <;>
    simp [WorkPullingRoute.decide]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:331-332, 415-417`): an accepted message
goes to a worker exactly when there is one, whatever the stash holds, and it is stored before it is
sent exactly when there is a queue. -/
theorem goes_to_a_worker_iff_there_is_one (durable requested stashed worker full : Bool) :
    (WorkPullingRoute.decide durable requested stashed worker full = ok .Send ↔
      worker = true ∧ durable = false ∧ (requested = true ∨ stashed = true)) ∧
    (WorkPullingRoute.decide durable requested stashed worker full = ok .Store ↔
      worker = true ∧ durable = true) := by
  cases durable <;> cases requested <;> cases stashed <;> cases worker <;> cases full <;>
    simp [WorkPullingRoute.decide]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:236-239, 333-338, 435-441`): an accepted
message without a worker waits, unless the stash is full. -/
theorem waits_iff_no_worker_and_room (durable requested stashed worker full : Bool) :
    (WorkPullingRoute.decide durable requested stashed worker full = ok .Stash ↔
      worker = false ∧ full = false ∧ (durable = true ∨ requested = true ∨ stashed = true)) ∧
    (WorkPullingRoute.decide durable requested stashed worker full = ok .Overflow ↔
      worker = false ∧ full = true ∧ (durable = true ∨ requested = true ∨ stashed = true)) := by
  cases durable <;> cases requested <;> cases stashed <;> cases worker <;> cases full <;>
    simp [WorkPullingRoute.decide]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:363-366, 370-373`): the producer is asked
again exactly when another worker has demand and the message either answered the open request or was
the last one of the stash while no request was open. -/
theorem asks_again_iff (durable requested stashed more empty : Bool) :
    WorkPullingRequest.after_message durable requested stashed more empty = ok (some .Ask) ↔
      more = true ∧ ((requested = true ∧ stashed = false) ∨
        (requested = false ∧ stashed = true ∧ empty = true)) := by
  cases durable <;> cases requested <;> cases stashed <;> cases more <;> cases empty <;>
    simp [WorkPullingRequest.after_message]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:380-382`): a message of the stash does not
answer the request that is open. -/
theorem request_stays_open_iff (durable requested stashed more empty : Bool) :
    WorkPullingRequest.after_message durable requested stashed more empty = ok (some .KeepOpen) ↔
      requested = true ∧ stashed = true := by
  cases durable <;> cases requested <;> cases stashed <;> cases more <;> cases empty <;>
    simp [WorkPullingRequest.after_message]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:367-369, 374-379, 383-385`): otherwise the
controller waits for the next demand. -/
theorem waits_for_demand_iff (durable requested stashed more empty : Bool) :
    WorkPullingRequest.after_message durable requested stashed more empty = ok (some .Wait) ↔
      (requested = true ∧ stashed = false ∧ more = false) ∨
      (requested = false ∧ stashed = true ∧ (more = false ∨ empty = false)) ∨
      (durable = true ∧ requested = false ∧ stashed = false) := by
  cases durable <;> cases requested <;> cases stashed <;> cases more <;> cases empty <;>
    simp [WorkPullingRequest.after_message]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:386-389`): the one invalid combination is
the message that `refused_iff_nobody_asked` refuses, so no accepted message reaches it. -/
theorem invalid_combination_is_refused (durable requested stashed more empty worker full : Bool) :
    WorkPullingRequest.after_message durable requested stashed more empty = ok none ↔
      WorkPullingRoute.decide durable requested stashed worker full = ok .Refuse := by
  cases durable <;> cases requested <;> cases stashed <;> cases more <;> cases empty <;>
    cases worker <;> cases full <;>
    simp [WorkPullingRequest.after_message, WorkPullingRoute.decide]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:552-560`): demand asks the producer exactly
once, and a request is open afterwards. -/
theorem demand_asks_once (requested : Bool) :
    ∃ r, WorkPullingRequest.after_demand requested = ok r ∧ (r = .Ask ↔ requested = false) ∧
      r.is_open = ok true := by
  cases requested
  · exact ⟨.Ask, rfl, by simp, by simp [WorkPullingRequest.is_open]⟩
  · exact ⟨.KeepOpen, rfl, by simp, by simp [WorkPullingRequest.is_open]⟩

/-- The producer has an open request exactly after `Ask` and `KeepOpen`
(`WorkPullingProducerControllerImpl.scala:362-391`). -/
theorem open_iff_not_waiting (r : WorkPullingRequest) :
    ∃ b, r.is_open = ok b ∧ (b = false ↔ r = .Wait) := by
  cases r <;> simp [WorkPullingRequest.is_open]

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:398-405`): a worker can be chosen exactly
when it has demand and no message waits for the storage with it. -/
theorem eligible_iff (demand preselected : Bool) :
    WorkPullingWorker.is_eligible demand preselected = ok true ↔
      demand = true ∧ preselected = false := by
  cases demand <;> cases preselected <;>
    simp [WorkPullingWorker.is_eligible]

private theorem rem_total (a b : U64) (h : b.val ≠ 0) :
    ∃ r, (a % b : Result U64) = ok r ∧ r.val = a.val % b.val := by
  have hs := UScalar.rem_spec (x := a) (y := b) h
  cases ha : (a % b : Result U64) with
  | ret r => exact ⟨r, rfl, by simpa [ha] using hs⟩
  | _ => simp [ha] at hs

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:406-411`): nobody is chosen exactly when no
worker is eligible, and a choice is always one of the eligible workers. -/
theorem choice_is_eligible (draw eligible : U64) :
    ∃ r, WorkPullingWorker.choose draw eligible = ok r ∧ (r = none ↔ eligible.val = 0) ∧
      ∀ i : U64, r = some i → i.val < eligible.val := by
  unfold WorkPullingWorker.choose
  by_cases h : eligible = 0#u64
  · exact ⟨none, by simp [h], by simp [h], by simp⟩
  · have hne : eligible.val ≠ 0 := fun hv => h (UScalar.eq_of_val_eq (by simpa using hv))
    obtain ⟨i, hi, hval⟩ := rem_total draw eligible hne
    refine ⟨some i, by simp [h, hi], by simpa using hne, ?_⟩
    rintro j hj
    obtain rfl := Option.some.inj hj
    rw [hval]
    exact Nat.mod_lt _ (Nat.pos_of_ne_zero hne)

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:409`): the draw can reach every eligible
worker, as `nextInt` does. -/
theorem every_worker_can_be_chosen (i eligible : U64) (h : i.val < eligible.val) :
    ∃ draw, WorkPullingWorker.choose draw eligible = ok (some i) := by
  have hne : eligible.val ≠ 0 := Nat.ne_of_gt (Nat.lt_of_le_of_lt (Nat.zero_le _) h)
  have hz : ¬ eligible = 0#u64 := fun hv => hne (by simp [hv])
  obtain ⟨r, hr, hval⟩ := rem_total i eligible hne
  have : r = i := UScalar.eq_of_val_eq (by rw [hval]; exact Nat.mod_eq_of_lt h)
  exact ⟨i, by simp [WorkPullingWorker.choose, hz, hr, this]⟩

/-- What the controller does with the messages of a worker on a confirmation: the confirmed ones, and
the ones that stay. -/
def split (confirmed : U64) : List U64 → Result (List U64 × List U64)
  | [] => ok ([], [])
  | seq :: rest => do
    let done ← WorkPullingWorker.is_confirmed seq confirmed
    let (reached, stays) ← split confirmed rest
    ok (if done then (seq :: reached, stays) else (reached, seq :: stays))

/-- Pekko v2.0.0 (`WorkPullingProducerControllerImpl.scala:503-526`), for every confirmation and every
list of messages: each message is on exactly one side, in its order, and the confirmed ones are those
whose sequence the confirmation reaches. -/
theorem confirmation_splits_the_messages (confirmed : U64) (seqs : List U64) :
    split confirmed seqs = ok
      (seqs.filter (fun seq => decide (seq.val ≤ confirmed.val)),
       seqs.filter (fun seq => decide (confirmed.val < seq.val))) := by
  induction seqs with
  | nil => rfl
  | cons seq rest ih =>
    have hc : WorkPullingWorker.is_confirmed seq confirmed = ok (decide (seq.val ≤ confirmed.val)) := rfl
    by_cases h : seq.val ≤ confirmed.val
    · simp [split, ih, hc, h, Nat.not_lt.mpr h]
    · simp [split, ih, hc, h, Nat.lt_of_not_le h]

end TypedDelivery.WorkPulling
