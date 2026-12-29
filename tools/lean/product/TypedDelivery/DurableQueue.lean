import TypedDelivery.Proofs

/-! # A producer controller with a durable queue

The cleanup theorems state what `DurableProducerQueue.State.cleanupPartialChunkedMessages` of
Pekko v2.0.0 (`DurableProducerQueue.scala:104-133`) leaves of any list of stored messages:
`onlyCompleteMessagesSurvive` of
`crates/actor-typed/kernel/specs/interface/durable_producer_queue_contract.qnt`. `Complete` is
`isComplete` there, and `keepComplete` is the loop of `State::cleanup_partial_chunked_messages`
in `crates/actor-typed/kernel/src/delivery/durable_producer_queue/state.rs` over the extracted
functions.

The other theorems state `createState`, `storeAgain` and `timedOut` of
`crates/actor-typed/kernel/specs/interface/typed_delivery_durable_queue_contract.qnt`. -/
namespace TypedDelivery.DurableQueue

open Aeneas Aeneas.Std Result
open fraktor_actor_typed_domain.chunk_collection fraktor_actor_typed_domain.delivery_demand
open fraktor_actor_typed_domain.durable_queue_attempt
open fraktor_actor_typed_domain.durable_queue_progress

/-- What the cleanup reads of a stored message. -/
structure Part where
  seq : U64
  first : Bool
  last : Bool

/-- The chunks that wait for the last one of their message, and what stays. -/
structure Kept where
  waiting : List Part
  complete : List Part
  progress : DurableQueueProgress

/-- One stored message of the loop. -/
def keepComplete (kept : Kept) (p : Part) : Result Kept := do
  let place ← ChunkCollection.decide p.first p.last
  match place with
  | .Begin => ok { kept with waiting := [p] }
  | .Append => ok { kept with waiting := kept.waiting ++ [p] }
  | .Complete => do
    let progress ← kept.progress.store p.seq
    ok ⟨[], kept.complete ++ kept.waiting ++ [p], progress⟩
  | .Whole => do
    let progress ← kept.progress.store p.seq
    ok ⟨[], kept.complete ++ [p], progress⟩

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:107-109`) keeps the original progress when
every message is whole, including when there are no unconfirmed messages. -/
def cleanup (progress : DurableQueueProgress) (parts : List Part) : Result Kept :=
  if parts.all (fun p => p.first && p.last) then ok ⟨[], parts, progress⟩
  else do
    let start ← progress.without_messages
    parts.foldlM keepComplete ⟨[], [], start⟩

/-- Every chunk that is not the last one stands directly before the next chunk of its message. -/
def Complete : List Part → Prop
  | [] => True
  | [p] => p.last = true
  | p :: q :: rest => (p.last = true ∨ q.first = false) ∧ Complete (q :: rest)

/-- The sequence behind the last one that stays. -/
def behind (highest : U64) (complete : List Part) : ℕ :=
  match complete.getLast? with
  | none => min (highest.val + 1) U64.max
  | some p => min (p.seq.val + 1) U64.max

private theorem saturating_succ (a : U64) :
    (core.num.U64.saturating_add a 1#u64).val = min (a.val + 1) U64.max := by
  rw [Proofs.saturating_add_val]; rfl

private theorem saturating_pred {a : U64} (h : 0 < a.val) :
    (core.num.U64.saturating_sub a 1#u64).val + 1 = a.val := by
  rw [Proofs.saturating_sub_val]
  exact Nat.sub_add_cancel h

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:83-85`): the next message comes directly behind a
stored one, for every sequence that has a successor, and nothing counts as confirmed. -/
theorem store_goes_on_behind (d : DurableQueueProgress) (seq : U64) :
    ∃ r, d.store seq = ok r ∧ r.current.val = min (seq.val + 1) U64.max ∧
      r.highest_confirmed = d.highest_confirmed :=
  ⟨{ d with current := core.num.U64.saturating_add seq 1#u64 },
    by simp [DurableQueueProgress.store, lift], saturating_succ seq, rfl⟩

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:94-95`): the highest confirmation never falls, and the
next sequence stays. -/
theorem confirm_takes_the_maximum (d : DurableQueueProgress) (seq : U64) :
    ∃ r, d.confirm seq = ok r ∧
      r.highest_confirmed.val = max d.highest_confirmed.val seq.val ∧ r.current = d.current := by
  unfold DurableQueueProgress.confirm
  by_cases h : seq > d.highest_confirmed
  · exact ⟨{ d with highest_confirmed := seq }, by simp [h], (Nat.max_eq_right (Nat.le_of_lt h)).symm, rfl⟩
  · exact ⟨d, by simp [h], (Nat.max_eq_left (Nat.le_of_not_lt h)).symm, rfl⟩

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:91-93`): a confirmation removes a message exactly when
it has the same qualifier and reaches its sequence. -/
theorem removed_iff_reached (stored confirmed : U64) (same : Bool) :
    ∃ b, DurableQueueProgress.keeps stored confirmed same = ok b ∧
      (b = false ↔ same = true ∧ stored.val ≤ confirmed.val) := by
  unfold DurableQueueProgress.keeps
  cases same
  · exact ⟨true, rfl, by simp⟩
  · exact ⟨_, rfl, by simp⟩

/-- The total form of `keepComplete`. -/
private def keep (kept : Kept) (p : Part) : Kept :=
  let stored : DurableQueueProgress :=
    { kept.progress with current := core.num.U64.saturating_add p.seq 1#u64 }
  if p.last then ⟨[], kept.complete ++ (if p.first then [] else kept.waiting) ++ [p], stored⟩
  else { kept with waiting := (if p.first then [] else kept.waiting) ++ [p] }

private theorem keepComplete_total (kept : Kept) (p : Part) :
    keepComplete kept p = ok (keep kept p) := by
  obtain ⟨seq, first, last⟩ := p
  cases first <;> cases last <;>
    simp [keepComplete, keep, ChunkCollection.decide, DurableQueueProgress.store, lift]

private theorem fold_total (parts : List Part) (kept : Kept) :
    parts.foldlM keepComplete kept = ok (parts.foldl keep kept) := by
  induction parts generalizing kept with
  | nil => rfl
  | cons p rest ih => simp [List.foldlM_cons, keepComplete_total, ih]

private def start (d : DurableQueueProgress) : Kept :=
  ⟨[], [], { d with current := core.num.U64.saturating_add d.highest_confirmed 1#u64 }⟩

private theorem cleanup_total (d : DurableQueueProgress) (parts : List Part) :
    cleanup d parts = ok (if parts.all (fun p => p.first && p.last) then
      ⟨[], parts, d⟩ else parts.foldl keep (start d)) := by
  unfold cleanup
  split <;> simp [DurableQueueProgress.without_messages, lift, fold_total, start]

private theorem complete_append {a b : List Part} (ha : Complete a) (hb : Complete b) :
    Complete (a ++ b) := by
  induction a with
  | nil => exact hb
  | cons p rest ih =>
    cases rest with
    | nil =>
      cases b with
      | nil => exact ha
      | cons q more => exact ⟨.inl ha, hb⟩
    | cons q more => exact ⟨ha.1, ih ha.2⟩

private theorem complete_whole (parts : List Part)
    (h : parts.all (fun p => p.first && p.last) = true) : Complete parts := by
  induction parts with
  | nil => trivial
  | cons p rest ih =>
    rw [List.all_cons, Bool.and_eq_true, Bool.and_eq_true] at h
    exact complete_append (a := [p]) h.1.2 (ih h.2)

private theorem complete_chunks {waiting : List Part} {p : Part}
    (h : ∀ q ∈ waiting.tail, q.first = false) (hf : p.first = false) (hl : p.last = true) :
    Complete (waiting ++ [p]) := by
  induction waiting with
  | nil => exact hl
  | cons w rest ih =>
    have hrest : Complete (rest ++ [p]) := ih fun q hq => h q (List.mem_of_mem_tail hq)
    cases rest with
    | nil => exact ⟨.inr hf, hrest⟩
    | cons q more => exact ⟨.inr (h q (by simp)), hrest⟩

private structure Holds (seen : List Part) (highest : U64) (kept : Kept) : Prop where
  waiting : ∀ q ∈ kept.waiting.tail, q.first = false
  complete : Complete kept.complete
  sublist : (kept.complete ++ kept.waiting).Sublist seen
  confirmed : kept.progress.highest_confirmed = highest
  current : kept.progress.current.val = behind highest kept.complete

private theorem holds_keep {seen : List Part} {highest : U64} {kept : Kept} (p : Part)
    (h : Holds seen highest kept) : Holds (seen ++ [p]) highest (keep kept p) := by
  have hall : (kept.complete ++ kept.waiting ++ [p]).Sublist (seen ++ [p]) :=
    h.sublist.append (List.Sublist.refl _)
  have hdrop : (kept.complete ++ [p]).Sublist (seen ++ [p]) :=
    ((List.sublist_append_left _ _).trans h.sublist).append (List.Sublist.refl _)
  obtain ⟨seq, first, last⟩ := p
  cases first <;> cases last
  · refine ⟨?_, h.complete, by simpa [keep] using hall, h.confirmed, h.current⟩
    intro q hq
    cases hw : kept.waiting with
    | nil => simp [keep, hw] at hq
    | cons w rest =>
      have : q ∈ rest ∨ q = ⟨seq, false, false⟩ := by simpa [keep, hw] using hq
      rcases this with hq | rfl
      · exact h.waiting q (by simpa [hw] using hq)
      · rfl
  · refine ⟨by simp [keep], ?_, by simpa [keep] using hall, h.confirmed, ?_⟩
    · have := complete_append h.complete
        (complete_chunks (p := ⟨seq, false, true⟩) h.waiting rfl rfl)
      simpa [keep] using this
    · simp [keep, behind, saturating_succ]
  · exact ⟨by simp [keep], h.complete, by simpa [keep] using hdrop, h.confirmed, h.current⟩
  · refine ⟨by simp [keep], ?_, by simpa [keep] using hdrop, h.confirmed, ?_⟩
    · have := complete_append h.complete (b := [⟨seq, true, true⟩]) rfl
      simpa [keep] using this
    · simp [keep, behind, saturating_succ]

private theorem holds_fold {highest : U64} (parts : List Part) {seen : List Part} {kept : Kept}
    (h : Holds seen highest kept) : Holds (seen ++ parts) highest (parts.foldl keep kept) := by
  induction parts generalizing seen kept with
  | nil => simpa using h
  | cons p rest ih => simpa using ih (holds_keep p h)

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:104-133`), for every list of stored messages and every
progress: the cleanup never fails, what stays are complete messages in their order, no confirmation
is lost, and an all-whole queue retains its sequence. Only a queue with chunks recomputes
the next sequence from the last complete message or the highest confirmation. -/
theorem cleanup_leaves_complete_messages (d : DurableQueueProgress) (parts : List Part) :
    ∃ kept, cleanup d parts = ok kept ∧ Complete kept.complete ∧
      kept.complete.Sublist parts ∧
      kept.progress.highest_confirmed = d.highest_confirmed ∧
      (if parts.all (fun p => p.first && p.last) then kept.complete = parts ∧ kept.progress = d
       else kept.progress.current.val = behind d.highest_confirmed kept.complete) := by
  refine ⟨_, cleanup_total d parts, ?_⟩
  split
  · rename_i h
    exact ⟨complete_whole parts h, List.Sublist.refl _, rfl, rfl, rfl⟩
  have hstart : Holds [] d.highest_confirmed (start d) :=
    ⟨by simp [start], trivial, by simp [start], rfl, by simp [start, behind, saturating_succ]⟩
  have h := holds_fold parts hstart
  rw [List.nil_append] at h
  exact ⟨h.complete, (List.sublist_append_left _ _).trans h.sublist,
    h.confirmed, h.current⟩

private theorem keep_only_adds (parts : List Part) (kept : Kept) :
    ∃ more, (parts.foldl keep kept).complete = kept.complete ++ more := by
  induction parts generalizing kept with
  | nil => exact ⟨[], by simp⟩
  | cons p rest ih =>
    obtain ⟨more, h⟩ := ih (keep kept p)
    have hstep : ∃ x, (keep kept p).complete = kept.complete ++ x := by
      cases hl : p.last
      · exact ⟨[], by simp [keep, hl]⟩
      · exact ⟨(if p.first then [] else kept.waiting) ++ [p], by simp [keep, hl]⟩
    obtain ⟨x, hx⟩ := hstep
    exact ⟨x ++ more, by rw [List.foldl_cons, h, hx, List.append_assoc]⟩

private theorem fold_middle (middle : List Part) (kept : Kept)
    (h : ∀ q ∈ middle, q.first = false ∧ q.last = false) :
    middle.foldl keep kept = { kept with waiting := kept.waiting ++ middle } := by
  induction middle generalizing kept with
  | nil => simp
  | cons q rest ih =>
    have hq := h q (by simp)
    rw [List.foldl_cons, ih _ fun r hr => h r (by simp [hr])]
    simp [keep, hq.1, hq.2]

/-- Pekko v2.0.0 (`DurableProducerQueue.scala:114-130`): no complete message is lost, whatever stands
before and behind it. A message is one whole part, or a first chunk, any number of chunks between, and
a last chunk. -/
theorem cleanup_keeps_every_complete_message (d : DurableQueueProgress)
    (before message after : List Part)
    (h : (∃ p : Part, p.first = true ∧ p.last = true ∧ message = [p]) ∨
      ∃ (b e : Part) (middle : List Part), b.first = true ∧ b.last = false ∧
        (∀ q ∈ middle, q.first = false ∧ q.last = false) ∧ e.first = false ∧ e.last = true ∧
        message = b :: middle ++ [e]) :
    ∃ kept, cleanup d (before ++ message ++ after) = ok kept ∧ message <:+: kept.complete := by
  refine ⟨_, cleanup_total _ _, ?_⟩
  split
  · exact ⟨before, after, rfl⟩
  rw [List.foldl_append, List.foldl_append]
  generalize before.foldl keep (start d) = kept
  obtain ⟨more, hmore⟩ := keep_only_adds after (message.foldl keep kept)
  have hmessage : (message.foldl keep kept).complete = kept.complete ++ message := by
    rcases h with ⟨p, hf, hl, rfl⟩ | ⟨b, e, middle, hbf, hbl, hmid, hef, hel, rfl⟩
    · simp [keep, hf, hl]
    · rw [List.cons_append, List.foldl_cons, List.foldl_append, fold_middle middle _ hmid]
      simp [keep, hbf, hbl, hef, hel]
  exact ⟨kept.complete, more, by rw [hmore, hmessage]⟩

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:249-256, 330-341`): a controller that starts with the
progress of its queue gives the next message the sequence that the queue expects. It takes exactly one
message before a request of the consumer when everything is confirmed, and none otherwise. The queue
counts from one (`DurableProducerQueue.scala:74`). -/
theorem restart_goes_on_where_the_queue_is (d : DurableQueueProgress) (all_confirmed : Bool)
    (h : 0 < d.current.val) :
    ∃ r, d.demand all_confirmed = ok r ∧ r.sent.val + 1 = d.current.val ∧
      r.through = d.current ∧ r.confirmed = d.highest_confirmed ∧
      (all_confirmed = false → r.send = ok none) ∧
      (all_confirmed = true → ∃ next, r.send = ok (some next) ∧
        next.sent.val = d.current.val ∧ next.requested = false) := by
  have hsent := saturating_pred h
  let demand : DeliveryDemand := ⟨core.num.U64.saturating_sub d.current 1#u64, d.current,
    d.highest_confirmed, all_confirmed⟩
  refine ⟨demand, by simp [demand, DurableQueueProgress.demand, lift], hsent, rfl, rfl, ?_, ?_⟩
  · intro hc
    exact Proofs.unrequested_message_is_refused _ hc
  · intro hc
    have hroom : demand.sent.val < demand.through.val :=
      Nat.lt_of_lt_of_eq (Nat.lt_succ_self _) hsent
    obtain ⟨next, hn, hs, -, -, hreq⟩ :=
      Proofs.send_asks_again_below_the_limit demand hc hroom
    refine ⟨next, hn, by rw [hs]; exact hsent, ?_⟩
    have hnot : ¬ next.requested = true := fun hr =>
      Nat.lt_irrefl _ (Nat.lt_of_le_of_lt (Nat.le_of_eq hsent.symm) (hreq.mp hr))
    simpa using hnot

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:606-637`): the message that is stored again gets the
sequence of its first chunk, and neither the request nor the limits change. Sequences start at one. -/
theorem rewind_gives_the_first_chunk_its_sequence (d : DeliveryDemand) (first : U64)
    (h : 0 < first.val) :
    ∃ r, d.rewind first = ok r ∧ r.sent.val + 1 = first.val ∧ r.requested = d.requested ∧
      r.through = d.through ∧ r.confirmed = d.confirmed := by
  exact ⟨{ d with sent := core.num.U64.saturating_sub first 1#u64 },
    by simp [DeliveryDemand.rewind, lift], saturating_pred h, rfl, rfl, rfl⟩

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:301-312, 590-603`): the controller asks again exactly
while fewer than `limit` asks have failed, and counts every ask. -/
theorem retry_below_the_limit (attempt limit : U32) :
    ∃ r, DurableQueueAttempt.retry attempt limit = ok r ∧
      (r = none ↔ limit.val ≤ attempt.val) ∧
      ∀ next : U32, r = some next → next.val = attempt.val + 1 := by
  unfold DurableQueueAttempt.retry
  by_cases h : attempt ≥ limit
  · exact ⟨none, by simp [h], by simpa using h, by simp⟩
  · have hlt : attempt.val < limit.val := Nat.lt_of_not_le h
    obtain ⟨n, hn, hval⟩ : ∃ n, attempt + 1#u32 = ok n ∧ n.val = attempt.val + 1 := by
      have hs := U32.add_spec (x := attempt) (y := 1#u32) (by scalar_tac)
      cases ha : (attempt + 1#u32 : Result U32) with
      | ret n => exact ⟨n, rfl, by simpa [ha] using hs⟩
      | _ => simp [ha] at hs
    refine ⟨some n, by simp [h, hn], by simpa using hlt, ?_⟩
    rintro next hnext
    obtain rfl := Option.some.inj hnext
    exact hval

end TypedDelivery.DurableQueue
