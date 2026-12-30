import StreamDomain.Funs

/-!
The processor between a publisher and the subscriber of a materialized stream, proved for every order in
which the signals of the two sides arrive and for every demand.

Line numbers refer to `stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala` of Apache
Pekko v2.0.0.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `the_side_that_comes_second_connects` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `demandReachesThePublisher`, `IslandStarts`, `PublisherSubscribes` |
| `one_handshake_and_one_end` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `everyEndArrives` |
| `the_end_waits_for_the_subscriber` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `everyEndArrives`, `PublisherEnds` |
| `one_publisher_and_one_subscriber_stay` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `onlyOnePublisherStays`, `OtherPublisherSubscribes` |
| `an_element_passes_iff_a_subscriber_is_connected` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `everyElementArrives`, `PublisherSends` |
| `an_early_element_is_refused_once` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `publisherHearsOfAnEarlyElement`, `PublisherSendsTooEarly` |
| `nothing_follows_the_end` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `cancellationReachesThePublisher`, `ConsumerLeaves` |
| `demand_waits_for_the_handshake` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `demandWaitsForTheHandshake` |
| `an_open_gate_passes_each_request` | `crates/stream/kernel/specs/interface/source_as_subscriber_contract.qnt` | `ConsumerAsks` |
-/

namespace StreamDomain.Proofs.VirtualProcessor

open Aeneas Aeneas.Std Result fraktor_stream_domain.boundary.virtual_processor

abbrev Phase := virtual_processor_phase.VirtualProcessorPhase
abbrev Gate := demand_gate.DemandGate

attribute [local simp] virtual_processor_phase.VirtualProcessorPhase.subscribe
  virtual_processor_phase.VirtualProcessorPhase.on_subscribe
  virtual_processor_phase.VirtualProcessorPhase.established
  virtual_processor_phase.VirtualProcessorPhase.on_end
  virtual_processor_phase.VirtualProcessorPhase.on_next
  virtual_processor_phase.VirtualProcessorPhase.has_actual_subscriber

/-- What the two sides signal. `leaves` is every assignment of `Inert` by the subscription
(StreamLayout.scala:417-424, 441-444) and by a subscriber that throws (:248-253, 377-381). -/
inductive Signal where
  | subscribe | onSubscribe | established | ends | next | leaves

/-- What the subscriber gets in one step or in many. -/
structure Heard where
  handshakes : Nat
  ends : Nat

/-- One signal, with what the subscriber hears of it. The end that waited for the handshake is delivered
and `Inert` follows (StreamLayout.scala:229-230, 236-237). -/
def step (phase : Phase) : Signal → Result (Phase × Heard)
  | .subscribe => do
    let (after, verdict) ← phase.subscribe
    ok (after, match verdict with
      | .Establish => ⟨1, 0⟩
      | .End => ⟨0, 1⟩
      | .Keep | .Reject => ⟨0, 0⟩)
  | .onSubscribe => do
    let (after, verdict) ← phase.on_subscribe
    ok (after, match verdict with
      | .Establish => ⟨1, 0⟩
      | .Keep | .Cancel => ⟨0, 0⟩)
  | .established => do
    let (after, verdict) ← phase.established
    ok (match verdict with
      | .End => (.Inert, ⟨0, 1⟩)
      | .Open | .Cancel => (after, ⟨0, 0⟩))
  | .ends => do
    let (after, verdict) ← phase.on_end
    ok (after, match verdict with
      | .Forward | .ForwardUnsubscribed => ⟨0, 1⟩
      | .Keep | .Ignore => ⟨0, 0⟩)
  | .next => do
    let (after, verdict) ← phase.on_next
    ok (after, match verdict with
      | .RefuseAndTell => ⟨0, 1⟩
      | .Forward | .RefuseAndKeep | .Ignore => ⟨0, 0⟩)
  | .leaves => ok (.Inert, ⟨0, 0⟩)

/-- Any signals in any order. -/
def run (phase : Phase) : List Signal → Result (Phase × Heard)
  | [] => ok (phase, ⟨0, 0⟩)
  | signal :: rest => do
    let (after, heard) ← step phase signal
    let (last, later) ← run after rest
    ok (last, ⟨heard.handshakes + later.handshakes, heard.ends + later.ends⟩)

/-- How many handshakes can still come. -/
def handshakesLeft : Phase → Nat
  | .Vacant | .SubscriberWaits | .SubscriptionWaits => 1
  | _ => 0

/-- How many ends can still come. -/
def endsLeft : Phase → Nat
  | .Inert => 0
  | _ => 1

theorem step_spends (phase : Phase) (signal : Signal) :
    ∃ after heard, step phase signal = ok (after, heard) ∧
      heard.handshakes + handshakesLeft after ≤ handshakesLeft phase ∧
      heard.ends + endsLeft after ≤ endsLeft phase := by
  cases phase <;> cases signal <;> simp [step, handshakesLeft, endsLeft]

theorem run_spends (signals : List Signal) (phase : Phase) :
    ∃ last heard, run phase signals = ok (last, heard) ∧
      heard.handshakes + handshakesLeft last ≤ handshakesLeft phase ∧
      heard.ends + endsLeft last ≤ endsLeft phase := by
  induction signals generalizing phase with
  | nil => exact ⟨phase, ⟨0, 0⟩, rfl, by simp, by simp⟩
  | cons signal rest ih =>
    obtain ⟨after, heard, stepped, handshakes, ends⟩ := step_spends phase signal
    obtain ⟨last, later, ran, handshakes', ends'⟩ := ih after
    refine ⟨last, ⟨heard.handshakes + later.handshakes, heard.ends + later.ends⟩, ?_, ?_, ?_⟩
    · simp [run, stepped, ran]
    · simp only; scalar_tac
    · simp only; scalar_tac

/- Informal: whatever the publisher, the subscribers and the subscription do, the processor handles it, the
subscriber gets `onSubscribe` from it at most once (rule 2.12) and at most one completion or failure
(rule 1.7). StreamLayout.scala:138-383. -/
theorem one_handshake_and_one_end (signals : List Signal) :
    ∃ last heard, run .Vacant signals = ok (last, heard) ∧
      heard.handshakes ≤ 1 ∧ heard.ends ≤ 1 := by
  obtain ⟨last, heard, ran, handshakes, ends⟩ := run_spends signals .Vacant
  exact ⟨last, heard, ran, Nat.le_trans (Nat.le_add_right _ _) handshakes,
    Nat.le_trans (Nat.le_add_right _ _) ends⟩

/- Informal: the first side waits and the second one starts the handshake, in both orders
(StreamLayout.scala:142-145, 182-185). -/
theorem the_side_that_comes_second_connects :
    run .Vacant [.subscribe, .onSubscribe] = ok (.Establishing, ⟨1, 0⟩) ∧
      run .Vacant [.onSubscribe, .subscribe] = ok (.Establishing, ⟨1, 0⟩) ∧
      run .Vacant [.subscribe, .onSubscribe, .established] = ok (.Both, ⟨1, 0⟩) ∧
      run .Vacant [.onSubscribe, .subscribe, .established] = ok (.Both, ⟨1, 0⟩) := by
  simp [run, step]

/- Informal: an end before the subscriber or in its handshake is told as soon as the subscriber can hear it
(StreamLayout.scala:146-147, 229-237, 263-266, 270-274). -/
theorem the_end_waits_for_the_subscriber :
    run .Vacant [.ends, .subscribe] = ok (.Inert, ⟨0, 1⟩) ∧
      run .Vacant [.onSubscribe, .ends, .subscribe] = ok (.Inert, ⟨0, 1⟩) ∧
      run .Vacant [.subscribe, .ends] = ok (.Inert, ⟨0, 1⟩) ∧
      run .Vacant [.subscribe, .onSubscribe, .ends, .established] = ok (.Inert, ⟨1, 1⟩) := by
  simp [run, step]

/- Informal: a second subscriber is rejected exactly when one has come already, and a second subscription is
cancelled exactly when a publisher has come already. The phase stays (StreamLayout.scala:151-156,
186-195). -/
theorem one_publisher_and_one_subscriber_stay (phase : Phase) :
    (phase.subscribe = ok (phase, .Reject) ↔
        phase ≠ .Vacant ∧ phase ≠ .SubscriptionWaits ∧ phase ≠ .EndWaits) ∧
      (phase.on_subscribe = ok (phase, .Cancel) ↔ phase ≠ .Vacant ∧ phase ≠ .SubscriberWaits) := by
  cases phase <;> simp

/- Informal: an element goes on exactly when a subscriber has its subscription and has not ended, and it
changes nothing (StreamLayout.scala:350-352, 361-363). -/
theorem an_element_passes_iff_a_subscriber_is_connected (phase : Phase) :
    phase.on_next = ok (phase, .Forward) ↔ phase.has_actual_subscriber = ok true := by
  cases phase <;> simp

/- Informal: an element that nobody asked for ends the stream, and the next one is dropped
(StreamLayout.scala:353-360, 364-369). -/
theorem an_early_element_is_refused_once (phase : Phase)
    (early : phase = .Vacant ∨ phase = .SubscriptionWaits ∨ phase = .SubscriberWaits) :
    ∃ after refusal, phase.on_next = ok (after, refusal) ∧
      (refusal = .RefuseAndKeep ∨ refusal = .RefuseAndTell) ∧ after.on_next = ok (after, .Ignore) := by
  rcases early with rfl | rfl | rfl <;> simp

/- Informal: `Inert` stays, and the subscriber hears nothing any more (StreamLayout.scala:152, 190, 238, 281,
314, 370). -/
theorem nothing_follows_the_end (signals : List Signal) :
    run .Inert signals = ok (.Inert, ⟨0, 0⟩) := by
  induction signals with
  | nil => rfl
  | cons signal rest ih =>
    have stepped : step .Inert signal = ok (.Inert, ⟨0, 0⟩) := by cases signal <;> simp [step]
    simp [run, stepped, ih]

/-- Requests in a row, with what went to the publisher. -/
def requests (gate : Gate) : List I64 → Result (Gate × List I64)
  | [] => ok (gate, [])
  | n :: rest => do
    let (after, passed) ← gate.request n
    let (last, later) ← requests after rest
    ok (last, passed :: later)

/-- The sum of the demand. -/
def total (demands : List I64) : Int := (demands.map (·.val)).sum

theorem wrapping_add_is_bmod (a b : I64) :
    (core.num.I64.wrapping_add a b).val = (a.val + b.val).bmod (2 ^ 64) := by
  exact core.num.I64.wrapping_add_val_eq a b

theorem buffered (demands : List I64) (before : I64) :
    ∃ sum : I64, requests (.Buffering before) demands =
        ok (.Buffering sum, demands.map fun _ => 0#i64) ∧
      sum.val = (before.val + total demands).bmod (2 ^ 64) := by
  induction demands generalizing before with
  | nil =>
    refine ⟨before, rfl, ?_⟩
    simp only [total, List.map_nil, List.sum_nil, Int.add_zero]
    exact (Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)).symm
  | cons n rest ih =>
    obtain ⟨sum, ran, value⟩ := ih (core.num.I64.wrapping_add before n)
    refine ⟨sum, ?_, ?_⟩
    · simp [requests, demand_gate.DemandGate.request, lift, ran]
    · rw [value, wrapping_add_is_bmod, Int.bmod_add_bmod]
      simp only [total, List.map_cons, List.sum_cons, Int.add_assoc]

/- Informal: while the subscriber handles its `onSubscribe`, no request goes to the publisher. Afterwards the
publisher gets one request for the sum, as a 64-bit number that wraps around, and none when that is not
positive (StreamLayout.scala:406-409, 429-438). -/
theorem demand_waits_for_the_handshake (demands : List I64) :
    ∃ gate waiting passed, demand_gate.DemandGate.new = ok gate ∧
      requests gate demands = ok (waiting, demands.map fun _ => 0#i64) ∧
      waiting.open = ok (.PassThrough, passed) ∧
      passed.val = max 0 ((total demands).bmod (2 ^ 64)) := by
  obtain ⟨sum, ran, value⟩ := buffered demands 0#i64
  have value : sum.val = (total demands).bmod (2 ^ 64) := by simpa using value
  by_cases positive : sum > 0#i64
  · refine ⟨_, _, sum, rfl, ran, ?_, ?_⟩
    · simp [demand_gate.DemandGate.open, positive]
    · rw [← value]; scalar_tac
  · refine ⟨_, _, 0#i64, rfl, ran, ?_, ?_⟩
    · simp [demand_gate.DemandGate.open, positive]
    · rw [← value]; scalar_tac

/- Informal: after the handshake each request goes on as it is, and to open the gate again asks for nothing
(StreamLayout.scala:426-428). -/
theorem an_open_gate_passes_each_request (demands : List I64) :
    requests .PassThrough demands = ok (.PassThrough, demands) ∧
      demand_gate.DemandGate.open .PassThrough = ok (.PassThrough, 0#i64) := by
  refine ⟨?_, rfl⟩
  induction demands with
  | nil => rfl
  | cons n rest ih => simp [requests, demand_gate.DemandGate.request, ih]

end StreamDomain.Proofs.VirtualProcessor
