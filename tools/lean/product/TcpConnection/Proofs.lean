/-
Proofs about `crates/actor/domain/src/io/tcp/` against `Spec.lean`.

Every theorem holds for every state and every argument: sizes and limits of zero, a host that takes too
much, and the largest numbers. So no operation panics.
-/
import TcpConnection.Funs
import TcpConnection.Spec

namespace TcpConnection.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain TcpConnection.Spec
open io.tcp.accept_batch io.tcp.accept_step io.tcp.connect_retries io.tcp.connection_end
open io.tcp.connection_phase io.tcp.end_verdict io.tcp.read_budget io.tcp.read_step
open io.tcp.resume_verdict io.tcp.write_progress io.tcp.write_state io.tcp.write_verdict

/-- The end of the contract that an end stands for. -/
def endOf : ConnectionEnd → End
  | .Close => .close
  | .Abort => .abort
  | .Peer => .peer

/-- The phase of the contract that a phase stands for. -/
def phaseOf : ConnectionPhase → Phase
  | .Connecting => .connecting
  | .AwaitingRegister => .awaitingRegister
  | .Open => .open
  | .Draining reason => .draining (endOf reason)
  | .Closing => .closing

/-- The answer that a verdict stands for. -/
def endAnswerOf : EndVerdict → EndAnswer
  | .Ignore => .ignore
  | .Drain => .drain
  | .CloseNow => .closeNow

/-- The writing of the contract that a state stands for. -/
def writingOf (w : WriteState) : Writing := ⟨w.left.val, w.is_suspended, w.has_waiter⟩

/-- The answer that a verdict stands for. -/
def offerAnswerOf : WriteVerdict → OfferAnswer
  | .Accept => .accept
  | .RefuseFull => .refuseFull
  | .RefuseSuspended => .refuseSuspended

/-- The answer that a verdict stands for. -/
def resumeAnswerOf : ResumeVerdict → ResumeAnswer
  | .Resumed => .resumed
  | .Later => .later
  | .Refuse => .refuse

/-- The answer that a step stands for. -/
def readAnswerOf : ReadStep → ReadAnswer
  | .Again => .again
  | .Wait => .wait

/-- What holds of a pair holds after returning it. -/
private theorem returned {α β : Type} {a : α} {b : β} {p : α → β → Prop} (h : p a b) :
    WP.spec (ok (a, b)) (WP.uncurry' p) := by
  simpa using h

/- Informal: `handleClose` for every phase, end and pending write. -/
theorem end_refines (phase : ConnectionPhase) (reason : ConnectionEnd) (isPending : Bool) :
    ConnectionPhase.end phase reason isPending ⦃ verdict after =>
      Ends (phaseOf phase) (endOf reason) (isPending = true) (endAnswerOf verdict) (phaseOf after) ⦄ := by
  cases phase <;> cases reason <;> cases isPending <;>
    simp [ConnectionPhase.end, WP.spec_ok, Ends, Hears, phaseOf, endOf, endAnswerOf]

/- Informal: an abort never waits for the pending write (`io/TcpConnection.scala:317-319`). -/
theorem abort_never_drains (phase : ConnectionPhase) (isPending : Bool) :
    ConnectionPhase.end phase .Abort isPending ⦃ verdict _ => endAnswerOf verdict ≠ .drain ⦄ := by
  cases phase <;> simp [ConnectionPhase.end, WP.spec_ok, endAnswerOf]

/- Informal: `connected` and `connectPending`: only a connect that is not decided establishes the connection
(`io/TcpOutgoingConnection.scala:122-139`). -/
theorem establish_refines (phase : ConnectionPhase) :
    ConnectionPhase.establish phase ⦃ done after =>
      (done = true ↔ phaseOf phase = .connecting) ∧
      phaseOf after = if done then .awaitingRegister else phaseOf phase ⦄ := by
  cases phase <;> simp [ConnectionPhase.establish, WP.spec_ok, phaseOf]

/- Informal: `register`: only `waitingForRegistration` takes a handler (`io/TcpConnection.scala:74-90`). -/
theorem register_refines (phase : ConnectionPhase) :
    ConnectionPhase.register phase ⦃ done after =>
      (done = true ↔ phaseOf phase = .awaitingRegister) ∧
      phaseOf after = if done then .open else phaseOf phase ⦄ := by
  cases phase <;> simp [ConnectionPhase.register, WP.spec_ok, phaseOf]

/- Informal: `drained`: the end that waited comes now, and it is the one that was asked for
(`io/TcpConnection.scala:134-143`). -/
theorem drained_refines (phase : ConnectionPhase) :
    ConnectionPhase.drained phase ⦃ reason after =>
      (∀ e, reason = some e → phaseOf phase = .draining (endOf e) ∧ phaseOf after = .closing) ∧
      (reason = none → after = phase ∧ ∀ e, phaseOf phase ≠ .draining e) ⦄ := by
  cases phase <;> simp [ConnectionPhase.drained, WP.spec_ok, phaseOf]

/- Informal: `stopWith` runs once: a socket that closes already does not fail (`io/TcpConnection.scala:210-216`). -/
theorem fail_refines (phase : ConnectionPhase) :
    ConnectionPhase.fail phase ⦃ done after =>
      (done = true ↔ phaseOf phase ≠ .closing) ∧ phaseOf after = .closing ⦄ := by
  cases phase <;> simp [ConnectionPhase.fail, WP.spec_ok, phaseOf]

/- Informal: `Write` has a case in `connected` alone (`io/TcpConnection.scala:110-111,126-148`). -/
theorem takes_writes_iff (phase : ConnectionPhase) :
    ConnectionPhase.takes_writes phase ⦃ answer => answer = true ↔ phaseOf phase = .open ⦄ := by
  cases phase <;> simp [ConnectionPhase.takes_writes, WP.spec_ok, phaseOf]

/-- `is_pending` answers without a panic, and what it answers decides. -/
theorem is_pending_cases (w : WriteState) :
    (WriteState.is_pending w = ok true ∧ IsPending (writingOf w)) ∨
    (WriteState.is_pending w = ok false ∧ ¬ IsPending (writingOf w)) := by
  unfold WriteState.is_pending IsPending writingOf
  by_cases h : w.left > 0#u64
  · exact .inl ⟨by simp [h], by scalar_tac⟩
  · exact .inr ⟨by simp [h], by scalar_tac⟩

/- Informal: a new connection has nothing to write (`io/TcpConnection.scala:50-54`). -/
theorem new_writing : writingOf WriteState.NEW = ⟨0, false, false⟩ := by
  simp [writingOf, WriteState.NEW]

/- Informal: `withWrite`. At most one write is pending, because a second one is refused. -/
theorem offer_refines (w : WriteState) (useResume : Bool) :
    WriteState.offer w useResume ⦃ verdict after =>
      Offers (writingOf w) useResume (offerAnswerOf verdict) (writingOf after) ⦄ := by
  obtain ⟨left, suspended, waiter⟩ := w
  unfold WriteState.offer
  cases suspended
  · rcases is_pending_cases ⟨left, false, waiter⟩ with ⟨he, hp⟩ | ⟨he, hp⟩ <;>
      cases useResume <;> simp_all [WP.spec_ok, Offers, offerAnswerOf, writingOf, IsPending]
  · simp [WP.spec_ok, Offers, offerAnswerOf, writingOf]

/- Informal: the next element takes the place of one that is finished, never of one that is not
(`io/TcpConnection.scala:490-494`). -/
theorem begin_refines (w : WriteState) (length : U64) :
    WriteState.begin w length ⦃ answer after =>
      (IsPending (writingOf w) → answer = .Err () ∧ after = w) ∧
      (¬ IsPending (writingOf w) →
        answer = .Ok () ∧ writingOf after = { writingOf w with left := length.val }) ⦄ := by
  unfold WriteState.begin
  rcases is_pending_cases w with ⟨he, hp⟩ | ⟨he, hp⟩ <;>
    simp [he, WP.spec_ok] <;> simpa [IsPending, writingOf] using hp

/- Informal: `written`: no byte is lost and none is counted twice, and the element is finished exactly when
no byte is left (`io/TcpConnection.scala:476-495`). A host that takes too much changes nothing. -/
theorem advance_refines (w : WriteState) (taken : U64) :
    WriteState.advance w taken ⦃ answer after =>
      after.is_suspended = w.is_suspended ∧ after.has_waiter = w.has_waiter ∧
      (∀ progress, answer = .Ok progress →
        after.left.val + taken.val = w.left.val ∧ (progress = .Finished ↔ ¬ IsPending (writingOf after))) ∧
      (∀ e, answer = .Err e → w.left.val < taken.val ∧ after = w) ⦄ := by
  unfold WriteState.advance
  split
  · have h : w.left.val < taken.val := by scalar_tac
    simp [WP.spec_ok, h]
  · step as ⟨rest, hrest⟩
    split
    · refine returned ⟨rfl, rfl, fun progress hp => ?_, fun e he => by simp at he⟩
      cases hp
      simp only [IsPending, writingOf, true_iff]
      exact ⟨by scalar_tac, by scalar_tac⟩
    · refine returned ⟨rfl, rfl, fun progress hp => ?_, fun e he => by simp at he⟩
      cases hp
      simp only [IsPending, writingOf, reduceCtorEq, false_iff, not_not]
      exact ⟨by scalar_tac, by scalar_tac⟩

/- Informal: `withResume`. -/
theorem resume_refines (w : WriteState) :
    WriteState.resume w ⦃ verdict after =>
      Resumes (writingOf w) (resumeAnswerOf verdict) (writingOf after) ⦄ := by
  obtain ⟨left, suspended, waiter⟩ := w
  unfold WriteState.resume
  rcases is_pending_cases ⟨left, false, waiter⟩ with ⟨he, hp⟩ | ⟨he, hp⟩ <;>
    cases waiter <;> simp_all [WP.spec_ok, Resumes, resumeAnswerOf, writingOf, IsPending]

/- Informal: `drained`: the one who waits hears of it once, when no byte is left
(`io/TcpConnection.scala:163-166`). -/
theorem wake_waiter_refines (w : WriteState) :
    WriteState.wake_waiter w ⦃ wakes after =>
      (wakes = true ↔ w.has_waiter = true ∧ ¬ IsPending (writingOf w)) ∧
      writingOf after = { writingOf w with hasWaiter := w.has_waiter && !wakes } ⦄ := by
  obtain ⟨left, suspended, waiter⟩ := w
  unfold WriteState.wake_waiter
  rcases is_pending_cases ⟨left, suspended, waiter⟩ with ⟨he, hp⟩ | ⟨he, hp⟩ <;>
    cases waiter <;> simp_all [WP.spec_ok, writingOf]

/- Informal: the space of a part is `maxBufferSpace`, and there is none when the limit is used up. -/
theorem space_refines (b : ReadBudget) :
    ReadBudget.space b ⦃ answer =>
      (b.left.val = 0 → answer = none) ∧
      (0 < b.left.val → ∃ part, answer = some part ∧ part.val = Spec.space b.buffer.val b.left.val) ⦄ := by
  unfold ReadBudget.space Spec.space
  split
  · simp_all [WP.spec_ok]
  · have hpos : 0 < b.left.val := by scalar_tac
    split
    · simp only [WP.spec_ok]
      exact ⟨fun h => absurd h (Nat.ne_of_gt hpos),
        fun _ => ⟨_, rfl, (Nat.min_eq_left (by scalar_tac)).symm⟩⟩
    · simp only [WP.spec_ok]
      exact ⟨fun h => absurd h (Nat.ne_of_gt hpos),
        fun _ => ⟨_, rfl, (Nat.min_eq_right (by scalar_tac)).symm⟩⟩

/- Informal: `innerRead`. A turn never counts more bytes than its limit. -/
theorem read_refines (b : ReadBudget) (bytes : U32) :
    ReadBudget.read b bytes ⦃ step after =>
      after.buffer = b.buffer ∧
      Reads b.buffer.val b.left.val bytes.val (readAnswerOf step) after.left.val ⦄ := by
  unfold ReadBudget.read
  apply WP.spec_bind (space_refines b)
  rintro answer ⟨hnone, hsome⟩
  by_cases hleft : b.left.val = 0
  · rw [hnone hleft]
    simp [WP.spec_ok, Reads, readAnswerOf, hleft]
  · have hpos : 0 < b.left.val := Nat.pos_of_ne_zero hleft
    obtain ⟨part, rfl, hpart⟩ := hsome hpos
    have hle : part.val ≤ b.left.val := by rw [hpart]; exact Nat.min_le_right _ _
    dsimp only
    split
    · rename_i heq
      subst heq
      step as ⟨rest, hrest⟩
      refine ⟨fun _ => ⟨rfl, by scalar_tac⟩, fun h => absurd ⟨hpos, hpart⟩ h⟩
    · rename_i hne
      have hother : bytes.val ≠ Spec.space b.buffer.val b.left.val := by
        rw [← hpart]; exact fun h => hne (UScalar.eq_of_val_eq h)
      simp [WP.spec_ok, Reads, readAnswerOf, hother]

/- Informal: `acceptAllPending`: a turn of `limit` accepts goes on after each but the last, and the next turn
has the full limit again. -/
theorem accepted_refines (b : AcceptBatch) (count : Nat) (h : InTurn b.limit.val b.left.val count) :
    AcceptBatch.accepted b ⦃ step after =>
      after.limit = b.limit ∧
      (step = .Try ↔ count + 1 < b.limit.val) ∧
      (step = .Try → InTurn after.limit.val after.left.val (count + 1)) ∧
      (step = .Wait → InTurn after.limit.val after.left.val 0) ⦄ := by
  obtain ⟨limit, left⟩ := b
  obtain ⟨hsum, hcount⟩ := h
  unfold AcceptBatch.accepted
  dsimp only at *
  split
  · step as ⟨rest, hrest⟩
    refine ⟨by simp; scalar_tac, fun _ => ⟨by scalar_tac, .inr (by scalar_tac)⟩, fun hstep => by simp at hstep⟩
  · refine returned ⟨rfl, ?_, fun hstep => by simp at hstep, fun _ => ⟨rfl, .inl rfl⟩⟩
    simp only [reduceCtorEq, false_iff]
    scalar_tac

/- Informal: a new batch and one whose turn ended begin a turn (`io/TcpListener.scala:64,151`). -/
theorem turn_begins (limit : U32) (b : AcceptBatch) :
    AcceptBatch.new limit ⦃ n => InTurn limit.val n.left.val 0 ∧ n.limit = limit ⦄ ∧
    AcceptBatch.end_turn b ⦃ n => InTurn b.limit.val n.left.val 0 ∧ n.limit = b.limit ⦄ := by
  simp [AcceptBatch.new, AcceptBatch.end_turn, WP.spec_ok, InTurn]

/- Informal: `connectPending`: `finish-connect-retries` further questions, and then a failure
(`io/TcpOutgoingConnection.scala:129-137`). -/
theorem retry_refines (r : ConnectRetries) :
    ConnectRetries.retry r ⦃ again after =>
      (again = true ↔ 0 < UScalar.val r) ∧ UScalar.val after = UScalar.val r - 1 ⦄ := by
  unfold ConnectRetries.retry
  split
  · rename_i h
    subst h
    simp [WP.spec_ok]
  · step as ⟨rest, hrest⟩
    exact ⟨by scalar_tac, by scalar_tac⟩

end TcpConnection.Proofs
