/-
Proofs about `crates/actor/domain/src/io/tcp/` against `Spec.lean`.

Every theorem holds for every state and every argument: sizes and limits of zero, a host that takes too
much, and the largest numbers. So no operation panics.
-/
import TcpConnection.Funs
import TcpConnection.Spec

namespace TcpConnection.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain TcpConnection.Spec
open io.tcp.accept_credit io.tcp.accept_step io.tcp.accept_turn io.tcp.connect_retries io.tcp.connection_end
open io.tcp.connection_phase io.tcp.end_verdict io.tcp.read_budget io.tcp.read_gate io.tcp.read_step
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
  | .Stop => .stop

/-- The reading of the contract that a gate stands for. -/
def readingOf (g : ReadGate) : Reading := ⟨g.is_pull, g.is_suspended⟩

/-- The turn that a turn stands for. -/
def turnOf : AcceptTurn → Turn
  | .Idle => .idle
  | .Asked => .asked
  | .Cancelling => .cancelling
  | .Arrived => .arrived
  | .Taking => .taking

/-- The listener of the contract that a credit stands for. -/
def acceptingOf (c : AcceptCredit) : Accepting := ⟨c.batch.map UScalar.val, c.left.val, turnOf c.turn⟩

/-- The answer that a step stands for. -/
def acceptAnswerOf : AcceptStep → AcceptAnswer
  | .Take => .take
  | .Try => .try
  | .Wait => .wait
  | .Cancel => .cancel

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

/- Informal: `innerRead` in both modes. A turn never counts more bytes than its limit. -/
theorem read_refines (b : ReadBudget) (bytes : U32) :
    ReadBudget.read b bytes ⦃ step after =>
      after.buffer = b.buffer ∧ after.is_pull = b.is_pull ∧
      Reads (b.is_pull = true) b.buffer.val b.left.val bytes.val (readAnswerOf step) after.left.val ⦄ := by
  obtain ⟨pull, buffer, left⟩ := b
  unfold ReadBudget.read
  apply WP.spec_bind (space_refines ⟨pull, buffer, left⟩)
  rintro answer ⟨hnone, hsome⟩
  dsimp only at hnone hsome ⊢
  by_cases hleft : left.val = 0
  · rw [hnone hleft]
    cases pull
    · simp [WP.spec_ok, Reads, readAnswerOf, hleft]
    · by_cases hb : bytes > 0#u32
      · have : bytes.val ≠ 0 := by scalar_tac
        simp [WP.spec_ok, Reads, readAnswerOf, hleft, hb, this]
      · have : bytes.val = 0 := by scalar_tac
        simp [WP.spec_ok, Reads, readAnswerOf, hleft, hb, this]
  · have hpos : 0 < left.val := Nat.pos_of_ne_zero hleft
    obtain ⟨part, rfl, hpart⟩ := hsome hpos
    have hle : part.val ≤ left.val := by rw [hpart]; exact Nat.min_le_right _ _
    dsimp only
    split
    · rename_i heq
      subst heq
      step as ⟨rest, hrest⟩
      cases pull
      · refine returned ⟨rfl, rfl, fun _ => ⟨fun _ => rfl, fun h => by simp at h, by scalar_tac⟩,
          fun h => absurd ⟨hpos, hpart⟩ h⟩
      · refine returned ⟨rfl, rfl, fun _ => ⟨fun h => by simp at h, fun _ => rfl, by scalar_tac⟩,
          fun h => absurd ⟨hpos, hpart⟩ h⟩
    · rename_i hne
      have hother : ¬ (0 < left.val ∧ bytes.val = Spec.space buffer.val left.val) := by
        rw [← hpart]; exact fun h => hne (UScalar.eq_of_val_eq h.2)
      cases pull
      · exact returned ⟨rfl, rfl, fun h => absurd h hother,
          fun _ => ⟨fun h => by simp at h, fun _ => rfl, rfl⟩⟩
      · rw [ite_eq_left rfl]
        split
        · have hb : 0 < bytes.val := by scalar_tac
          exact returned ⟨rfl, rfl, fun h => absurd h hother,
            fun _ => ⟨fun _ => rfl, fun h => absurd ⟨rfl, hb⟩ h, rfl⟩⟩
        · have hb : ¬ 0 < bytes.val := by scalar_tac
          exact returned ⟨rfl, rfl, fun h => absurd h hother,
            fun _ => ⟨fun h => absurd h.2 hb, fun _ => rfl, rfl⟩⟩

/- Informal: in pull mode, no part is followed by another one, whatever its size
(`io/TcpConnection.scala:277-285`). -/
theorem pull_never_reads_on (b : ReadBudget) (bytes : U32) (h : b.is_pull = true) :
    ReadBudget.read b bytes ⦃ step _ => readAnswerOf step ≠ .again ⦄ := by
  refine WP.spec_mono (read_refines b bytes) ?_
  rintro ⟨step, after⟩ ⟨-, -, hfull, hother⟩
  by_cases hf : 0 < b.left.val ∧ bytes.val = Spec.space b.buffer.val b.left.val
  · simp [(hfull hf).2.1 h]
  · by_cases hb : 0 < bytes.val
    · simp [(hother hf).1 ⟨h, hb⟩]
    · simp [(hother hf).2.1 fun hp => hb hp.2]

/- Informal: `bound`, `suspended`, `resumed` and `registered`: a new connection is suspended in pull mode
alone, a registration makes no other difference than the answer that it gives, and only push mode goes on
after a turn that used its limit (`io/TcpConnection.scala:53,88-97,249-256,293-294`). -/
theorem gate_refines (g : ReadGate) (isPull : Bool) :
    ReadGate.new isPull ⦃ n => readingOf n = ⟨isPull, isPull⟩ ⦄ ∧
    ReadGate.suspend g ⦃ n => readingOf n = { readingOf g with isSuspended := true } ⦄ ∧
    ReadGate.resume g ⦃ n => readingOf n = { readingOf g with isSuspended := false } ⦄ ∧
    ReadGate.register g ⦃ reads n =>
      (reads = true ↔ ReadsAtRegistration (readingOf g)) ∧
      readingOf n = { readingOf g with isSuspended := !reads } ⦄ ∧
    ReadGate.is_open g ⦃ answer => answer = true ↔ (readingOf g).isSuspended = false ⦄ ∧
    ReadGate.reads_on g ⦃ answer => answer = true ↔ (readingOf g).isPull = false ⦄ := by
  obtain ⟨pull, suspended⟩ := g
  cases pull <;> cases suspended <;>
    simp [ReadGate.new, ReadGate.suspend, ReadGate.resume, ReadGate.register, ReadGate.is_open,
      ReadGate.reads_on, WP.spec_ok, readingOf, ReadsAtRegistration]

/- Informal: a turn has the mode of its connection and the full `max-received-message-size`
(`io/TcpConnection.scala:265-268`). -/
theorem budget_refines (g : ReadGate) (buffer limit : U32) :
    ReadGate.budget g buffer limit ⦃ b => b.is_pull = g.is_pull ∧ b.buffer = buffer ∧ b.left = limit ⦄ := by
  simp [ReadGate.budget, ReadBudget.new, WP.spec_ok]

/- Informal: `accepting`: what the listener does for each turn, with every credit and every
`batch-accept-limit`, 0 among them. It never panics. -/
theorem advance_accept_refines (c : AcceptCredit) :
    AcceptCredit.advance c ⦃ step after =>
      Advances (acceptingOf c) (step.map acceptAnswerOf) (acceptingOf after) ⦄ := by
  obtain ⟨batch, left, turn⟩ := c
  unfold AcceptCredit.advance
  by_cases hleft : left = 0#u32
  · subst hleft
    cases batch with
    | none =>
      cases turn <;>
        simp [AcceptCredit.refill, WP.spec_ok, Advances, acceptingOf, turnOf, available, acceptAnswerOf]
    | some limit =>
      have hfull : ∃ full : U32, full.val = Nat.max 1 limit.val ∧ ∀ t,
          AcceptCredit.refill ⟨some limit, 0#u32, t⟩ = ok (true, ⟨some limit, full, t⟩) := by
        by_cases h : limit > 0#u32
        · exact ⟨limit, (Nat.max_eq_right (by scalar_tac)).symm, fun t => by simp [AcceptCredit.refill, h]⟩
        · exact ⟨1#u32, (Nat.max_eq_left (by scalar_tac)).symm, fun t => by simp [AcceptCredit.refill, h]⟩
      obtain ⟨full, hval, hrefill⟩ := hfull
      have hpos : 0 < full.val := by rw [hval]; exact Nat.lt_of_lt_of_le Nat.zero_lt_one (Nat.le_max_left _ _)
      have hne : full.val ≠ 0 := Nat.ne_of_gt hpos
      cases turn
      case Arrived =>
        simp [hrefill]
        step as ⟨rest, hrest⟩
        simp [Advances, acceptingOf, turnOf, available, acceptAnswerOf, ← hval, hpos, hne]
        scalar_tac
      all_goals
        simp [hrefill, WP.spec_ok, Advances, acceptingOf, turnOf, available, acceptAnswerOf, ← hval, hpos, hne]
  · have hpos : 0 < left.val := by scalar_tac
    have hne : left.val ≠ 0 := Nat.ne_of_gt hpos
    cases turn
    case Arrived =>
      simp only [hleft, ↓reduceIte]
      step as ⟨rest, hrest⟩
      cases batch <;> simp [Advances, acceptingOf, turnOf, available, acceptAnswerOf, hpos, hne] <;> scalar_tac
    all_goals
      cases batch <;>
        simp [hleft, WP.spec_ok, Advances, acceptingOf, turnOf, available, acceptAnswerOf, hpos, hne]

/-- The connections that a step takes. -/
def taken : Option AcceptStep → Nat
  | some .Take => 1
  | _ => 0

/- Informal: in pull mode, each connection that is taken uses one credit, and nothing but `ResumeAccepting`
gives any. So a listener takes no more connections than it was asked for (`io/TcpListener.scala:109-111,150`). -/
theorem pull_uses_credit (c : AcceptCredit) (h : c.batch = none) :
    AcceptCredit.advance c ⦃ step after =>
      after.batch = none ∧ after.left.val + taken step = c.left.val ⦄ ∧
    AcceptCredit.arrived c ⦃ after => after.batch = none ∧ after.left = c.left ⦄ ∧
    AcceptCredit.ended c ⦃ after => after.batch = none ∧ after.left = c.left ⦄ := by
  obtain ⟨batch, left, turn⟩ := c
  subst h
  refine ⟨?_, by simp [AcceptCredit.arrived, WP.spec_ok], by simp [AcceptCredit.ended, WP.spec_ok]⟩
  unfold AcceptCredit.advance
  by_cases hleft : left = 0#u32
  · subst hleft
    cases turn <;> simp [AcceptCredit.refill, WP.spec_ok, taken]
  · have hpos : 0 < left.val := by scalar_tac
    cases turn
    case Arrived =>
      simp only [hleft, ↓reduceIte]
      step as ⟨rest, hrest⟩
      simp [taken]
      scalar_tac
    all_goals simp [hleft, hpos, WP.spec_ok, taken]

/- Informal: `withCredit`: the number takes the place of what is left, and a number that is not positive
leaves nothing (`io/TcpListener.scala:109-111,137`). -/
theorem resume_accept_refines (c : AcceptCredit) (batchSize : I32) :
    AcceptCredit.resume c batchSize ⦃ after =>
      acceptingOf after = { acceptingOf c with left := batchSize.val.toNat } ⦄ := by
  unfold AcceptCredit.resume
  split
  · step as ⟨n, hn⟩
    simp [acceptingOf, hn]
    have hsmall : batchSize.val % 4294967296 = batchSize.val :=
      Int.emod_eq_of_lt (by scalar_tac) (by scalar_tac)
    rw [hsmall]
  · have : batchSize.val.toNat = 0 := by scalar_tac
    simp [WP.spec_ok, acceptingOf, this]

/- Informal: a listener begins with `acceptLimit`, and with none in pull mode (`io/TcpListener.scala:64`).
An answer of the host without a connection ends the turn, and the next one has `batch-accept-limit` again
(`io/TcpListener.scala:150-151`). -/
theorem turn_begins (limit : U32) (c : AcceptCredit) :
    AcceptCredit.push limit ⦃ n => acceptingOf n = ⟨some limit.val, limit.val, .idle⟩ ⦄ ∧
    AcceptCredit.pull ⦃ n => acceptingOf n = ⟨none, 0, .idle⟩ ⦄ ∧
    AcceptCredit.arrived c ⦃ n => acceptingOf n = { acceptingOf c with turn := .arrived } ⦄ ∧
    AcceptCredit.ended c ⦃ n =>
      acceptingOf n = ⟨(acceptingOf c).batch, (acceptingOf c).batch.getD (acceptingOf c).left, .idle⟩ ⦄ := by
  obtain ⟨batch, left, turn⟩ := c
  cases batch <;>
    simp [AcceptCredit.push, AcceptCredit.pull, AcceptCredit.arrived, AcceptCredit.ended, WP.spec_ok,
      acceptingOf, turnOf]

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
