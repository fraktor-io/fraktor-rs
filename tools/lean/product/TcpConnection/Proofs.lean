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
open io.tcp.resume_verdict io.tcp.turn_credit io.tcp.write_progress io.tcp.write_state io.tcp.write_verdict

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

/-- The turn credit of the contract that a `TurnCredit` stands for. -/
def creditOf : TurnCredit → Credit
  | .Remaining n => .remaining n.val
  | .ReplacedZero => .replacedZero

/-- The listener of the contract that a credit stands for. -/
def acceptingOf (c : AcceptCredit) : Accepting := ⟨c.batch.map UScalar.val, creditOf c.credit, turnOf c.turn⟩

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

/-- `0#32#uscalar` as a `U32` has numeric value 0. -/
private theorem uscalar_zero_val : ((0#32#uscalar : U32)).val = 0 := rfl

/-- A `U32` distinct from `0#32#uscalar` has positive numeric value. -/
private theorem uscalar_pos_of_ne_zero {x : U32} (h : x = (0#32#uscalar : U32) → False) : 0 < x.val :=
  Nat.pos_of_ne_zero fun hv => h (UScalar.eq_of_val_eq hv)

/-- `default_batch` returns `max 1 limit` without panicking. -/
private theorem default_batch_spec (limit : U32) :
    AcceptCredit.default_batch limit ⦃ full => full.val = Nat.max 1 limit.val ∧ 0 < full.val ⦄ := by
  unfold AcceptCredit.default_batch
  split
  · have hpos : 0 < limit.val := by scalar_tac
    have hmax : limit.val = Nat.max 1 limit.val := (Nat.max_eq_right (by scalar_tac)).symm
    simp only [WP.spec_ok]
    exact ⟨hmax, hpos⟩
  · have hmax : (1#u32).val = Nat.max 1 limit.val := (Nat.max_eq_left (by scalar_tac)).symm
    simp only [WP.spec_ok]
    exact ⟨hmax, by decide⟩

/-- `available` in push mode with a positive `Remaining` count equals that count. -/
private theorem available_push_pos (limit n : Nat) (h : 0 < n) :
    available ⟨some limit, .remaining n, t⟩ = n := by
  cases n with
  | zero => exact absurd h (Nat.lt_irrefl 0)
  | succ k => rfl

/- Informal: `accepting`: what the listener does for each turn, with every credit and every
`batch-accept-limit`, 0 and explicit zero-replacement among them. It never panics. -/
theorem advance_accept_refines (c : AcceptCredit) :
    AcceptCredit.advance c ⦃ step after =>
      Advances (acceptingOf c) (step.map acceptAnswerOf) (acceptingOf after) ⦄ := by
  obtain ⟨batch, credit, turn⟩ := c
  unfold AcceptCredit.advance
  cases turn
  case Cancelling =>
    simp [WP.spec_ok, Advances, acceptingOf, turnOf]
  case Asked =>
    unfold AcceptCredit.advance_asked
    cases batch <;> cases credit
    · rename_i left
      dsimp only
      split
      · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf, uscalar_zero_val]
      · rename_i hne
        have hval : left.val ≠ 0 := Nat.ne_of_gt (uscalar_pos_of_ne_zero hne)
        simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, hval]
    · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf]
    · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft]
    · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft]
  case Arrived =>
    unfold AcceptCredit.advance_arrived
    cases credit
    case Remaining left =>
      dsimp only
      split
      · cases batch
        · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, available, uscalar_zero_val]
        · rename_i limit
          dsimp only
          apply WP.spec_bind (default_batch_spec limit)
          rintro full ⟨hval, _⟩
          step as ⟨rest, hrest⟩
          simp [Advances, acceptingOf, turnOf, creditOf, available, acceptAnswerOf, uscalar_zero_val, hrest, hval]
      · rename_i hne
        have hpos : 0 < left.val := uscalar_pos_of_ne_zero hne
        step as ⟨rest, hrest⟩
        cases batch
        · simp [Advances, acceptingOf, turnOf, creditOf, creditLeft, available, acceptAnswerOf, hrest, Nat.ne_of_gt hpos]
        · rename_i limit
          have hav : available ⟨some limit.val, .remaining left.val, .arrived⟩ = left.val :=
            available_push_pos limit.val left.val hpos
          simp [Advances, acceptingOf, turnOf, creditOf, acceptAnswerOf, hav, hrest]
    case ReplacedZero =>
      cases batch
      · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, available]
      · rename_i limit
        dsimp only
        apply WP.spec_bind (default_batch_spec limit)
        rintro full ⟨hval, _⟩
        simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, available, acceptAnswerOf, hval]
  case Taking =>
    unfold AcceptCredit.advance_taking
    cases credit
    case Remaining left =>
      dsimp only
      split
      · cases batch
        · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, uscalar_zero_val]
        · rename_i limit
          dsimp only
          apply WP.spec_bind (default_batch_spec limit)
          rintro full ⟨hval, _⟩
          simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf, uscalar_zero_val, hval]
      · rename_i hne
        have hpos : 0 < left.val := uscalar_pos_of_ne_zero hne
        have hval : left.val ≠ 0 := Nat.ne_of_gt hpos
        cases batch <;>
          simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf, hpos, hval]
    case ReplacedZero =>
      cases batch
      · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft]
      · rename_i limit
        dsimp only
        apply WP.spec_bind (default_batch_spec limit)
        rintro full ⟨hval, _⟩
        simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf, hval]
  case Idle =>
    unfold AcceptCredit.advance_idle
    cases credit
    case Remaining left =>
      dsimp only
      split
      · cases batch
        · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, uscalar_zero_val]
        · rename_i limit
          dsimp only
          apply WP.spec_bind (default_batch_spec limit)
          rintro full ⟨hval, _⟩
          simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, available, acceptAnswerOf,
            uscalar_zero_val, hval]
      · rename_i hne
        have hpos : 0 < left.val := uscalar_pos_of_ne_zero hne
        have hval : left.val ≠ 0 := Nat.ne_of_gt hpos
        cases batch
        · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, available, acceptAnswerOf, hpos, hval]
        · rename_i limit
          have hav : available ⟨some limit.val, .remaining left.val, .idle⟩ = left.val :=
            available_push_pos limit.val left.val hpos
          simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf, hav]
    case ReplacedZero =>
      cases batch
      · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft]
      · simp [WP.spec_ok, Advances, acceptingOf, turnOf, creditOf, creditLeft, acceptAnswerOf]

/-- The connections that a step takes. -/
def taken : Option AcceptStep → Nat
  | some .Take => 1
  | _ => 0

/- Informal: in pull mode, each connection that is taken uses one credit, and nothing but `ResumeAccepting`
gives any. So a listener takes no more connections than it was asked for (`io/TcpListener.scala:109-111,150`). -/
theorem pull_uses_credit (c : AcceptCredit) (h : c.batch = none) :
    AcceptCredit.advance c ⦃ step after =>
      after.batch = none ∧ creditLeft (creditOf after.credit) + taken step = creditLeft (creditOf c.credit) ⦄ ∧
    AcceptCredit.arrived c ⦃ after => after.batch = none ∧ after.credit = c.credit ⦄ ∧
    AcceptCredit.ended c ⦃ after => after.batch = none ∧ after.credit = c.credit ⦄ := by
  obtain ⟨batch, credit, turn⟩ := c
  subst h
  refine ⟨?_, by simp [AcceptCredit.arrived, WP.spec_ok], by simp [AcceptCredit.ended, WP.spec_ok]⟩
  unfold AcceptCredit.advance
  cases turn
  case Cancelling =>
    simp [WP.spec_ok, taken]
  case Asked =>
    unfold AcceptCredit.advance_asked
    cases credit
    · dsimp only
      split <;> simp [WP.spec_ok, taken]
    · simp [WP.spec_ok, taken]
  case Arrived =>
    unfold AcceptCredit.advance_arrived
    cases credit
    · rename_i left
      dsimp only
      split
      · simp [WP.spec_ok, taken]
      · rename_i hne
        have hpos : 0 < left.val := uscalar_pos_of_ne_zero hne
        step as ⟨rest, hrest⟩
        simp only [creditOf, creditLeft, taken]
        scalar_tac
    · simp [WP.spec_ok, taken]
  case Taking =>
    unfold AcceptCredit.advance_taking
    cases credit
    · dsimp only
      split <;> simp [WP.spec_ok, taken]
    · simp [WP.spec_ok, taken]
  case Idle =>
    unfold AcceptCredit.advance_idle
    cases credit
    · dsimp only
      split <;> simp [WP.spec_ok, taken]
    · simp [WP.spec_ok, taken]

/- Informal: `withCredit`: a positive `ResumeAccepting` replaces what is left, and a non-positive value
marks an explicit zero-replacement in push mode and clears credit to zero in pull mode
(`io/TcpListener.scala:109-111,137`). -/
theorem resume_accept_refines (c : AcceptCredit) (batchSize : I32) :
    AcceptCredit.resume c batchSize ⦃ after =>
      acceptingOf after = { acceptingOf c with
        credit :=
          if 0 < batchSize.val then .remaining batchSize.val.toNat
          else match c.batch with
            | some _ => .replacedZero
            | none => .remaining 0 } ⦄ := by
  unfold AcceptCredit.resume
  split
  · rename_i hpos
    step as ⟨n, hn⟩
    have hgt : 0 < batchSize.val := by scalar_tac
    have hsmall : batchSize.val % 4294967296 = batchSize.val :=
      Int.emod_eq_of_lt (by scalar_tac) (by scalar_tac)
    simp [acceptingOf, creditOf, hn, hgt, hsmall]
  · rename_i hle
    have hnot : ¬ (0 < batchSize.val) := by scalar_tac
    cases hb : c.batch <;> simp [WP.spec_ok, acceptingOf, creditOf, hnot, hb]

/- Informal: in push mode, a non-positive `ResumeAccepting` while an accept is pending makes the next
arrival accept nothing (neither `Take` nor `Try`), restores the default batch, and rearms `Wait` for
the subsequent readiness turn (`io/TcpListener.scala:109-111,135-152`). -/
theorem push_zero_replace_defers_turn (limit : U32) (credit : TurnCredit) (batchSize : I32)
    (hle : batchSize.val ≤ 0) :
    (do
      let c1 ← AcceptCredit.resume ⟨some limit, credit, .Asked⟩ batchSize
      let c2 ← AcceptCredit.arrived c1
      AcceptCredit.advance c2) ⦃ step after =>
      step = some .Wait ∧
      acceptingOf after = ⟨some limit.val, .remaining (Nat.max 1 limit.val), .asked⟩ ⦄ := by
  apply WP.spec_bind (resume_accept_refines ⟨some limit, credit, .Asked⟩ batchSize)
  intro c1 hc1
  have hnot : ¬ (0 < batchSize.val) := Int.not_lt.mpr hle
  simp only [hnot, ↓reduceIte, acceptingOf, Option.map_some, turnOf] at hc1
  have hbatch1 : c1.batch = some limit := by
    cases hb : c1.batch with
    | none => simp [hb] at hc1
    | some l =>
      have : l.val = limit.val := by simpa [hb] using congrArg Accepting.batch hc1
      exact congrArg some (UScalar.eq_of_val_eq this)
  have hcredit1 : c1.credit = .ReplacedZero := by
    cases hcr : c1.credit with
    | ReplacedZero => rfl
    | Remaining _ =>
      have := congrArg Accepting.credit hc1
      simp [hcr, creditOf] at this
  have hturn1 : c1.turn = .Asked := by
    cases ht : c1.turn <;> first | rfl | (have := congrArg Accepting.turn hc1; simp [ht] at this)
  have hc1_eq : c1 = ⟨some limit, .ReplacedZero, .Asked⟩ := by
    cases c1; simp_all
  rw [hc1_eq]
  apply WP.spec_bind (show AcceptCredit.arrived ⟨some limit, .ReplacedZero, .Asked⟩ ⦃ c2 =>
    c2 = ⟨some limit, .ReplacedZero, .Arrived⟩ ⦄ by simp [AcceptCredit.arrived, WP.spec_ok])
  intro c2 hc2
  rw [hc2]
  refine WP.spec_mono (advance_accept_refines ⟨some limit, .ReplacedZero, .Arrived⟩) ?_
  rintro ⟨step, after⟩ hadv
  obtain ⟨_, _, _, _, _, _, hrep, _, _, _, _, _, _⟩ := hadv
  obtain ⟨hstep, hafter⟩ := hrep rfl rfl limit.val rfl
  cases step with
  | none => simp at hstep
  | some s =>
    cases s <;> simp [acceptAnswerOf] at hstep
    exact ⟨rfl, by simpa [acceptingOf, turnOf] using hafter⟩

/- Informal: a listener begins with `acceptLimit`, and with none in pull mode (`io/TcpListener.scala:64`).
An answer of the host without a connection ends the turn, and the next one has `batch-accept-limit` again
(`io/TcpListener.scala:150-151`). -/
theorem turn_begins (limit : U32) (c : AcceptCredit) :
    AcceptCredit.push limit ⦃ n => acceptingOf n = ⟨some limit.val, .remaining limit.val, .idle⟩ ⦄ ∧
    AcceptCredit.pull ⦃ n => acceptingOf n = ⟨none, .remaining 0, .idle⟩ ⦄ ∧
    AcceptCredit.arrived c ⦃ n => acceptingOf n = { acceptingOf c with turn := .arrived } ⦄ ∧
    AcceptCredit.ended c ⦃ n =>
      acceptingOf n = ⟨(acceptingOf c).batch,
        match (acceptingOf c).batch with
        | some b => .remaining b
        | none => (acceptingOf c).credit,
        .idle⟩ ⦄ := by
  obtain ⟨batch, credit, turn⟩ := c
  cases batch <;>
    simp [AcceptCredit.push, AcceptCredit.pull, AcceptCredit.arrived, AcceptCredit.ended, WP.spec_ok,
      acceptingOf, creditOf, turnOf]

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
