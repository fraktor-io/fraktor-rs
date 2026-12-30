/-
Proofs about `InterestWait` and `ChannelSlot` (`crates/actor/domain/src/io/interest_wait.rs`,
`channel_slot.rs`) against `Spec.lean`.

Every theorem holds for every slot, generation and request: a slot of another channel, one that is
vacant or closing, and the largest numbers. So no operation panics.
-/
import IoSelection.Funs
import IoSelection.Spec

namespace IoSelection.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain IoSelection.Spec
open io.interest_wait io.channel_slot io.channel_phase io.channel_interest

/-- The wait of the contract that a wait stands for. -/
def waitOf (w : InterestWait) : Wait := ⟨w.enabled, w.latest.val, w.told.val⟩

/-- The phase of the contract that a phase stands for. -/
def phaseOf : ChannelPhase → Phase
  | .Vacant => .vacant
  | .Open => .open
  | .Closing => .closing

/-- The wait of a slot for an interest. -/
def waitFor (s : ChannelSlot) : ChannelInterest → InterestWait
  | .Read => s.read
  | .Write => s.write

/-- The channel `generation` has the slot and is open. -/
def IsOpen (s : ChannelSlot) (generation : U64) : Prop :=
  s.generation = generation ∧ phaseOf s.phase = .open

/-- Each interest of a slot is told at most once for each request, and no request was told or enabled that
was not made. -/
def Sound (s : ChannelSlot) : Prop :=
  ∀ interest, ToldOncePerEnable (waitOf (waitFor s interest)) ∧ (waitFor s interest).latest.val ≤ s.requests.val

private theorem u64_max_val : core.num.U64.MAX.val = U64.max := by
  simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]

private theorem eq_max_iff (x : U64) : x = core.num.U64.MAX ↔ x.val = U64.max := by
  rw [← u64_max_val]
  exact ⟨fun h => by rw [h], UScalar.eq_of_val_eq⟩

/-- What holds of a pair holds after returning it. -/
private theorem returned {α β : Type} {a : α} {b : β} {p : α → β → Prop} (h : p a b) :
    WP.spec (ok (a, b)) (WP.uncurry' p) := by
  simpa using h

/- Informal: `is_open` reads the generation and the phase. -/
theorem is_open_iff (s : ChannelSlot) (generation : U64) :
    ChannelSlot.is_open s generation ⦃ answer => answer = true ↔ IsOpen s generation ⦄ := by
  obtain ⟨g, phase, requests, read, write⟩ := s
  unfold ChannelSlot.is_open IsOpen
  by_cases h : g = generation <;> cases phase <;> simp [h, phaseOf, WP.spec_ok]

/-- `is_open` answers without a panic, and what it answers decides. -/
theorem is_open_cases (s : ChannelSlot) (generation : U64) :
    (ChannelSlot.is_open s generation = ok true ∧ IsOpen s generation) ∨
    (ChannelSlot.is_open s generation = ok false ∧ ¬ IsOpen s generation) := by
  obtain ⟨g, phase, requests, read, write⟩ := s
  unfold ChannelSlot.is_open IsOpen
  by_cases h : g = generation <;> cases phase <;> simp [h, phaseOf]

/- Informal: a readiness is told exactly when its request was made and none later was told, and it ends
the enabling exactly when no later request is enabled. -/
theorem wait_ready_refines (w : InterestWait) (op : U64) :
    InterestWait.ready w op ⦃ told t =>
      (told = true ↔ Tells (waitOf w) op.val) ∧
      waitOf t = if told then toldWait (waitOf w) op.val else waitOf w ⦄ := by
  obtain ⟨enabled, latest, last⟩ := w
  unfold InterestWait.ready
  split
  · have h : op.val ≤ last.val := by scalar_tac
    simp [WP.spec_ok, Tells, waitOf, h]
  · have h : last.val < op.val := by scalar_tac
    split
    · have h2 : latest.val < op.val := by scalar_tac
      simp [WP.spec_ok, Tells, waitOf, h2]
    · have h2 : op.val ≤ latest.val := by scalar_tac
      split
      · rename_i heq
        simp_all [WP.spec_ok, Tells, waitOf, toldWait]
      · have hne : op.val ≠ latest.val := by scalar_tac
        simp [WP.spec_ok, Tells, waitOf, toldWait, h, h2, hne]

/- Informal: a readiness that was told is not told again, whatever comes in between in the same wait. -/
theorem wait_tells_a_request_once (w : InterestWait) (op : U64) :
    InterestWait.ready w op ⦃ told t => told = true → ¬ Tells (waitOf t) op.val ⦄ := by
  apply WP.spec_mono (wait_ready_refines w op)
  rintro ⟨told, t⟩ ⟨_, ht⟩
  change told = true → ¬ Tells (waitOf t) op.val
  intro htold
  rw [ht, htold]
  simp [Tells, toldWait]

/- Informal: `toldOncePerEnable` holds after a readiness. -/
theorem wait_ready_keeps_rule (w : InterestWait) (op : U64) (h : ToldOncePerEnable (waitOf w)) :
    InterestWait.ready w op ⦃ _ t => ToldOncePerEnable (waitOf t) ∧ t.latest = w.latest ⦄ := by
  obtain ⟨enabled, latest, last⟩ := w
  unfold InterestWait.ready
  simp only [ToldOncePerEnable, waitOf] at *
  split
  · simpa [WP.spec_ok] using h
  · split
    · simpa [WP.spec_ok] using h
    · split
      · simp only [WP.spec_ok]
        refine ⟨⟨?_, by simp⟩, rfl⟩
        scalar_tac
      · simp only [WP.spec_ok]
        refine ⟨⟨?_, fun _ => ?_⟩, rfl⟩ <;> scalar_tac

/- Informal: a slot is given to one channel at a time, under a generation it never had, and with no
request. The last generation leaves the slot vacant for ever. -/
theorem open_refines (s : ChannelSlot) :
    ChannelSlot.open s ⦃ answer t =>
      (phaseOf s.phase = .vacant ∧ s.generation.val < U64.max →
        ∃ generation, answer = some generation ∧ generation.val = s.generation.val + 1 ∧
          IsOpen t generation ∧ t.requests.val = 0 ∧ Sound t) ∧
      (¬ (phaseOf s.phase = .vacant ∧ s.generation.val < U64.max) → answer = none ∧ t = s) ⦄ := by
  obtain ⟨g, phase, requests, read, write⟩ := s
  unfold ChannelSlot.open
  cases phase with
  | Open => simp [WP.spec_ok, phaseOf]
  | Closing => simp [WP.spec_ok, phaseOf]
  | Vacant =>
    simp only [bind_ok]
    split
    · rename_i hmax
      have hmax' : ¬ g.val < U64.max := by rw [(eq_max_iff g).mp hmax]; exact Nat.lt_irrefl _
      simp [WP.spec_ok, phaseOf, hmax']
    · rename_i hmax
      have hne : g.val ≠ U64.max := fun h => hmax ((eq_max_iff g).mpr h)
      change WP.spec (do
        let i ← g + 1#u64
        ok (some i, (⟨i, .Open, 0#u64, InterestWait.IDLE, InterestWait.IDLE⟩ : ChannelSlot))) _
      step as ⟨next, hnext⟩
      refine ⟨fun _ _ => ⟨next, rfl, hnext, ⟨rfl, rfl⟩, rfl, fun interest => ?_⟩, fun h => ?_⟩
      · cases interest <;> simp [waitFor, waitOf, ToldOncePerEnable, InterestWait.IDLE]
      · exact absurd ⟨rfl, by scalar_tac⟩ h

/- Informal: each request of an open channel has the next number, and nobody else gets one. -/
theorem request_refines (s : ChannelSlot) (generation : U64) :
    ChannelSlot.request s generation ⦃ answer t =>
      (∀ op, answer = some op → IsOpen s generation ∧ op.val = s.requests.val + 1 ∧ t = { s with requests := op }) ∧
      (answer = none → t = s ∧ (IsOpen s generation → s.requests.val = U64.max)) ⦄ := by
  unfold ChannelSlot.request
  rcases is_open_cases s generation with ⟨he, hopen⟩ | ⟨he, hopen⟩
  · simp only [he, bind_ok, ite_true]
    split
    · rename_i hmax
      simp [WP.spec_ok, (eq_max_iff s.requests).mp hmax]
    · rename_i hmax
      have hne : s.requests.val ≠ U64.max := fun h => hmax ((eq_max_iff s.requests).mpr h)
      step as ⟨op, hop⟩
      refine ⟨fun other hother => ?_, fun h => by simp at h⟩
      cases hother
      exact ⟨hopen, hop, rfl⟩
  · simp [he, WP.spec_ok, hopen]

/- Informal: an interest is asked for under a new number, only when it is not enabled. -/
theorem enable_refines (s : ChannelSlot) (generation : U64) (interest : ChannelInterest) :
    ChannelSlot.enable s generation interest ⦃ answer t =>
      (∀ op, answer = some op →
        IsOpen s generation ∧ (waitFor s interest).enabled = false ∧ op.val = s.requests.val + 1 ∧
        t.requests = op ∧ t.generation = s.generation ∧ t.phase = s.phase ∧
        waitFor t interest = { waitFor s interest with enabled := true, latest := op } ∧
        ∀ other, other ≠ interest → waitFor t other = waitFor s other) ∧
      (answer = none → t = s) ⦄ := by
  unfold ChannelSlot.enable
  have hrequest := request_refines s generation
  by_cases he : (waitFor s interest).enabled = true
  · cases interest <;> simp only [waitFor] at he <;>
      simp [ChannelSlot.wait, InterestWait.is_enabled, he, WP.spec_ok]
  · cases interest <;> simp only [waitFor] at he <;>
      simp only [ChannelSlot.wait, InterestWait.is_enabled, bind_ok, he, ite_false, Bool.false_eq_true] <;>
      apply WP.spec_bind hrequest <;>
      rintro ⟨answer, t⟩ ⟨hsome, hnone⟩ <;>
      cases answer with
      | none => exact returned ⟨fun _ h => by simp at h, fun _ => (hnone rfl).1⟩
      | some op =>
        obtain ⟨hopen, hop, ht⟩ := hsome op rfl
        subst ht
        simp only [InterestWait.enable, bind_ok]
        refine returned ⟨fun other hother => ?_, fun h => by simp at h⟩
        cases hother
        refine ⟨hopen, by simpa [waitFor] using he, hop, rfl, rfl, rfl, rfl, fun o ho => ?_⟩
        cases o <;> simp_all [waitFor]

/- Informal: `Sound` holds after an interest was enabled. -/
theorem enable_keeps_sound (s : ChannelSlot) (generation : U64) (interest : ChannelInterest) (h : Sound s) :
    ChannelSlot.enable s generation interest ⦃ _ t => Sound t ⦄ := by
  apply WP.spec_mono (enable_refines s generation interest)
  rintro ⟨answer, t⟩ ⟨hsome, hnone⟩
  change Sound t
  cases answer with
  | none => rwa [hnone rfl]
  | some op =>
    obtain ⟨_, _, hop, hrequests, _, _, hself, hother⟩ := hsome op rfl
    intro which
    by_cases hw : which = interest
    · subst hw
      have hbefore := h which
      rw [hself, hrequests]
      simp only [ToldOncePerEnable, waitOf] at *
      scalar_tac
    · have hbefore := h which
      rw [hother which hw, hrequests]
      exact ⟨hbefore.1, by scalar_tac⟩

/- Informal: a disabled interest of an open channel is not enabled, and the host is told exactly when it
was enabled. -/
theorem disable_refines (s : ChannelSlot) (generation : U64) (interest : ChannelInterest) (h : Sound s) :
    ChannelSlot.disable s generation interest ⦃ was t =>
      (IsOpen s generation →
        was = (waitFor s interest).enabled ∧ (waitFor t interest).enabled = false) ∧
      (¬ IsOpen s generation → was = false ∧ t = s) ∧ Sound t ⦄ := by
  have hread := h .Read
  have hwrite := h .Write
  unfold ChannelSlot.disable
  rcases is_open_cases s generation with ⟨he, hopen⟩ | ⟨he, hopen⟩
  · cases interest <;> simp only [he, bind_ok, ite_true, InterestWait.disable] <;>
      refine returned ⟨fun _ => ⟨rfl, rfl⟩, fun hno => absurd hopen hno, fun which => ?_⟩ <;>
      cases which <;> simp_all [waitFor, waitOf, ToldOncePerEnable]
  · simp [he, WP.spec_ok, hopen, h]

/- Informal: `staleReady`: a readiness for another generation, or for a channel that is not open, tells
nobody and changes nothing. One for an open channel is told as its wait says. -/
theorem ready_refines (s : ChannelSlot) (generation : U64) (interest : ChannelInterest) (op : U64) (h : Sound s) :
    ChannelSlot.ready s generation interest op ⦃ told t =>
      (told = true ↔ IsOpen s generation ∧ Tells (waitOf (waitFor s interest)) op.val) ∧
      (told = false → waitOf (waitFor t interest) = waitOf (waitFor s interest)) ∧
      (told = true → ¬ Tells (waitOf (waitFor t interest)) op.val) ∧
      (¬ IsOpen s generation → t = s) ∧ Sound t ⦄ := by
  have hread := h .Read
  have hwrite := h .Write
  unfold ChannelSlot.ready
  rcases is_open_cases s generation with ⟨he, hopen⟩ | ⟨he, hopen⟩
  · cases interest <;> simp only [he, bind_ok, ite_true]
    · apply WP.spec_bind (WP.spec_and (wait_ready_refines s.read op) (wait_ready_keeps_rule s.read op hread.1))
      rintro ⟨told, w⟩ ⟨⟨htells, hwait⟩, hrule, hlatest⟩
      refine returned ⟨by simpa [hopen, waitFor] using htells, fun hno => ?_, fun hyes => ?_, fun hno => absurd hopen hno,
        fun which => ?_⟩
      · simpa [waitFor, hno] using hwait
      · simp only [waitFor]
        rw [hwait, hyes]
        simp [Tells, toldWait]
      · cases which
        · exact ⟨hrule, by simpa [waitFor, hlatest] using hread.2⟩
        · exact hwrite
    · apply WP.spec_bind (WP.spec_and (wait_ready_refines s.write op) (wait_ready_keeps_rule s.write op hwrite.1))
      rintro ⟨told, w⟩ ⟨⟨htells, hwait⟩, hrule, hlatest⟩
      refine returned ⟨by simpa [hopen, waitFor] using htells, fun hno => ?_, fun hyes => ?_, fun hno => absurd hopen hno,
        fun which => ?_⟩
      · simpa [waitFor, hno] using hwait
      · simp only [waitFor]
        rw [hwait, hyes]
        simp [Tells, toldWait]
      · cases which
        · exact hread
        · exact ⟨hrule, by simpa [waitFor, hlatest] using hwrite.2⟩
  · simp [he, WP.spec_ok, hopen, h]

/- Informal: a channel is asked to close once. -/
theorem begin_close_refines (s : ChannelSlot) (generation : U64) :
    ChannelSlot.begin_close s generation ⦃ asks t =>
      (asks = true ↔ IsOpen s generation) ∧
      (asks = true → phaseOf t.phase = .closing ∧ t.generation = s.generation ∧ ¬ IsOpen t generation) ∧
      (asks = false → t = s) ⦄ := by
  unfold ChannelSlot.begin_close
  rcases is_open_cases s generation with ⟨he, hopen⟩ | ⟨he, hopen⟩
  · simp only [he, bind_ok, ite_true]
    refine returned ⟨by simp [hopen], fun _ => ⟨rfl, rfl, fun h => ?_⟩, fun h => by simp at h⟩
    simpa [phaseOf] using h.2
  · simp only [he, bind_ok, ite_false, Bool.false_eq_true]
    exact returned ⟨by simp [hopen], fun h => by simp at h, fun _ => rfl⟩

/- Informal: a slot is given back once, and only by the channel that has it. -/
theorem vacate_refines (s : ChannelSlot) (generation : U64) :
    ChannelSlot.vacate s generation ⦃ given t =>
      (given = true ↔ s.generation = generation ∧ phaseOf s.phase ≠ .vacant) ∧
      (given = true → phaseOf t.phase = .vacant ∧ t.generation = s.generation) ∧
      (given = false → t = s) ⦄ := by
  obtain ⟨g, phase, requests, read, write⟩ := s
  unfold ChannelSlot.vacate
  by_cases h : g = generation <;> cases phase <;> simp [h, phaseOf, WP.spec_ok]

end IoSelection.Proofs
