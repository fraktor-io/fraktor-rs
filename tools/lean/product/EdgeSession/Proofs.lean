import EdgeSession.Types
import EdgeSession.Funs
import EdgeSession.Spec

/-! Proofs of `fraktor-edge-domain` (`crates/edge/domain/src/`, #2065), extracted by
Aeneas into `EdgeSession.Funs`, against `EdgeSession.Spec` translated from
`crates/edge/kernel/specs/edge_session.qnt`,
`crates/edge/kernel/specs/edge_frame_stream.qnt`, and
`crates/edge/kernel/specs/edge_gateway_proxy.qnt`, which shares the credit, queue, and
deduplication rules:

| `.qnt` | theorem |
|---|---|
| `creditsBounded` (`EdgeCreditBudget::new`, `full`, `replenish`) | `credit_budget_new_bounded`, `credit_budget_full_bounded`, `credit_budget_replenish_bounded` |
| `grantSome`, `handshakeAccept` (`EdgeCreditBudget::admissible_grant`, `reconnect_window`) | `credit_budget_admissible_grant_spec`, `credit_budget_reconnect_window_spec` |
| `inactiveHasNoCredits` (`EdgeProfile::empty_credit_budget`) | `profile_empty_budget_bounded` |
| no action, the specs leave sockets out (`EdgeProfile::surplus_connections`) | `profile_surplus_connections_spec` |
| `tellActive` credit guard and debit (`can_send`, `try_consume`) | `credit_budget_can_send_spec`, `credit_budget_try_consume_spec` |
| `connect`, `openLink`, `handshakeAccept`, `handshakeReject`, `closeLink` | `session_transition_refines`, `session_transition_total`, `session_all_states_reachable`, `session_active_only_from_handshaking` |
| `deadlineElapsed` | `deadline_event_is_permitted`, `deadline_event_none_iff_settled` |
| `tellActive`, `tellOffline`, `tell` of `edge_gateway_proxy.qnt` | `offline_policy_decide_refines`, `waiting_message_is_queued_or_one_is_lost` |
| `offlineQueueBounded` | `decided_queue_stays_bounded`, `waiting_message_is_queued_or_one_is_lost` |
| `activeHasEmptyQueue` | `active_session_never_queues` |
| `deadlineBounded` (`EdgeReconnectBackoff::new`, `advance`, `reset`) | `backoff_new_bounded`, `backoff_advance_bounded`, `backoff_reset_bounded`, `profile_backoff_bounded` |
| `takeNext` of `edge_frame_stream.qnt` (`EdgeFrameLimit::new`, `progress`) | `frame_limit_new_spec`, `frame_limit_progress_refines` |
| `refusalMatchesFront`, `payloadWithinLimit` | `frame_limit_refuses_iff_oversized` |
| `onlyWholeFramesTaken` | `frame_limit_completes_iff_whole` |
| `waitingBufferBounded` | `frame_limit_waits_below_limit` |
| `redeliverData` | `inbound_sequence_rejects_redelivery`, `inbound_sequence_accept_spec` |

The specs leave sequence wrap-around out, so `sequence_successor_is_newer`,
`sequence_newer_is_irreflexive`, and `sequence_newer_is_asymmetric` prove it here for every pair of
`u32` values.
-/

namespace EdgeSession.Proofs

open Aeneas Aeneas.Std Result fraktor_edge_domain
open edge_credit_budget edge_profile edge_reconnect_backoff
open offline.edge_offline_policy offline.edge_outbound_decision
open sequence.edge_sequence sequence.edge_inbound_sequence
open session.edge_session_state session.edge_session_event session.edge_session_error
open session.edge_session_transition
open wire.edge_frame_limit wire.edge_payload_progress
open EdgeSession.Spec

/- Informal outline: unfold `EdgeCreditBudget.new` and split on `initial > capacity`.
   The `then` branch clamps `available` to `capacity`; the `else` branch keeps `initial ≤ capacity`. -/
/-- `EdgeCreditBudget::new` always establishes the credit capacity bound. -/
theorem credit_budget_new_bounded (capacity initial : U16) :
    EdgeCreditBudget.new capacity initial ⦃ b =>
      CreditBudgetInvariant b ∧ b.capacity = capacity ⦄ := by
  unfold EdgeCreditBudget.new CreditBudgetInvariant
  split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, trivial⟩

/- Informal outline: unfold `EdgeCreditBudget.full`; both fields equal `capacity`,
   so `available ≤ capacity` holds by reflexivity. -/
/-- `EdgeCreditBudget::full` initializes available credits equal to capacity. -/
theorem credit_budget_full_bounded (capacity : U16) :
    EdgeCreditBudget.full capacity ⦃ b =>
      CreditBudgetInvariant b ∧ b.available = capacity ∧ b.capacity = capacity ⦄ := by
  unfold EdgeCreditBudget.full CreditBudgetInvariant
  simp only [WP.spec_ok]
  exact ⟨by scalar_tac, trivial, trivial⟩

/- Informal outline: `can_send` returns the boolean comparison `available >= count`,
   which corresponds directly to `count.val ≤ available.val` via `decide_eq_true_eq` and `scalar_tac`. -/
/-- `EdgeCreditBudget::can_send` holds iff available credits are at least `count`. -/
theorem credit_budget_can_send_spec (b : EdgeCreditBudget) (count : U16) :
    EdgeCreditBudget.can_send b count ⦃ ok_send =>
      ok_send = true ↔ count.val ≤ b.available.val ⦄ := by
  unfold EdgeCreditBudget.can_send
  simp only [WP.spec_ok, decide_eq_true_eq]
  constructor <;> intro h <;> scalar_tac

/- Informal outline: case split on `b.available >= count`.
   When credits suffice, step through checked subtraction to obtain `i = available - count`,
   preserving `i + count = available` and `i ≤ capacity`. Otherwise return `(false, b)` unchanged. -/
/-- `EdgeCreditBudget::try_consume` consumes `count` iff available credits suffice and preserves the bound. -/
theorem credit_budget_try_consume_spec (b : EdgeCreditBudget) (count : U16)
    (hb : CreditBudgetInvariant b) :
    EdgeCreditBudget.try_consume b count ⦃ r =>
      (r.1 = true ↔ count.val ≤ b.available.val) ∧
      (r.1 = true → r.2.available.val + count.val = b.available.val ∧ r.2.capacity = b.capacity) ∧
      (r.1 = false → r.2 = b) ∧
      CreditBudgetInvariant r.2 ⦄ := by
  unfold EdgeCreditBudget.try_consume CreditBudgetInvariant at *
  by_cases hge : b.available >= count
  · simp only [hge, ↓reduceIte]
    step as ⟨ i, hi ⟩
    refine ⟨?_, ?_, ?_, ?_⟩
    · simp only [true_iff]
      scalar_tac
    · intro _
      scalar_tac
    · intro hfalse
      cases hfalse
    · scalar_tac
  · simp only [hge, ↓reduceIte, WP.spec_ok]
    refine ⟨?_, ?_, ?_, ?_⟩
    · simp only [Bool.false_eq_true, false_iff]
      scalar_tac
    · intro htrue
      cases htrue
    · intro _
      trivial
    · exact hb

/- Informal outline: unfold `replenish`, simplify `lift`/`bind_ok` for `saturating_add`,
   and split on `sum > capacity`; both branches keep `available ≤ capacity` and preserve `capacity`. -/
/-- `EdgeCreditBudget::replenish` never exceeds the configured capacity. -/
theorem credit_budget_replenish_bounded (b : EdgeCreditBudget) (count : U16) :
    EdgeCreditBudget.replenish b count ⦃ b' =>
      CreditBudgetInvariant b' ∧ b'.capacity = b.capacity ⦄ := by
  unfold EdgeCreditBudget.replenish CreditBudgetInvariant
  simp only [lift, bind_ok]
  split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, trivial⟩

private theorem u16_saturating_sub_val (x y : U16) :
    (core.num.U16.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U16.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- Informal outline: unfold `admissible_grant`, simplify `lift`/`bind_ok` for both `saturating_sub`
   calls, rewrite their `Nat` values via `u16_saturating_sub_val`, and split on `count < room`.
   Both branches satisfy `admitted ≤ count`, the exact buffer-aware formula, preservation of
   `available + admitted + buffered ≤ capacity`, and zero admission once `available + buffered`
   reaches `capacity`. -/
/-- `EdgeCreditBudget::admissible_grant` bounds grants by `count` and remaining buffer headroom. -/
theorem credit_budget_admissible_grant_spec (b : EdgeCreditBudget) (count buffered : U16) :
    EdgeCreditBudget.admissible_grant b count buffered ⦃ admitted =>
      admitted.val ≤ count.val ∧
      admitted.val = min count.val (b.capacity.val - b.available.val - buffered.val) ∧
      (b.available.val + buffered.val ≤ b.capacity.val →
        b.available.val + admitted.val + buffered.val ≤ b.capacity.val) ∧
      (b.capacity.val ≤ b.available.val + buffered.val → admitted.val = 0) ⦄ := by
  unfold EdgeCreditBudget.admissible_grant
  simp only [lift, bind_ok]
  have h1 := u16_saturating_sub_val b.capacity b.available
  have h2 := u16_saturating_sub_val (core.num.U16.saturating_sub b.capacity b.available) buffered
  split_ifs <;> simp only [WP.spec_ok] <;>
    exact ⟨by scalar_tac, by scalar_tac, fun _ => by scalar_tac, fun _ => by scalar_tac⟩

/- Informal outline: unfold `reconnect_window` and rewrite with `u16_saturating_sub_val`,
   so `window ≤ capacity`, `window + buffered = capacity` when `buffered ≤ capacity`,
   and `window = 0` when `capacity ≤ buffered`. -/
/-- `EdgeCreditBudget::reconnect_window` shrinks the offered window by undrained buffered messages. -/
theorem credit_budget_reconnect_window_spec (capacity buffered : U16) :
    EdgeCreditBudget.reconnect_window capacity buffered ⦃ window =>
      window.val ≤ capacity.val ∧
      window.val = capacity.val - buffered.val ∧
      (buffered.val ≤ capacity.val → window.val + buffered.val = capacity.val) ∧
      (capacity.val ≤ buffered.val → window.val = 0) ⦄ := by
  unfold EdgeCreditBudget.reconnect_window
  simp only [WP.spec_ok]
  have h := u16_saturating_sub_val capacity buffered
  exact ⟨by scalar_tac, by scalar_tac, fun _ => by scalar_tac, fun _ => by scalar_tac⟩

/- Informal outline: `empty_credit_budget` delegates to `EdgeCreditBudget.new p.initial_credits 0`;
   since `0 ≤ p.initial_credits`, `available = 0 ≤ capacity = p.initial_credits` in both `if` branches. -/
/-- `EdgeProfile::constrained` and `EdgeProfile::standard` produce valid empty credit budgets. -/
theorem profile_empty_budget_bounded (p : EdgeProfile) :
    EdgeProfile.empty_credit_budget p ⦃ b =>
      CreditBudgetInvariant b ∧ b.available.val = 0 ∧ b.capacity = p.initial_credits ⦄ := by
  unfold EdgeProfile.empty_credit_budget EdgeCreditBudget.new CreditBudgetInvariant
  split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, by scalar_tac, trivial⟩

/- Informal outline: rewrite both saturating subtractions with `u16_saturating_sub_val`, so
   `surplus = waiting - (limit - 1)`; the four claims are linear arithmetic over that value. -/
/-- `EdgeProfile::surplus_connections` never closes more connections than wait, leaves room for one
more below the limit, and closes none while a place is free. -/
theorem profile_surplus_connections_spec (p : EdgeProfile) (waiting : U16) :
    EdgeProfile.surplus_connections p waiting ⦃ surplus =>
      surplus.val ≤ waiting.val ∧
      (0 < p.max_waiting_connections.val →
        waiting.val - surplus.val + 1 ≤ p.max_waiting_connections.val) ∧
      (waiting.val < p.max_waiting_connections.val → surplus.val = 0) ∧
      (waiting.val = p.max_waiting_connections.val → 0 < waiting.val → surplus.val = 1) ⦄ := by
  unfold EdgeProfile.surplus_connections
  simp only [lift, bind_ok, WP.spec_ok]
  have h1 := u16_saturating_sub_val p.max_waiting_connections 1#u16
  have h2 := u16_saturating_sub_val waiting
    (core.num.U16.saturating_sub p.max_waiting_connections 1#u16)
  exact ⟨by scalar_tac, fun _ => by scalar_tac, fun _ => by scalar_tac, fun _ _ => by scalar_tac⟩

/- Informal outline: exhaustively check all 5 × 6 constructor pairs `(state, event)` so that
   downstream transition theorems fold `EdgeSessionTransition.next_state` to `nextStateSpec`. -/
/-- Fold theorem: `EdgeSessionTransition::next_state` refines `nextStateSpec` for every `(state, event)`. -/
theorem session_transition_refines (state : EdgeSessionState) (event : EdgeSessionEvent) :
    EdgeSessionTransition.next_state state event = ok (nextStateSpec state event) := by
  cases state <;> cases event <;> rfl

/- Informal outline: fold `EdgeSessionTransition.next_state` via `session_transition_refines`
   and discharge the trivial postcondition `True` with `WP.spec_ok`. -/
/-- `EdgeSessionTransition::next_state` is total: it returns `ok` (never diverges or panics) for every `(state, event)`. -/
theorem session_transition_total (state : EdgeSessionState) (event : EdgeSessionEvent) :
    EdgeSessionTransition.next_state state event ⦃ _ => True ⦄ := by
  rw [session_transition_refines, WP.spec_ok]
  trivial

/- Informal outline: construct a witness chain `Disconnected → Connecting → Handshaking → Active → Reconnecting`
   using `SessionReachable.step` and dispatch every `EdgeSessionState` constructor to its witness. -/
/-- Every `EdgeSessionState` is reachable from `Disconnected` via `EdgeSessionTransition::next_state`. -/
theorem session_all_states_reachable (state : EdgeSessionState) :
    SessionReachable state := by
  have hConn : SessionReachable .Connecting :=
    SessionReachable.step SessionReachable.disconnected (e := .ConnectRequested) rfl
  have hHand : SessionReachable .Handshaking :=
    SessionReachable.step hConn (e := .LinkOpened) rfl
  have hAct : SessionReachable .Active :=
    SessionReachable.step hHand (e := .HandshakeAccepted) rfl
  have hReconn : SessionReachable .Reconnecting :=
    SessionReachable.step hAct (e := .LinkClosed) rfl
  cases state with
  | Disconnected => exact SessionReachable.disconnected
  | Connecting => exact hConn
  | Handshaking => exact hHand
  | Active => exact hAct
  | Reconnecting => exact hReconn

/- Informal outline: inspect the pure helper table `nextStateSpec` across all `(state, event)` pairs;
   only `(Handshaking, HandshakeAccepted)` returns `.Ok .Active`. -/
/-- Pure helper lemma: `nextStateSpec` yields `Ok Active` only for `(Handshaking, HandshakeAccepted)`. -/
theorem nextStateSpec_active_only_from_handshaking
    (state : EdgeSessionState) (event : EdgeSessionEvent) :
    nextStateSpec state event = core.result.Result.Ok EdgeSessionState.Active →
      state = EdgeSessionState.Handshaking ∧ event = EdgeSessionEvent.HandshakeAccepted := by
  cases state <;> cases event <;> simp [nextStateSpec]

/- Informal outline: rewrite `EdgeSessionTransition.next_state` to `ok (nextStateSpec state event)`
   using the fold theorem `session_transition_refines`, then apply `nextStateSpec_active_only_from_handshaking`. -/
/-- Only `Handshaking` with `HandshakeAccepted` can enter `Active`. -/
theorem session_active_only_from_handshaking (state : EdgeSessionState) (event : EdgeSessionEvent) :
    EdgeSessionTransition.next_state state event ⦃ r =>
      r = core.result.Result.Ok EdgeSessionState.Active →
        state = EdgeSessionState.Handshaking ∧ event = EdgeSessionEvent.HandshakeAccepted ⦄ := by
  rw [session_transition_refines, WP.spec_ok]
  exact nextStateSpec_active_only_from_handshaking state event

/- Informal outline: check the five states; the two settled ones return `none`, the other three an
   event whose table entry is `Ok`. -/
/-- The event that a deadline stands for is always permitted in the state it was armed in. -/
theorem deadline_event_is_permitted (state : EdgeSessionState) :
    EdgeSessionState.deadline_event state ⦃ r =>
      ∀ event, r = some event → ∃ next, nextStateSpec state event = core.result.Result.Ok next ⦄ := by
  cases state <;> simp [EdgeSessionState.deadline_event, nextStateSpec]

/- Informal outline: check the five states. -/
/-- A deadline means nothing exactly in the settled states. -/
theorem deadline_event_none_iff_settled (state : EdgeSessionState) :
    EdgeSessionState.deadline_event state ⦃ r =>
      r = none ↔ state = EdgeSessionState.Disconnected ∨ state = EdgeSessionState.Active ⦄ := by
  cases state <;> simp [EdgeSessionState.deadline_event]

/- Informal outline: the constructor sets the delay to the minimum and raises the maximum to it. -/
/-- `EdgeReconnectBackoff::new` establishes the backoff bounds for any two arguments. -/
theorem backoff_new_bounded (min max : U32) :
    EdgeReconnectBackoff.new min max ⦃ b =>
      BackoffInvariant b ∧ b.delay_millis = min ∧ b.min_millis = min ⦄ := by
  unfold EdgeReconnectBackoff.new BackoffInvariant
  split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨⟨by scalar_tac, by scalar_tac⟩, trivial, trivial⟩

/- Informal outline: a saturating sum with itself is at least the old delay whenever it does not
   exceed the maximum; otherwise the delay becomes the maximum, which is at least the old delay. -/
private theorem saturating_double_ge (x : U32) :
    x.val ≤ (core.num.U32.saturating_add x x).val := by
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  have hx := x.hBounds
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  rw [hm]
  simp only [UScalar.val, UScalarTy.numBits] at hx ⊢
  rw [Nat.mod_eq_of_lt (by scalar_tac)]
  scalar_tac

/-- `EdgeReconnectBackoff::advance` never shortens the delay and never exceeds the maximum. -/
theorem backoff_advance_bounded (b : EdgeReconnectBackoff) (hb : BackoffInvariant b) :
    EdgeReconnectBackoff.advance b ⦃ b' =>
      BackoffInvariant b' ∧ b.delay_millis.val ≤ b'.delay_millis.val ∧
      b'.min_millis = b.min_millis ∧ b'.max_millis = b.max_millis ⦄ := by
  have hge := saturating_double_ge b.delay_millis
  unfold EdgeReconnectBackoff.advance BackoffInvariant at *
  simp only [lift, bind_ok]
  split_ifs <;> simp only [WP.spec_ok] <;>
    exact ⟨⟨by scalar_tac, by scalar_tac⟩, by scalar_tac, trivial, trivial⟩

/- Informal outline: the delay becomes the minimum, which the invariant places below the maximum. -/
/-- `EdgeReconnectBackoff::reset` returns to the minimum delay. -/
theorem backoff_reset_bounded (b : EdgeReconnectBackoff) (hb : BackoffInvariant b) :
    EdgeReconnectBackoff.reset b ⦃ b' =>
      BackoffInvariant b' ∧ b'.delay_millis = b.min_millis ∧ b'.max_millis = b.max_millis ⦄ := by
  unfold EdgeReconnectBackoff.reset BackoffInvariant at *
  simp only [WP.spec_ok]
  exact ⟨⟨by scalar_tac, by scalar_tac⟩, trivial, trivial⟩

/- Informal outline: the profile calls the constructor, so `backoff_new_bounded` applies. -/
/-- Every profile yields a bounded backoff. -/
theorem profile_backoff_bounded (p : EdgeProfile) :
    EdgeProfile.reconnect_backoff p ⦃ b => BackoffInvariant b ⦄ := by
  unfold EdgeProfile.reconnect_backoff
  exact WP.spec_mono (backoff_new_bounded _ _) (fun _ h => h.1)

/- Informal outline: split on the state, then on the comparisons the Rust code makes; each branch
   is the matching branch of `decideSpec` once the `U16` comparisons are read as `Nat`. -/
/-- `EdgeOfflinePolicy::decide` follows the decision table for every input. -/
theorem offline_policy_decide_refines (policy : EdgeOfflinePolicy) (state : EdgeSessionState)
    (credits : EdgeCreditBudget) (queued capacity : U16) :
    EdgeOfflinePolicy.decide policy state credits queued capacity ⦃ d =>
      d = decideSpec policy state credits.available.val queued.val capacity.val ⦄ := by
  have hq : queued = 0#u16 ↔ queued.val = 0 := by scalar_tac
  have hc : capacity = 0#u16 ↔ capacity.val = 0 := by scalar_tac
  have hlt : queued < capacity ↔ queued.val < capacity.val := by scalar_tac
  have h1 : credits.available ≥ 1#u16 ↔ 0 < credits.available.val := by scalar_tac
  cases state <;> cases policy <;>
    simp only [EdgeOfflinePolicy.decide, EdgeOfflinePolicy.decide_offline,
      EdgeCreditBudget.can_send, decideSpec, bind_ok, hq, hc, hlt, h1, decide_eq_true_eq] <;>
    split_ifs <;> simp_all [WP.spec_ok]

/- Informal outline: replace the decision by `decideSpec`; only `Queue` lengthens the queue, and it
   requires room. -/
/-- Carrying out any decision keeps a bounded queue bounded, under either policy. -/
theorem decided_queue_stays_bounded (policy : EdgeOfflinePolicy) (state : EdgeSessionState)
    (credits : EdgeCreditBudget) (queued capacity : U16) (hq : queued.val ≤ capacity.val) :
    EdgeOfflinePolicy.decide policy state credits queued capacity ⦃ d =>
      queuedAfter queued.val d ≤ capacity.val ⦄ := by
  refine WP.spec_mono (offline_policy_decide_refines policy state credits queued capacity) ?_
  intro d hd
  subst hd
  cases state <;> cases policy <;> simp only [decideSpec] <;> split_ifs <;>
    simp only [queuedAfter] <;> scalar_tac

/- Informal outline: the decision queues exactly when there is room, and every other branch keeps the
   length of a queue that is full. -/
/-- A message that must not be refused is queued exactly when there is room. Otherwise one message is
lost, and the queue stays bounded. `EdgeGatewayProxy::tell` decides this for a message that an active
session cannot send. -/
theorem waiting_message_is_queued_or_one_is_lost (policy : EdgeOfflinePolicy)
    (queued capacity : U16) (hq : queued.val ≤ capacity.val) :
    EdgeOfflinePolicy.decide_offline policy queued capacity ⦃ d =>
      (d = .Queue ↔ queued.val < capacity.val) ∧
      (d = .Queue ∨ d = .EvictOldest ∨ d = .DropNewest) ∧
      queuedAfter queued.val d ≤ capacity.val ⦄ := by
  have hc : capacity = 0#u16 ↔ capacity.val = 0 := by scalar_tac
  have hlt : queued < capacity ↔ queued.val < capacity.val := by scalar_tac
  cases policy <;> simp only [EdgeOfflinePolicy.decide_offline, hc, hlt] <;>
    split_ifs <;> simp only [WP.spec_ok, queuedAfter] <;> simp_all <;> scalar_tac

/- Informal outline: replace the decision by `decideSpec`; its active row has only these two results. -/
/-- An active session sends or refuses: the queue does not grow. -/
theorem active_session_never_queues (policy : EdgeOfflinePolicy) (credits : EdgeCreditBudget)
    (queued capacity : U16) :
    EdgeOfflinePolicy.decide policy .Active credits queued capacity ⦃ d =>
      d = .Send ∨ d = .Backpressure ⦄ := by
  refine WP.spec_mono (offline_policy_decide_refines policy .Active credits queued capacity) ?_
  intro d hd
  subst hd
  simp only [decideSpec]
  split_ifs <;> simp

/- Informal outline: `wrapping_sub` is the forward distance on the circle; the two comparisons of
   the Rust code are the two conjuncts of `Newer`. -/
/-- `EdgeSequence::is_newer_than` holds exactly when the frame lies ahead by less than half the circle. -/
theorem sequence_is_newer_than_spec (a b : EdgeSequence) :
    EdgeSequence.is_newer_than a b ⦃ r => r = true ↔ Newer a b ⦄ := by
  unfold EdgeSequence.is_newer_than Newer forwardDistance
  simp only [lift, bind_ok]
  have hd := core.num.U32.wrapping_sub_val_eq a b
  simp only [UScalar.size_def, UScalarTy.numBits] at hd
  generalize core.num.U32.wrapping_sub a b = distance at hd ⊢
  split_ifs with h <;> simp only [WP.spec_ok, decide_eq_true_eq, Bool.false_eq_true, false_iff] <;>
    simp only [bne_iff_ne, ne_eq] at h <;> rw [← hd] <;> scalar_tac

/- Informal outline: adding one moves forward by a distance of one, also when the sum wraps to zero. -/
/-- The next sequence number is newer, across the wrap past `u32::MAX` too. -/
theorem sequence_successor_is_newer (s : EdgeSequence) :
    EdgeSequence.successor s ⦃ s' => Newer s' s ⦄ := by
  unfold EdgeSequence.successor Newer forwardDistance
  simp only [lift, bind_ok, WP.spec_ok, core.num.U32.wrapping_add_val_eq, UScalar.size_def,
    UScalarTy.numBits]
  scalar_tac

/- Informal outline: the distance from a number to itself is a full circle, which is zero. -/
/-- No sequence number is newer than itself. -/
theorem sequence_newer_is_irreflexive (s : EdgeSequence) : ¬ Newer s s := by
  have hs : s.val < 2 ^ 32 := by scalar_tac
  have hd : forwardDistance s s = 0 := by
    unfold forwardDistance
    rw [Nat.add_sub_cancel' (Nat.le_of_lt hs), Nat.mod_self]
  simp [Newer, hd]

/- Informal outline: the two distances between different numbers add up to a full circle, so both
   cannot be below half of it. -/
/-- Two sequence numbers are never both newer than each other. -/
theorem sequence_newer_is_asymmetric (a b : EdgeSequence) (h : Newer a b) : ¬ Newer b a := by
  unfold Newer forwardDistance at *
  scalar_tac

/- Informal outline: `accept` stores the candidate exactly when `admits` allows it, and `admits` is
   `is_newer_than` on the stored number, or `true` when there is none. -/
/-- `EdgeInboundSequence::accept` admits exactly the first frame and newer ones, and changes
nothing when it refuses. -/
theorem inbound_sequence_accept_spec (s : EdgeInboundSequence) (candidate : EdgeSequence) :
    EdgeInboundSequence.accept s candidate ⦃ r =>
      (r.1 = true ↔ ∀ last, s.last = some last → Newer candidate last) ∧
      (r.1 = true → r.2.last = some candidate) ∧
      (r.1 = false → r.2 = s) ⦄ := by
  unfold EdgeInboundSequence.accept EdgeInboundSequence.admits
  cases h : s.last with
  | none => simp [WP.spec_ok]
  | some last =>
    have hn := sequence_is_newer_than_spec candidate last
    refine WP.spec_bind hn ?_
    intro b hb
    cases b <;> simp_all [WP.spec_ok]

/- Informal outline: acceptance would make the number newer than itself, which
   `sequence_newer_is_irreflexive` rules out. -/
/-- A frame accepted once is refused when the link delivers it again. -/
theorem inbound_sequence_rejects_redelivery (candidate : EdgeSequence) :
    EdgeInboundSequence.accept { last := some candidate } candidate ⦃ r =>
      r.1 = false ∧ r.2 = { last := some candidate } ⦄ := by
  refine WP.spec_mono (inbound_sequence_accept_spec _ candidate) ?_
  intro r hr
  have hfalse : r.1 = false := by
    by_contra htrue
    have := hr.1.mp (by simpa using htrue) candidate rfl
    exact sequence_newer_is_irreflexive candidate this
  exact ⟨hfalse, hr.2.2 hfalse⟩

/- Informal outline: `new` stores its argument in the only field. -/
/-- `EdgeFrameLimit::new` keeps the largest payload size. -/
theorem frame_limit_new_spec (max : U16) :
    EdgeFrameLimit.new max ⦃ limit => limit.max_payload_bytes = max ⦄ := by
  unfold EdgeFrameLimit.new
  simp only [WP.spec_ok]

/- Informal outline: `progress` widens `announced` from `u16` to `usize`, which keeps its value, and
   compares in the order of `progressSpec`, so both take the same branch. -/
/-- `EdgeFrameLimit::progress` is the decision table of `takeNext`. -/
theorem frame_limit_progress_refines (limit : EdgeFrameLimit) (announced : U16) (arrived : Usize) :
    EdgeFrameLimit.progress limit announced arrived ⦃ p =>
      p = progressSpec limit.max_payload_bytes.val announced.val arrived.val ⦄ := by
  have hcast : (UScalar.cast .Usize announced).val = announced.val := by
    simp
  unfold EdgeFrameLimit.progress progressSpec
  simp only [lift]
  split_ifs <;> simp_all [Nat.not_lt_of_le]

/- Informal outline: only the first branch of `progressSpec` refuses. -/
/-- A frame is refused exactly when its header announces more than the limit, whatever has arrived. -/
theorem frame_limit_refuses_iff_oversized (limit : EdgeFrameLimit) (announced : U16)
    (arrived : Usize) :
    EdgeFrameLimit.progress limit announced arrived ⦃ p =>
      p = .TooLarge ↔ limit.max_payload_bytes.val < announced.val ⦄ := by
  apply WP.spec_mono (frame_limit_progress_refines limit announced arrived)
  rintro p rfl
  unfold progressSpec
  split_ifs <;> simp_all

/- Informal outline: only the last branch of `progressSpec` completes. -/
/-- A frame is taken exactly when it is within the limit and its whole payload has arrived. -/
theorem frame_limit_completes_iff_whole (limit : EdgeFrameLimit) (announced : U16)
    (arrived : Usize) :
    EdgeFrameLimit.progress limit announced arrived ⦃ p =>
      p = .Complete ↔ announced.val ≤ limit.max_payload_bytes.val ∧ announced.val ≤ arrived.val ⦄ := by
  apply WP.spec_mono (frame_limit_progress_refines limit announced arrived)
  rintro p rfl
  unfold progressSpec
  split_ifs <;> simp_all

/- Informal outline: a receiver waits only when `arrived < announced` and `announced ≤ limit`. -/
/-- A receiver that waits for more bytes holds less than one payload of the permitted size. -/
theorem frame_limit_waits_below_limit (limit : EdgeFrameLimit) (announced : U16)
    (arrived : Usize) :
    EdgeFrameLimit.progress limit announced arrived ⦃ p =>
      p = .Incomplete → arrived.val < limit.max_payload_bytes.val ⦄ := by
  apply WP.spec_mono (frame_limit_progress_refines limit announced arrived)
  rintro p rfl
  unfold progressSpec
  split_ifs with hlarge hshort
  · simp
  · intro _
    exact Nat.lt_of_lt_of_le hshort (Nat.le_of_not_lt hlarge)
  · simp

end EdgeSession.Proofs
