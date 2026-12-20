import EdgeSession.Types
import EdgeSession.Funs
import EdgeSession.Spec

/-! Proofs of `fraktor-edge-domain` (`crates/fraktor-edge-domain/src/`, #2065), extracted by
Aeneas into `EdgeSession.Funs`, against `EdgeSession.Spec` translated from
`crates/fraktor-edge-kernel/specs/edge_session.qnt`:

| `edge_session.qnt` | theorem |
|---|---|
| `creditsBounded` (`EdgeCreditBudget::new`, `full`, `replenish`) | `credit_budget_new_bounded`, `credit_budget_full_bounded`, `credit_budget_replenish_bounded` |
| `inactiveHasNoCredits` (`EdgeProfile::empty_credit_budget`) | `profile_empty_budget_bounded` |
| `sendData`, `sendBurst` credit guard and debit (`can_send`, `try_consume`) | `credit_budget_can_send_spec`, `credit_budget_try_consume_spec` |
| `validState` and `connect`, `openLink`, `handshakeAccept`, `handshakeReject`, `closeLink`, `backoffElapsed` | `session_transition_refines`, `session_transition_total`, `session_all_states_reachable`, `session_active_only_from_handshaking` |
-/

namespace EdgeSession.Proofs

open Aeneas Aeneas.Std Result fraktor_edge_domain
open edge_credit_budget edge_profile
open session.edge_session_state session.edge_session_event session.edge_session_error
open session.edge_session_transition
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

/- Informal outline: `empty_credit_budget` delegates to `EdgeCreditBudget.new p.initial_credits 0`;
   since `0 ≤ p.initial_credits`, `available = 0 ≤ capacity = p.initial_credits` in both `if` branches. -/
/-- `EdgeProfile::constrained` and `EdgeProfile::standard` produce valid empty credit budgets. -/
theorem profile_empty_budget_bounded (p : EdgeProfile) :
    EdgeProfile.empty_credit_budget p ⦃ b =>
      CreditBudgetInvariant b ∧ b.available.val = 0 ∧ b.capacity = p.initial_credits ⦄ := by
  unfold EdgeProfile.empty_credit_budget EdgeCreditBudget.new CreditBudgetInvariant
  split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, by scalar_tac, trivial⟩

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

end EdgeSession.Proofs
