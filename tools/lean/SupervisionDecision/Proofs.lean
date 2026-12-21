-- SPDX-License-Identifier: Apache-2.0
import RestartHistory.Funs
import SupervisionDecision.Spec

/-!
Proofs for pure supervision decision logic extracted from `fraktor-actor-kernel-domain`
(`crates/fraktor-actor-kernel-domain/src/supervision/`):
- `supervision_directive.rs` (`SupervisionDirective`)
- `supervision_failure_kind.rs` (`SupervisionFailureKind`)
- `supervision_policy.rs` (`SupervisionPolicy`)
- `strategy_selection_input.rs` (`StrategySelectionInput`)
- `strategy_selection.rs` (`StrategySelection`)

Source of specifications (Quint master):
| `.qnt` file | Quint item | Lean theorem(s) |
|---|---|---|
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `invI3DefaultStopsDeathPact` | `default_directive_death_pact_is_stop`, `default_policy_stops_death_pact` |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `supervisorDecide` | `policy_decide_refines`, `resolve_with_permission_refines`, `strategy_select_refines` |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `invI5CustomRestartBudget` | `restart_consumes_budget_and_stops_when_denied` |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `invI6CustomResumePreservesBudget` | `resume_preserves_budget_and_stays_resume` |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `invI7CustomEscalatePropagatesToParent` | `escalate_preserves_budget_and_skips_local_log` |
| `crates/fraktor-actor/specs/escalate_supervision.qnt` | `onlyLocalDecisionsPublish` | `only_local_decisions_publish`, `local_log_level_matches_directive` |
| `crates/fraktor-actor/specs/pool_routee_supervision.qnt` | `suppliedStrategyReceivesKill` | `non_top_parent_selects_spawn_strategy_on_kill` |
| `crates/fraktor-actor/specs/post_restart_supervision.qnt` | `decide` | `post_restart_never_uses_spawn_strategy`, `post_restart_default_stops_and_ignores_spawn_strategy` |
| `crates/fraktor-actor/specs/post_restart_supervision.qnt` | `retryHistoryCountsRefusedAttempts` | `post_restart_retry_refusal_stops_and_counts` |
-/

namespace SupervisionDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustDirective := supervision.supervision_directive.SupervisionDirective
abbrev RustFailureKind := supervision.supervision_failure_kind.SupervisionFailureKind
abbrev RustPolicy := supervision.supervision_policy.SupervisionPolicy
abbrev RustSelection := supervision.strategy_selection.StrategySelection
abbrev RustSelectionInput := supervision.strategy_selection_input.StrategySelectionInput

/-- Abstraction from Rust `SupervisionDirective` to `Spec.Directive`. -/
def absDirective : RustDirective → SupervisionDecision.Spec.Directive
  | .Resume => .resume
  | .Restart => .restart
  | .Stop => .stop
  | .Escalate => .escalate

/-- Abstraction from Rust `SupervisionFailureKind` to `Spec.FailureKind`. -/
def absFailureKind : RustFailureKind → SupervisionDecision.Spec.FailureKind
  | .Initialization => .initialization
  | .Killed => .killed
  | .DeathPact => .deathPact
  | .MessageHandling => .messageHandling
  | .PostRestart => .postRestart
  | .NonException => .nonException

/-- Abstraction from Rust `SupervisionPolicy` to `Spec.Policy`. -/
def absPolicy : RustPolicy → SupervisionDecision.Spec.Policy
  | .Default => .default
  | .StopAlways => .stopAlways
  | .AllForOne => .allForOne
  | .OneForOne restartInit => .oneForOne restartInit

/-- Abstraction from Rust `StrategySelection` to `Spec.Selection`. -/
def absSelection : RustSelection → SupervisionDecision.Spec.Selection
  | .SpawnDeciderAllForOne => .spawnDeciderAllForOne
  | .SpawnDeciderOneForOne => .spawnDeciderOneForOne
  | .GoverningDeciderAllForOne => .governingDeciderAllForOne
  | .GoverningDeciderOneForOne => .governingDeciderOneForOne
  | .SpawnPolicy => .spawnPolicy
  | .GoverningPolicy => .governingPolicy
  | .DefaultPolicy => .defaultPolicy

/-- Helper: monadic `if c then ok a else ok b` collapses to pure `if c then a else b`. -/
private theorem bind_ite_ok {α β : Type} (c : Bool) (a b : α) (f : α → Result β) :
    ((if c then ok a else ok b) >>= f) = f (if c then a else b) := by
  cases c <;> simp [bind_tc_ok, bind_ok]

/-- Helper: `if c then ok a else ok b` pushes `ok` outside the conditional. -/
private theorem ite_ok {α : Type} (c : Bool) (a b : α) :
    (if c then ok a else ok b) = ok (if c then a else b) := by
  cases c <;> simp

/-- Helper: `absSelection` distributes over conditionals. -/
private theorem absSelection_ite (c : Bool) (a b : RustSelection) :
    absSelection (if c then a else b) = if c then absSelection a else absSelection b := by
  cases c <;> simp

/-- Helper: `is_post_restart` refines `Spec.isPostRestart`. -/
private theorem is_post_restart_refines (k : RustFailureKind) :
    supervision.supervision_failure_kind.SupervisionFailureKind.is_post_restart k =
      ok (SupervisionDecision.Spec.isPostRestart (absFailureKind k)) := by
  cases k <;> rfl

/-- Helper: `is_initialization` refines `Spec.isInitialization`. -/
private theorem is_initialization_refines (k : RustFailureKind) :
    supervision.supervision_failure_kind.SupervisionFailureKind.is_initialization k =
      ok (SupervisionDecision.Spec.isInitialization (absFailureKind k)) := by
  cases k <;> rfl

/-- Helper: `uses_spawn_strategy` refines `Spec.usesSpawnStrategy`. -/
private theorem uses_spawn_strategy_refines (s : RustSelection) :
    supervision.strategy_selection.StrategySelection.uses_spawn_strategy s =
      ok (SupervisionDecision.Spec.usesSpawnStrategy (absSelection s)) := by
  cases s <;> rfl

/- Informal: case split on all 6 `SupervisionFailureKind` variants; each maps to the
exact directive of `Spec.defaultDirective`. -/
theorem default_directive_refines (k : RustFailureKind) :
    ∃ d,
      supervision.supervision_policy.SupervisionPolicy.default_directive k = ok d ∧
      absDirective d = SupervisionDecision.Spec.defaultDirective (absFailureKind k) := by
  cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: `default_directive DeathPact` evaluates directly to `ok .Stop`, which
satisfies `Spec.DefaultStopsDeathPact`. -/
theorem default_directive_death_pact_is_stop :
    ∃ d,
      supervision.supervision_policy.SupervisionPolicy.default_directive .DeathPact = ok d ∧
      SupervisionDecision.Spec.DefaultStopsDeathPact (absDirective d) := by
  refine ⟨.Stop, rfl, ?_⟩
  simp [SupervisionDecision.Spec.DefaultStopsDeathPact, absDirective]

/- Informal: `SupervisionPolicy::Default.decide(DeathPact)` delegates to
`default_directive DeathPact`, returning `ok .Stop` and never restarting, resuming,
or escalating (`death_pact_supervision.qnt::invI3DefaultStopsDeathPact`). -/
theorem default_policy_stops_death_pact :
    ∃ d,
      supervision.supervision_policy.SupervisionPolicy.decide .Default .DeathPact = ok d ∧
      SupervisionDecision.Spec.DefaultStopsDeathPact (absDirective d) := by
  refine ⟨.Stop, rfl, ?_⟩
  simp [SupervisionDecision.Spec.DefaultStopsDeathPact, absDirective]

/- Informal: case split on `SupervisionPolicy` (including `restart_initialization_failures`)
and `SupervisionFailureKind`; every case matches `Spec.policyDecide`. -/
theorem policy_decide_refines (p : RustPolicy) (k : RustFailureKind) :
    ∃ d,
      supervision.supervision_policy.SupervisionPolicy.decide p k = ok d ∧
      absDirective d = SupervisionDecision.Spec.policyDecide (absPolicy p) (absFailureKind k) := by
  cases p with
  | Default => cases k <;> exact ⟨_, rfl, rfl⟩
  | StopAlways => cases k <;> exact ⟨_, rfl, rfl⟩
  | AllForOne => cases k <;> exact ⟨_, rfl, rfl⟩
  | OneForOne b => cases b <;> cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on `SupervisionDirective` and `restartPermitted`; every case
matches `Spec.resolveWithPermission`. -/
theorem resolve_with_permission_refines (d : RustDirective) (restartPermitted : Bool) :
    ∃ d',
      supervision.supervision_directive.SupervisionDirective.resolve_with_permission d restartPermitted = ok d' ∧
      absDirective d' = SupervisionDecision.Spec.resolveWithPermission (absDirective d) restartPermitted := by
  cases d <;> cases restartPermitted <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Restart` consumes retry budget (`consumes_restart_budget = ok true`),
remains `Restart` when permission is granted, and becomes `Stop` when permission is
denied (`death_pact_supervision.qnt::invI5CustomRestartBudget`). -/
theorem restart_consumes_budget_and_stops_when_denied :
    supervision.supervision_directive.SupervisionDirective.consumes_restart_budget .Restart = ok true ∧
    supervision.supervision_directive.SupervisionDirective.resolve_with_permission .Restart true = ok .Restart ∧
    supervision.supervision_directive.SupervisionDirective.resolve_with_permission .Restart false = ok .Stop := by
  exact ⟨rfl, rfl, rfl⟩

/- Informal: `Resume` never consumes retry budget and stays `Resume` regardless of
restart permission (`death_pact_supervision.qnt::invI6CustomResumePreservesBudget`). -/
theorem resume_preserves_budget_and_stays_resume (restartPermitted : Bool) :
    supervision.supervision_directive.SupervisionDirective.consumes_restart_budget .Resume = ok false ∧
    supervision.supervision_directive.SupervisionDirective.resolve_with_permission .Resume restartPermitted = ok .Resume := by
  cases restartPermitted <;> exact ⟨rfl, rfl⟩

/- Informal: `Escalate` never consumes retry budget, stays `Escalate` regardless of
restart permission, and publishes no local supervision log
(`death_pact_supervision.qnt::invI7CustomEscalatePropagatesToParent`). -/
theorem escalate_preserves_budget_and_skips_local_log (restartPermitted : Bool) :
    supervision.supervision_directive.SupervisionDirective.consumes_restart_budget .Escalate = ok false ∧
    supervision.supervision_directive.SupervisionDirective.resolve_with_permission .Escalate restartPermitted = ok .Escalate ∧
    supervision.supervision_directive.SupervisionDirective.publishes_local_log .Escalate = ok false := by
  cases restartPermitted <;> exact ⟨rfl, rfl, rfl⟩

/- Informal: `publishes_local_log` returns `ok true` iff `d ≠ .Escalate`
(`escalate_supervision.qnt::onlyLocalDecisionsPublish`). -/
theorem only_local_decisions_publish (d : RustDirective) :
    ∃ pub,
      supervision.supervision_directive.SupervisionDirective.publishes_local_log d = ok pub ∧
      (pub = true ↔ d ≠ .Escalate) := by
  cases d <;> exact ⟨_, rfl, by simp⟩

/- Informal: every `SupervisionDirective` satisfies `Spec.OnlyLocalDecisionsPublish`
with `is_warning_log` true iff `Resume` and `is_error_log` true iff `Restart` or `Stop`. -/
theorem local_log_level_matches_directive (d : RustDirective) :
    ∃ pub warn err,
      supervision.supervision_directive.SupervisionDirective.publishes_local_log d = ok pub ∧
      supervision.supervision_directive.SupervisionDirective.is_warning_log d = ok warn ∧
      supervision.supervision_directive.SupervisionDirective.is_error_log d = ok err ∧
      pub = SupervisionDecision.Spec.publishesLocalLog (absDirective d) ∧
      warn = SupervisionDecision.Spec.isWarningLog (absDirective d) ∧
      err = SupervisionDecision.Spec.isErrorLog (absDirective d) ∧
      SupervisionDecision.Spec.OnlyLocalDecisionsPublish (absDirective d) := by
  cases d <;>
    exact ⟨_, _, _, rfl, rfl, rfl, rfl, rfl, rfl,
      by simp [SupervisionDecision.Spec.OnlyLocalDecisionsPublish,
        SupervisionDecision.Spec.publishesLocalLog,
        SupervisionDecision.Spec.isWarningLog,
        SupervisionDecision.Spec.isErrorLog, absDirective]⟩

/- Informal: rewrite the two `SupervisionFailureKind` predicate calls via
`is_post_restart_refines` and `is_initialization_refines`, collapse every monadic
`if ... then ok _ else ok _` binding via `bind_ite_ok` and `ite_ok`, and push
`absSelection` through the pure conditional ladder via `absSelection_ite`. -/
theorem strategy_select_refines (input : RustSelectionInput) :
    ∃ s,
      supervision.strategy_selection.StrategySelection.select input = ok s ∧
      absSelection s =
        SupervisionDecision.Spec.selectStrategy
          (absFailureKind input.failure_kind)
          input.parent_not_top
          input.escalation
          input.has_governing
          input.governing_is_all_for_one
          input.governing_has_custom_decider
          input.has_spawn
          input.spawn_is_all_for_one
          input.spawn_has_custom_decider := by
  unfold supervision.strategy_selection.StrategySelection.select
  unfold SupervisionDecision.Spec.selectStrategy
  simp only [is_post_restart_refines, is_initialization_refines, bind_tc_ok, bind_ok, bind_ite_ok, ite_ok]
  refine ⟨_, rfl, ?_⟩
  simp only [absSelection_ite, absSelection]

/- Informal: when a non-top parent (`parent_not_top = true`) has a spawn-attached
strategy (`has_spawn = true`, as a pool router head does) and the child fails with
`Killed`, `StrategySelection::select` always selects the spawn strategy
(`pool_routee_supervision.qnt::suppliedStrategyReceivesKill`). -/
theorem non_top_parent_selects_spawn_strategy_on_kill
    (escalation hasGoverning governingIsAfo governingHasCustom spawnIsAfo spawnHasCustom : Bool) :
    ∃ s,
      supervision.strategy_selection.StrategySelection.select
        { failure_kind := .Killed
          parent_not_top := true
          escalation := escalation
          has_governing := hasGoverning
          governing_is_all_for_one := governingIsAfo
          governing_has_custom_decider := governingHasCustom
          has_spawn := true
          spawn_is_all_for_one := spawnIsAfo
          spawn_has_custom_decider := spawnHasCustom } = ok s ∧
      supervision.strategy_selection.StrategySelection.uses_spawn_strategy s = ok true := by
  obtain ⟨s, hs, habs⟩ := strategy_select_refines
    { failure_kind := .Killed
      parent_not_top := true
      escalation := escalation
      has_governing := hasGoverning
      governing_is_all_for_one := governingIsAfo
      governing_has_custom_decider := governingHasCustom
      has_spawn := true
      spawn_is_all_for_one := spawnIsAfo
      spawn_has_custom_decider := spawnHasCustom }
  refine ⟨s, hs, ?_⟩
  rw [uses_spawn_strategy_refines, habs]
  cases spawnIsAfo <;> rfl

/- Informal: for any `PostRestart` failure, `effective_has_spawn` is `false`, so every
branch of `StrategySelection::select` returns a non-spawn selection
(`post_restart_supervision.qnt::decide`). -/
theorem post_restart_never_uses_spawn_strategy
    (parentNotTop escalation hasGoverning governingIsAfo governingHasCustom
     hasSpawn spawnIsAfo spawnHasCustom : Bool) :
    ∃ s,
      supervision.strategy_selection.StrategySelection.select
        { failure_kind := .PostRestart
          parent_not_top := parentNotTop
          escalation := escalation
          has_governing := hasGoverning
          governing_is_all_for_one := governingIsAfo
          governing_has_custom_decider := governingHasCustom
          has_spawn := hasSpawn
          spawn_is_all_for_one := spawnIsAfo
          spawn_has_custom_decider := spawnHasCustom } = ok s ∧
      supervision.strategy_selection.StrategySelection.uses_spawn_strategy s = ok false := by
  obtain ⟨s, hs, habs⟩ := strategy_select_refines
    { failure_kind := .PostRestart
      parent_not_top := parentNotTop
      escalation := escalation
      has_governing := hasGoverning
      governing_is_all_for_one := governingIsAfo
      governing_has_custom_decider := governingHasCustom
      has_spawn := hasSpawn
      spawn_is_all_for_one := spawnIsAfo
      spawn_has_custom_decider := spawnHasCustom }
  refine ⟨s, hs, ?_⟩
  rw [uses_spawn_strategy_refines, habs]
  cases parentNotTop <;> cases hasGoverning <;> cases governingIsAfo <;> cases governingHasCustom <;> rfl

/- Informal: every built-in `SupervisionPolicy` maps `PostRestart` to `Stop`, and
`StrategySelection::select` ignores any spawn-attached strategy on `PostRestart`
(`post_restart_supervision.qnt::decide`). -/
theorem post_restart_default_stops_and_ignores_spawn_strategy
    (p : RustPolicy)
    (parentNotTop escalation hasGoverning governingIsAfo governingHasCustom
     hasSpawn spawnIsAfo spawnHasCustom : Bool) :
    supervision.supervision_policy.SupervisionPolicy.decide p .PostRestart = ok .Stop ∧
    ∃ s,
      supervision.strategy_selection.StrategySelection.select
        { failure_kind := .PostRestart
          parent_not_top := parentNotTop
          escalation := escalation
          has_governing := hasGoverning
          governing_is_all_for_one := governingIsAfo
          governing_has_custom_decider := governingHasCustom
          has_spawn := hasSpawn
          spawn_is_all_for_one := spawnIsAfo
          spawn_has_custom_decider := spawnHasCustom } = ok s ∧
      supervision.strategy_selection.StrategySelection.uses_spawn_strategy s = ok false := by
  refine ⟨?_, post_restart_never_uses_spawn_strategy parentNotTop escalation hasGoverning
    governingIsAfo governingHasCustom hasSpawn spawnIsAfo spawnHasCustom⟩
  cases p <;> rfl

/- Informal: when a `Restart` directive is refused permission (`restartPermitted = false`),
`consumes_restart_budget` is `true` (the attempt was counted against `RestartHistory`)
and `resolve_with_permission` turns the directive into `Stop`
(`post_restart_supervision.qnt::retryHistoryCountsRefusedAttempts`). -/
theorem post_restart_retry_refusal_stops_and_counts :
    supervision.supervision_directive.SupervisionDirective.consumes_restart_budget .Restart = ok true ∧
    supervision.supervision_directive.SupervisionDirective.resolve_with_permission .Restart false = ok .Stop := by
  exact ⟨rfl, rfl⟩

/- Informal: negative control refuting the `DefaultRestartsDeathPact` mutant from
`death_pact_supervision.qnt`. -/
theorem refutes_default_restarts_death_pact_mutant :
    SupervisionDecision.Spec.mutantDefaultRestartsDeathPact .deathPact ≠
      SupervisionDecision.Spec.defaultDirective .deathPact := by
  decide

end SupervisionDecision.Proofs
