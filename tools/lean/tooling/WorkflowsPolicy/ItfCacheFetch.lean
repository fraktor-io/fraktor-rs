-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.ItfCachePublish

/-! How CI brings the ITF traces into a checkout (#4112).

The logs are public, a fork has no secret, and a build runs code of its dependencies. So the action masks
every form of the address before a step gets a secret, gives the keys to the fetch alone, and fetches in
every run. Quint and its packages, which write what no source has (#4205), come last and get no secret. A job reads no trace before it has called the action, and on a runner of
GitHub it passes no secret to it. No workflow but the publishing one names a write key. The
definitions are propositions about lists of steps of any length, and the theorems range over every
combination of facts, with no hypothesis about what a workflow looks like. They do not speak about the text
of the YAML: how `xtask` reads it is tested with weakened files in
`tools/xtask/xtask/tests/workflows/itf_cache_fetch.rs`. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.ItfCacheFetch

open itf_cache_fetch
open ItfCachePublish (Answer iff_of_spec Decides decides_of_spec usize_is)

/-! ### What the action and the workflows have to follow -/

/-- No input, secret, token, or variable. -/
def nothing : InputUse := ⟨false, false, false, false⟩

/-- What a step with this command has to read, and may read at most. -/
def needs : FetchCommand → InputUse
  | .Mask => ⟨true, false, false, false⟩
  | .Fetch => ⟨true, true, true, false⟩
  | .Build | .Install | .Generate | .Other => nothing

/-- The address, its authority, and its host, as written and in lower case. -/
def everyForm : MaskForms := ⟨true, true, true, true⟩

/-- A step for which `P` holds comes before `at_`. -/
def Before {α : Type} (P : α → Prop) (steps : List α) (at_ : Nat) : Prop :=
  ∃ before found, before < at_ ∧ steps[before]? = some found ∧ P found

/-- The step masks the address. -/
def Masks (step : FetchStep) : Prop := step.command = .Mask

/-- The step uses a secret for something else than masking it. -/
def UsesSecret (step : FetchStep) : Prop := step.reads ≠ nothing ∧ step.command ≠ .Mask

/-- The step runs tests, which may read traces. -/
def RunsTests (step : TraceStep) : Prop := step = .Read ∨ step = .Test

/-- One rule of the action, by the fault that breaking it gives. -/
def ActionKeeps (action : FetchAction) : FetchActionFault → Prop
  | .Inputs => action.reviewed_inputs = true
  | .Credentials => (∀ step ∈ action.steps.val, step.reads = needs step.command) ∧
      ∀ at_ step, action.steps.val[at_]? = some step → UsesSecret step → Before Masks action.steps.val at_
  | .Mask => ∀ step ∈ action.steps.val, step.command = .Mask → step.masks = everyForm
  | .Steps => action.steps.val.map (·.command) = [.Build, .Mask, .Fetch, .Install, .Generate] ∧
      ∀ step ∈ action.steps.val, step.other_condition = false
  | .UnsafeStep => ∀ step ∈ action.steps.val,
      step.writes_github_env = false ∧ step.ignores_failure = false ∧ step.unknown_key = false

/-- One rule of a job that reads traces, by the fault that breaking it gives. -/
def TraceKeeps (steps : List TraceStep) : TraceJobFault → Prop
  | .ChangedFetch => TraceStep.ChangedFetch ∉ steps
  | .ReadBeforeFetch => ∀ at_ step, steps[at_]? = some step → RunsTests step → Before (· = .Fetch) steps at_
  | .NoRead => TraceStep.Read ∈ steps

/-- What a job has to pass to the action. Others than the project operate the runners of GitHub, so a job
there passes nothing, and elsewhere the bucket asks for the address and the two read-only keys. -/
def due : TraceRunner → CallSecrets
  | .GitHub => .Nothing
  | .Routed => .ReadOnly

/-- The one call that a job may make: it passes what is due, under the condition of the step that reads the
traces, and has no other key. -/
def reviewedCall (runner : TraceRunner) : FetchCall :=
  { secrets := due runner, other_condition := false, unknown_key := false }

/-- One rule of the workflows, by the fault that breaking it gives. -/
def WiringKeeps (wiring : FetchWiring) : FetchWiringFault → Prop
  | .WriteKey => wiring.names_write_key = false
  | .OtherUser => wiring.other_user = false
  | .OptionalSecrets => wiring.optional_secrets = true
  | .PassedSecrets => wiring.passed_secrets = true

/-- The order in which the broken rules of the action are reported. -/
def actionRank : FetchActionFault → Nat
  | .Inputs => 0
  | .Credentials => 1
  | .Mask => 2
  | .Steps => 3
  | .UnsafeStep => 4

/-- The order in which the broken rules of a job are reported. -/
def traceRank : TraceJobFault → Nat
  | .ChangedFetch => 0
  | .ReadBeforeFetch => 1
  | .NoRead => 2

/-- The order in which the broken rules of the two workflows are reported. -/
def wiringRank : FetchWiringFault → Nat
  | .WriteKey => 0
  | .OtherUser => 1
  | .OptionalSecrets => 2
  | .PassedSecrets => 3

/-! ### A scan that remembers whether it has seen a step -/

/-- `Q` holds only behind a step with `P`, when `seen` says whether one came before the list. -/
private def Guarded {α : Type} (P Q : α → Prop) (seen : Prop) : List α → Prop
  | [] => True
  | step :: rest => (Q step → seen) ∧ Guarded P Q (seen ∨ P step) rest

private theorem before_cons {α : Type} (P : α → Prop) (head : α) (rest : List α) (at_ : Nat) :
    Before P (head :: rest) (at_ + 1) ↔ P head ∨ Before P rest at_ := by
  constructor
  · rintro ⟨before, found, low, here, holds⟩
    cases before with
    | zero => exact .inl (by simp at here; rw [here]; exact holds)
    | succ k => exact .inr ⟨k, found, Nat.lt_of_succ_lt_succ low, by simpa using here, holds⟩
  · rintro (holds | ⟨before, found, low, here, holds⟩)
    · exact ⟨0, head, Nat.succ_pos _, rfl, holds⟩
    · exact ⟨before + 1, found, Nat.succ_lt_succ low, by simpa using here, holds⟩

private theorem guarded_iff {α : Type} (P Q : α → Prop) (steps : List α) : ∀ seen, Guarded P Q seen steps ↔
    ∀ at_ step, steps[at_]? = some step → Q step → seen ∨ Before P steps at_ := by
  induction steps with
  | nil => simp [Guarded]
  | cons head rest hyp =>
    intro seen
    simp only [Guarded, hyp]
    constructor
    · rintro ⟨first, later⟩ at_ step here holds
      cases at_ with
      | zero =>
        have same : head = step := by simpa using here
        subst same
        exact .inl (first holds)
      | succ k =>
        rw [before_cons]
        rcases later k step (by simpa using here) holds with (before | now) | after
        · exact .inl before
        · exact .inr (.inl now)
        · exact .inr (.inr after)
    · intro all
      refine ⟨fun holds => ?_, fun k step there holds => ?_⟩
      · rcases all 0 head rfl holds with before | ⟨_, _, low, _⟩
        · exact before
        · exact absurd low (Nat.not_lt_zero _)
      · have found := all (k + 1) step (by simpa using there) holds
        rw [before_cons] at found
        rcases found with before | now | after
        · exact .inl (.inl before)
        · exact .inl (.inr now)
        · exact .inr after

/-! ### The checks of the action -/

private theorem inputs_decides (step : FetchStep) :
    Decides (reads_only_its_inputs step) (step.reads = needs step.command) := by
  obtain ⟨command, ⟨endpoint, keyId, secretKey, other⟩, _, _, _, _, _⟩ := step
  cases command <;> cases endpoint <;> cases keyId <;> cases secretKey <;> cases other <;>
    simp [Decides, reads_only_its_inputs, reads_no_credential, needs, nothing]

private theorem credentials_scan (steps : Slice FetchStep) (masked : Bool) (index : Std.Usize) :
    credentials_are_masked_loop steps masked index
      ⦃ r => r = true ↔ (∀ step ∈ steps.val.drop index.val, step.reads = needs step.command) ∧
        Guarded Masks UsesSecret (masked = true) (steps.val.drop index.val) ⦄ := by
  unfold credentials_are_masked_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.forall_mem_cons]
    have tail : ∀ next', (do let next ← index + 1#usize; credentials_are_masked_loop steps next' next)
        ⦃ r => r = true ↔ (∀ step ∈ steps.val.drop (index.val + 1), step.reads = needs step.command) ∧
          Guarded Masks UsesSecret (next' = true) (steps.val.drop (index.val + 1)) ⦄ := by
      intro next'
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact credentials_scan steps next' next
    obtain ⟨allowed, same, meaning⟩ := inputs_decides step
    simp only [same, bind_ok]
    cases allowed
    · have broken : ¬ step.reads = needs step.command := fun holds => by simpa using meaning.mpr holds
      simp [WP.spec_ok, broken]
    · have kept := meaning.mp rfl
      clear same meaning here
      obtain ⟨command, reads, masks, conditional, env, ignores, key⟩ := step
      simp only at kept
      subst kept
      cases command <;> cases masked
      case Mask.false => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Mask.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Build.false =>
        simpa [Guarded, Masks, UsesSecret, needs, nothing, reads_no_credential] using tail false
      case Build.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Install.false =>
        simpa [Guarded, Masks, UsesSecret, needs, nothing, reads_no_credential] using tail false
      case Install.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Generate.false =>
        simpa [Guarded, Masks, UsesSecret, needs, nothing, reads_no_credential] using tail false
      case Generate.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Other.false =>
        simpa [Guarded, Masks, UsesSecret, needs, nothing, reads_no_credential] using tail false
      case Other.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
      case Fetch.false =>
        simp [WP.spec_ok, Guarded, UsesSecret, needs, nothing, reads_no_credential]
      case Fetch.true => simpa [Guarded, Masks, UsesSecret, needs] using tail true
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, Guarded, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem forms_decides (masks : MaskForms) : Decides (masks_every_form masks) (masks = everyForm) := by
  obtain ⟨url, authority, host, lower⟩ := masks
  cases url <;> cases authority <;> cases host <;> cases lower <;> simp [Decides, masks_every_form, everyForm]

private theorem masks_scan (steps : Slice FetchStep) (index : Std.Usize) :
    masks_are_complete_loop steps index
      ⦃ r => r = true ↔ ∀ step ∈ steps.val.drop index.val, step.command = .Mask → step.masks = everyForm ⦄ := by
  unfold masks_are_complete_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.forall_mem_cons]
    have tail : (do let next ← index + 1#usize; masks_are_complete_loop steps next)
        ⦃ r => r = true ↔ ∀ step ∈ steps.val.drop (index.val + 1),
          step.command = .Mask → step.masks = everyForm ⦄ := by
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact masks_scan steps next
    obtain ⟨complete, same, meaning⟩ := forms_decides step.masks
    cases command : step.command
    case Mask =>
      simp only [same, bind_ok, ↓reduceIte]
      cases complete
      · have broken : ¬ step.masks = everyForm := fun holds => by simpa using meaning.mpr holds
        simp [WP.spec_ok, broken]
      · simpa [meaning.mp rfl] using tail
    all_goals simpa using tail
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem steps_decides (steps : Slice FetchStep) :
    Decides (reviewed_steps steps) (steps.val.map (·.command) = [.Build, .Mask, .Fetch, .Install, .Generate] ∧
      ∀ step ∈ steps.val, step.other_condition = false) := by
  rcases items : steps.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, _ | ⟨e, _ | ⟨f, rest⟩⟩⟩⟩⟩⟩
  case cons.cons.cons.cons.cons.nil =>
    obtain ⟨commandA, _, _, conditionA, _, _, _⟩ := a
    obtain ⟨commandB, _, _, conditionB, _, _, _⟩ := b
    obtain ⟨commandC, _, _, conditionC, _, _, _⟩ := c
    obtain ⟨commandD, _, _, conditionD, _, _, _⟩ := d
    obtain ⟨commandE, _, _, conditionE, _, _, _⟩ := e
    cases commandA <;> try (simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]; done)
    cases commandB <;> try (simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]; done)
    cases commandC <;> try (simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]; done)
    cases commandD <;> try (simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]; done)
    cases commandE <;> try (simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]; done)
    cases conditionA <;> cases conditionB <;> cases conditionC <;> cases conditionD <;> cases conditionE <;>
      simp [Decides, reviewed_steps, usize_is, Slice.index_usize, items]
  all_goals simp [Decides, reviewed_steps, items]

private theorem unsafe_scan (steps : Slice FetchStep) (index : Std.Usize) :
    has_unsafe_step_loop steps index
      ⦃ r => r = true ↔ ¬ ∀ step ∈ steps.val.drop index.val,
        step.writes_github_env = false ∧ step.ignores_failure = false ∧ step.unknown_key = false ⦄ := by
  unfold has_unsafe_step_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.forall_mem_cons]
    cases step.writes_github_env <;> cases step.ignores_failure <;> cases step.unknown_key
    case false.false.false =>
      simp only [Bool.false_eq_true, ↓reduceIte, and_self, true_and]
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact unsafe_scan steps next
    all_goals simp [WP.spec_ok]
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

/-! ### The checks of a job -/

private theorem changed_scan (steps : Slice TraceStep) (index : Std.Usize) :
    has_changed_fetch_loop steps index
      ⦃ r => r = true ↔ TraceStep.ChangedFetch ∈ steps.val.drop index.val ⦄ := by
  unfold has_changed_fetch_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.mem_cons]
    have tail : (do let next ← index + 1#usize; has_changed_fetch_loop steps next)
        ⦃ r => r = true ↔ TraceStep.ChangedFetch ∈ steps.val.drop (index.val + 1) ⦄ := by
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact changed_scan steps next
    clear here
    cases step
    case ChangedFetch => simp [WP.spec_ok]
    all_goals simpa using tail
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem fetched_scan (steps : Slice TraceStep) (fetched : Bool) (index : Std.Usize) :
    fetches_before_tests_loop steps fetched index
      ⦃ r => r = true ↔ Guarded (· = .Fetch) RunsTests (fetched = true) (steps.val.drop index.val) ⦄ := by
  unfold fetches_before_tests_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here]
    have tail : ∀ next', (do let next ← index + 1#usize; fetches_before_tests_loop steps next' next)
        ⦃ r => r = true ↔ Guarded (· = .Fetch) RunsTests (next' = true) (steps.val.drop (index.val + 1)) ⦄ := by
      intro next'
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact fetched_scan steps next' next
    clear here
    cases step <;> cases fetched
    case Fetch.false => simpa [Guarded, RunsTests, runs_tests] using tail true
    case Read.false => simp [WP.spec_ok, Guarded, RunsTests, runs_tests]
    case Test.false => simp [WP.spec_ok, Guarded, RunsTests, runs_tests]
    case ChangedFetch.false => simpa [Guarded, RunsTests, runs_tests] using tail false
    case Other.false => simpa [Guarded, RunsTests, runs_tests] using tail false
    all_goals simpa [Guarded, RunsTests, runs_tests] using tail true
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, Guarded, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem read_scan (steps : Slice TraceStep) (index : Std.Usize) :
    has_read_loop steps index ⦃ r => r = true ↔ TraceStep.Read ∈ steps.val.drop index.val ⦄ := by
  unfold has_read_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.mem_cons]
    have tail : (do let next ← index + 1#usize; has_read_loop steps next)
        ⦃ r => r = true ↔ TraceStep.Read ∈ steps.val.drop (index.val + 1) ⦄ := by
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact read_scan steps next
    clear here
    cases step
    case Read => simp [WP.spec_ok]
    all_goals simpa using tail
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

/-! ### The action -/

/-- Every action gets an answer, and it means what `Answer` says: no fault when every rule is kept, and
otherwise the first broken one. -/
theorem action_spec (action : FetchAction) :
    ∃ answer, fetch_action_fault action = ok answer ∧ Answer (ActionKeeps action) actionRank answer := by
  obtain ⟨credentials, credentialsEq, credentialsOk⟩ :=
    decides_of_spec (credentials_scan action.steps false 0#usize)
  obtain ⟨masks, masksEq, masksOk⟩ := decides_of_spec (masks_scan action.steps 0#usize)
  obtain ⟨reviewed, reviewedEq, reviewedOk⟩ := steps_decides action.steps
  obtain ⟨risky, riskyEq, riskyOk⟩ := decides_of_spec (unsafe_scan action.steps 0#usize)
  have credentialsEq' : credentials_are_masked action.steps = ok credentials := credentialsEq
  have masksEq' : masks_are_complete action.steps = ok masks := masksEq
  have riskyEq' : has_unsafe_step action.steps = ok risky := riskyEq
  simp only [fetch_action_fault, credentialsEq', masksEq', reviewedEq, riskyEq', bind_ok]
  have rules : ∀ rule, ActionKeeps action rule ↔ (match rule with
      | .Inputs => action.reviewed_inputs | .Credentials => credentials | .Mask => masks
      | .Steps => reviewed | .UnsafeStep => !risky) = true := by
    intro rule
    cases rule
    · exact Iff.rfl
    · rw [credentialsOk, guarded_iff]; simp [ActionKeeps]
    · rw [masksOk]; simp [ActionKeeps]
    · exact reviewedOk.symm
    · cases risky <;> simpa [ActionKeeps] using riskyOk
  cases inputs : action.reviewed_inputs
  · exact ⟨some .Inputs, by simp, by simp [rules, inputs], fun e low => absurd low (Nat.not_lt_zero _)⟩
  cases credentials
  · exact ⟨some .Credentials, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules, inputs]⟩
  cases masks
  · exact ⟨some .Mask, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules, inputs]⟩
  cases reviewed
  · exact ⟨some .Steps, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules, inputs]⟩
  cases risky
  · exact ⟨none, by simp, fun rule => by rw [rules]; cases rule <;> simp [inputs]⟩
  · exact ⟨some .UnsafeStep, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules, inputs]⟩

/-- The answer about an action is the one that `Answer` describes, and no other one. -/
theorem action_iff (action : FetchAction) (answer : Option FetchActionFault) :
    fetch_action_fault action = ok answer ↔ Answer (ActionKeeps action) actionRank answer :=
  iff_of_spec (by intro a b; cases a <;> cases b <;> simp [actionRank]) (action_spec action) answer

/-- An action is accepted exactly when it keeps every rule. -/
theorem action_accepted_iff (action : FetchAction) :
    fetch_action_fault action = ok none ↔ ∀ rule, ActionKeeps action rule :=
  action_iff action none

/-- A run without a secret, such as that of a fork, still fetches: no input is required, and a step without
a condition runs the fetch and reports its failure. -/
theorem fork_still_fetches (action : FetchAction) (accepted : fetch_action_fault action = ok none) :
    action.reviewed_inputs = true ∧ ∃ step ∈ action.steps.val,
      step.command = .Fetch ∧ step.other_condition = false ∧ step.ignores_failure = false := by
  have keeps := (action_accepted_iff action).mp accepted
  have order : _ ∧ _ := keeps .Steps
  have listed : FetchCommand.Fetch ∈ action.steps.val.map (·.command) := by rw [order.1]; simp
  obtain ⟨step, member, command⟩ := List.mem_map.mp listed
  exact ⟨keeps .Inputs, step, member, command, order.2 step member, (keeps .UnsafeStep step member).2.1⟩

/-- Whatever step reads a secret other than to mask it, a step before it has masked every form of the
address, in every run. -/
theorem address_masked_before_use (action : FetchAction) (accepted : fetch_action_fault action = ok none)
    (at_ : Nat) (step : FetchStep) (here : action.steps.val[at_]? = some step) (uses : UsesSecret step) :
    ∃ first mask, first < at_ ∧ action.steps.val[first]? = some mask ∧ mask.command = .Mask ∧
      mask.masks = everyForm ∧ mask.other_condition = false ∧ mask.ignores_failure = false := by
  have keeps := (action_accepted_iff action).mp accepted
  have credentials : _ ∧ _ := keeps .Credentials
  obtain ⟨first, mask, low, there, masks⟩ := credentials.2 at_ step here uses
  have member := List.mem_of_getElem? there
  exact ⟨first, mask, low, there, masks, keeps .Mask mask member masks, (keeps .Steps).2 mask member,
    (keeps .UnsafeStep mask member).2.1⟩

/-- Only the step that runs `xtask itf-cache fetch` gets a key, whichever of the two. -/
theorem keys_reach_only_the_fetch (action : FetchAction) (accepted : fetch_action_fault action = ok none)
    (step : FetchStep) (member : step ∈ action.steps.val)
    (key : step.reads.key_id = true ∨ step.reads.secret_key = true) : step.command = .Fetch := by
  have credentials : _ ∧ _ := (action_accepted_iff action).mp accepted .Credentials
  rw [credentials.1 step member] at key
  cases command : step.command <;> simp_all [needs, nothing]

/-- A step that reads anything but the three inputs, such as a write key or a token, is never accepted. -/
theorem other_read_rejected (action : FetchAction) (step : FetchStep) (member : step ∈ action.steps.val)
    (other : step.reads.other = true) : fetch_action_fault action ≠ ok none := by
  intro accepted
  have credentials : _ ∧ _ := (action_accepted_iff action).mp accepted .Credentials
  rw [credentials.1 step member] at other
  cases command : step.command <;> simp [command, needs, nothing] at other

/-- A build, an installation, or a run of Quint that could see a secret is never accepted, because it runs
the code of its dependencies. -/
theorem secret_build_rejected (action : FetchAction) (step : FetchStep) (member : step ∈ action.steps.val)
    (foreign : step.command = .Build ∨ step.command = .Install ∨ step.command = .Generate)
    (secret : step.reads ≠ nothing) : fetch_action_fault action ≠ ok none := by
  intro accepted
  have credentials : _ ∧ _ := (action_accepted_iff action).mp accepted .Credentials
  refine secret ?_
  rw [credentials.1 step member]
  rcases foreign with command | command | command <;> rw [command] <;> rfl

/-- The rules can be kept together. -/
theorem action_can_be_accepted : ∃ action, fetch_action_fault action = ok none := by
  let plain (command : FetchCommand) : FetchStep :=
    ⟨command, needs command, everyForm, false, false, false, false⟩
  refine ⟨⟨true, Slice.from [plain .Build, plain .Mask, plain .Fetch, plain .Install, plain .Generate]
    (by scalar_tac)⟩, ?_⟩
  rw [action_accepted_iff]
  intro rule
  cases rule
  case Credentials =>
    refine ⟨by simp [plain], fun at_ step here uses => ?_⟩
    rcases at_ with _ | _ | _ | _ | _ | more
    · have same : plain .Build = step := by simpa using here
      exact absurd rfl (same ▸ uses).1
    · have same : plain .Mask = step := by simpa using here
      exact absurd rfl (same ▸ uses).2
    · exact ⟨1, plain .Mask, by decide, by simp, rfl⟩
    · have same : plain .Install = step := by simpa using here
      exact absurd rfl (same ▸ uses).1
    · have same : plain .Generate = step := by simpa using here
      exact absurd rfl (same ▸ uses).1
    · simp at here
  all_goals simp [ActionKeeps, plain]

/-! ### A job that reads traces -/

/-- Every list of steps gets an answer, and it means what `Answer` says. -/
theorem trace_job_spec (steps : Slice TraceStep) :
    ∃ answer, trace_job_fault steps = ok answer ∧ Answer (TraceKeeps steps.val) traceRank answer := by
  obtain ⟨changed, changedEq, changedOk⟩ := decides_of_spec (changed_scan steps 0#usize)
  obtain ⟨fetched, fetchedEq, fetchedOk⟩ := decides_of_spec (fetched_scan steps false 0#usize)
  obtain ⟨read, readEq, readOk⟩ := decides_of_spec (read_scan steps 0#usize)
  have changedEq' : has_changed_fetch steps = ok changed := changedEq
  have fetchedEq' : fetches_before_tests steps = ok fetched := fetchedEq
  have readEq' : has_read steps = ok read := readEq
  simp only [trace_job_fault, changedEq', fetchedEq', readEq', bind_ok]
  have rules : ∀ rule, TraceKeeps steps.val rule ↔ (match rule with
      | .ChangedFetch => !changed | .ReadBeforeFetch => fetched | .NoRead => read) = true := by
    intro rule
    cases rule
    · cases changed <;> simpa [TraceKeeps] using changedOk
    · rw [fetchedOk, guarded_iff]; simp [TraceKeeps]
    · rw [readOk]; simp [TraceKeeps]
  cases changed
  swap
  · exact ⟨some .ChangedFetch, by simp, by simp [rules], fun e low => absurd low (Nat.not_lt_zero _)⟩
  cases fetched
  · exact ⟨some .ReadBeforeFetch, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules]⟩
  cases read
  · exact ⟨some .NoRead, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | simp [rules]⟩
  · exact ⟨none, by simp, fun rule => by rw [rules]; cases rule <;> rfl⟩

/-- The answer about a job is the one that `Answer` describes, and no other one. -/
theorem trace_job_iff (steps : Slice TraceStep) (answer : Option TraceJobFault) :
    trace_job_fault steps = ok answer ↔ Answer (TraceKeeps steps.val) traceRank answer :=
  iff_of_spec (by intro a b; cases a <;> cases b <;> simp [traceRank]) (trace_job_spec steps) answer

/-- A job is accepted exactly when it keeps every rule. -/
theorem trace_job_accepted_iff (steps : Slice TraceStep) :
    trace_job_fault steps = ok none ↔ ∀ rule, TraceKeeps steps.val rule :=
  trace_job_iff steps none

/-- An accepted job reads traces, and before each of its tests stands a reviewed call of the action. -/
theorem first_test_after_fetch (steps : Slice TraceStep) (accepted : trace_job_fault steps = ok none) :
    (∃ at_ : Nat, steps.val[at_]? = some TraceStep.Read) ∧ ∀ (at_ : Nat) step, steps.val[at_]? = some step → RunsTests step →
      ∃ first < at_, steps.val[first]? = some TraceStep.Fetch := by
  have keeps := (trace_job_accepted_iff steps).mp accepted
  refine ⟨List.mem_iff_getElem?.mp (keeps .NoRead), fun at_ step here runs => ?_⟩
  obtain ⟨first, found, low, there, same⟩ := keeps .ReadBeforeFetch at_ step here runs
  exact ⟨first, low, same ▸ there⟩

/-- A job that never calls the action as reviewed is rejected, whatever else it does. -/
theorem job_without_fetch_rejected (steps : Slice TraceStep) (never : TraceStep.Fetch ∉ steps.val) :
    trace_job_fault steps ≠ ok none := by
  intro accepted
  obtain ⟨⟨at_, here⟩, before⟩ := first_test_after_fetch steps accepted
  obtain ⟨first, _, there⟩ := before at_ .Read here (.inl rfl)
  exact never (List.mem_of_getElem? there)

/-- A call with another secret, a condition, or an ignored failure is rejected beside any other call. -/
theorem changed_call_rejected (steps : Slice TraceStep) (changed : TraceStep.ChangedFetch ∈ steps.val) :
    trace_job_fault steps = ok (some .ChangedFetch) :=
  (trace_job_iff steps (some .ChangedFetch)).mpr
    ⟨fun keeps => keeps changed, fun _ low => absurd low (Nat.not_lt_zero _)⟩

/-- The rules can be kept together. -/
theorem trace_job_can_be_accepted : ∃ steps, trace_job_fault steps = ok none := by
  refine ⟨Slice.from [.Other, .Fetch, .Read, .Test] (by scalar_tac), ?_⟩
  rw [trace_job_accepted_iff]
  intro rule
  cases rule
  case ReadBeforeFetch =>
    intro at_ step here runs
    rcases at_ with _ | _ | more
    · have same : TraceStep.Other = step := by simpa using here
      subst same
      simp [RunsTests] at runs
    · have same : TraceStep.Fetch = step := by simpa using here
      subst same
      simp [RunsTests] at runs
    · exact ⟨1, .Fetch, by simp, by simp, rfl⟩
  all_goals simp [TraceKeeps]

/-! ### The call of the action -/

/-- Every call on every runner is the reviewed one or a changed one, and a changed one is never taken for a
fetch. -/
theorem call_spec (runner : TraceRunner) (call : FetchCall) :
    (call = reviewedCall runner ∧ fetch_call_step runner call = ok .Fetch) ∨
      (call ≠ reviewedCall runner ∧ fetch_call_step runner call = ok .ChangedFetch) := by
  obtain ⟨secrets, condition, key⟩ := call
  cases runner <;> cases secrets <;> cases condition <;> cases key <;>
    simp [fetch_call_step, reviewedCall, due]

/-- A call counts as a fetch exactly when it is the reviewed one for the runner. -/
theorem call_fetches_iff (runner : TraceRunner) (call : FetchCall) :
    fetch_call_step runner call = ok .Fetch ↔ call = reviewedCall runner := by
  rcases call_spec runner call with ⟨same, answer⟩ | ⟨other, answer⟩
  · exact ⟨fun _ => same, fun _ => answer⟩
  · rw [answer]
    exact ⟨fun fetches => by simp at fetches, fun same => absurd same other⟩

/-- A call that passes any secret on a runner of GitHub is a changed one. -/
theorem secret_on_github_is_changed (call : FetchCall) (secret : call.secrets ≠ .Nothing) :
    fetch_call_step .GitHub call = ok .ChangedFetch := by
  rcases call_spec .GitHub call with ⟨same, _⟩ | ⟨_, answer⟩
  · exact absurd (by rw [same]; rfl) secret
  · exact answer

/-- A job on a runner of GitHub that passes a secret to the action is rejected, whatever else it does and
however many reviewed calls stand beside that one. -/
theorem job_with_secret_on_github_rejected (steps : Slice TraceStep) (call : FetchCall) (step : TraceStep)
    (secret : call.secrets ≠ .Nothing) (made : fetch_call_step .GitHub call = ok step)
    (member : step ∈ steps.val) : trace_job_fault steps = ok (some .ChangedFetch) := by
  have same : TraceStep.ChangedFetch = step := by
    simpa [secret_on_github_is_changed call secret] using made
  exact changed_call_rejected steps (same ▸ member)

/-- On each kind of runner there is a call that is accepted. -/
theorem call_can_be_reviewed (runner : TraceRunner) : ∃ call, fetch_call_step runner call = ok .Fetch :=
  ⟨reviewedCall runner, (call_fetches_iff runner _).mpr rfl⟩

/-! ### The secrets in the workflows -/

/-- Every combination of facts gets an answer, and it means what `Answer` says. -/
theorem wiring_spec (wiring : FetchWiring) :
    ∃ answer, fetch_wiring_fault wiring = ok answer ∧ Answer (WiringKeeps wiring) wiringRank answer := by
  obtain ⟨writeKey, otherUser, optional, passed⟩ := wiring
  cases writeKey <;> cases otherUser <;> cases optional <;> cases passed <;>
    refine ⟨_, rfl, ?_⟩ <;> simp only [Answer] <;>
    first
      | (intro rule; cases rule <;> simp [WiringKeeps])
      | (refine ⟨by simp [WiringKeeps], fun earlier low => ?_⟩
         cases earlier <;> simp_all [WiringKeeps, wiringRank])

/-- The answer about the workflows is the one that `Answer` describes, and no other one. -/
theorem wiring_iff (wiring : FetchWiring) (answer : Option FetchWiringFault) :
    fetch_wiring_fault wiring = ok answer ↔ Answer (WiringKeeps wiring) wiringRank answer :=
  iff_of_spec (by intro a b; cases a <;> cases b <;> simp [wiringRank]) (wiring_spec wiring) answer

/-- The workflows are accepted exactly when they name no write key, give the bucket to no other job,
keep the secrets optional, and pass them. -/
theorem wiring_accepted_iff (wiring : FetchWiring) :
    fetch_wiring_fault wiring = ok none ↔ wiring.names_write_key = false ∧ wiring.other_user = false ∧
      wiring.optional_secrets = true ∧ wiring.passed_secrets = true := by
  rw [wiring_iff]
  constructor
  · intro all
    exact ⟨all .WriteKey, all .OtherUser, all .OptionalSecrets, all .PassedSecrets⟩
  · rintro ⟨writeKey, otherUser, optional, passed⟩ rule
    cases rule <;> assumption

/-- A write key is reported before anything else. -/
theorem write_key_rejected (wiring : FetchWiring) (named : wiring.names_write_key = true) :
    fetch_wiring_fault wiring = ok (some .WriteKey) :=
  (wiring_iff wiring (some .WriteKey)).mpr
    ⟨by simp [WiringKeeps, named], fun _ low => absurd low (Nat.not_lt_zero _)⟩

/-- The rules can be kept together. -/
theorem wiring_can_be_accepted : ∃ wiring, fetch_wiring_fault wiring = ok none :=
  ⟨⟨false, false, true, true⟩, by rw [wiring_accepted_iff]; simp⟩

end workflows_domain.ItfCacheFetch
