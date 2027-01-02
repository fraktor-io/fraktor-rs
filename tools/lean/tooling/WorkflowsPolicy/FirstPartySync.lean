-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs
import WorkflowsPolicy.ItfCachePublish

/-! Releases of first-party crates (`sync-first-party-crates.yml`).

The theorems about the request, the branch, and the next step translate
`tools/xtask/specs/boundary/first_party_sync_boundary.qnt`, whose invariant is `contractHolds`:

- `request_spec` and `request_accepted_iff`: `namesTheFirstFault` and `isAccepted`, of the action `reject`.
- `one_run_is_enough`: `reachesTheGoal`, of the action `release`.
- `repeated_event_does_nothing`: `failsWithoutChange` and `repeatedEventTest`, two `release` in a row.
- `nothing_without_need`: `neverLowers`, of `release` for a version that `main` has.
- `classify_branch_iff`: `covers` and `isReplaceable`. `carries_request` is the first rule, and the rest of
  `BranchFacts` is the second one: `reviewed` is a newest commit that is not the one of the command.
- `push_drops_nothing` and `reviewed_branch_stays`: `keepsReviewedWork` and `keepsEarlierCrates`, of `release`
  after `amend`, `takeBack`, or a `release` for other crates.
- `refuses_iff` and `stops_only_for_work`: `stopsOnlyForWork`, of the same steps.
- `no_second_pull_request`: `isSingle`.

The theorems about the workflow have no source in that model, on purpose. They are about the text of one file,
which has no states and no steps in time. Their statements come from what the file owes to others: no step can
use a credential that it does not need, and no value of a request becomes shell code. How `xtask` reads the
YAML is tested with weakened workflows in `tools/xtask/xtask/tests/workflows/first_party_sync.rs`.

All theorems range over every combination of facts and over steps of any number, with no hypothesis about the
workflow. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.FirstPartySync

open first_party_sync ItfCachePublish

/-! ### The request -/

/-- What a request has to keep to. -/
def RequestKeeps (request : RequestFacts) : RequestFault → Prop
  | .Source => request.known_source = true
  | .Version => request.valid_version = true
  | .NoCrate => request.names_a_crate = true
  | .ForeignCrate => request.names_a_foreign = false

/-- The order in which the broken rules of a request are reported. -/
def requestRank : RequestFault → Nat
  | .Source => 0
  | .Version => 1
  | .NoCrate => 2
  | .ForeignCrate => 3

/-- Every request gets an answer: no fault when it keeps every rule, and otherwise the first broken one. -/
theorem request_spec (request : RequestFacts) :
    ∃ answer, request_fault request = ok answer ∧ Answer (RequestKeeps request) requestRank answer := by
  obtain ⟨source, version, some_, foreign⟩ := request
  cases source <;> cases version <;> cases some_ <;> cases foreign <;> refine ⟨_, rfl, ?_⟩ <;>
    simp only [Answer] <;>
    first
      | (intro rule; cases rule <;> simp [RequestKeeps])
      | (refine ⟨by simp [RequestKeeps], fun earlier low => ?_⟩
         cases earlier <;> simp_all [RequestKeeps, requestRank])

/-- A request is taken exactly when a followed repository names a valid version and only crates of its own,
at least one. -/
theorem request_accepted_iff (request : RequestFacts) :
    request_fault request = ok none ↔
      request.known_source = true ∧ request.valid_version = true ∧ request.names_a_crate = true ∧
        request.names_a_foreign = false := by
  rw [iff_of_spec (by intro a b; cases a <;> cases b <;> simp [requestRank]) (request_spec request) none]
  constructor
  · intro all
    exact ⟨all .Source, all .Version, all .NoCrate, all .ForeignCrate⟩
  · rintro ⟨source, version, some_, foreign⟩ rule
    cases rule <;> assumption

/-! ### The branch -/

/-- The newest commit of the branch is the one that the command makes, so nobody has amended the branch. -/
def OwnCommit (branch : BranchFacts) : Prop :=
  branch.own_author = true ∧ branch.own_committer = true ∧ branch.own_subject = true ∧ branch.parents.val = 1 ∧
    branch.only_managed_files = true

/-- A push takes nothing from the branch: neither the commit of a reviewer nor a crate of an earlier event. -/
def Replaceable (branch : BranchFacts) : Prop := OwnCommit branch ∧ branch.preserves_existing_bumps = true

/-- What each answer says about the branch. -/
def StandsFor (branch : Option BranchFacts) : SyncBranch → Prop
  | .Absent => branch = none
  | .Synced => ∃ facts, branch = some facts ∧ facts.carries_request = true
  | .Behind => ∃ facts, branch = some facts ∧ facts.carries_request = false ∧ Replaceable facts
  | .BehindWithWork => ∃ facts, branch = some facts ∧ facts.carries_request = false ∧ ¬ Replaceable facts

/-- Every branch gets one answer, and that is the one that fits it, for any number of parents. -/
theorem classify_branch_iff (branch : Option BranchFacts) (answer : SyncBranch) :
    classify_branch branch = ok answer ↔ StandsFor branch answer := by
  cases branch with
  | none => cases answer <;> simp [classify_branch, StandsFor]
  | some facts =>
    obtain ⟨carries, author, committer, subject, parents, files, bumps⟩ := facts
    by_cases single : parents = 1#usize
    · subst single
      cases carries <;> cases author <;> cases committer <;> cases subject <;> cases files <;> cases bumps <;>
        cases answer <;> simp [classify_branch, StandsFor, Replaceable, OwnCommit]
    · have other : parents.val ≠ 1 := fun same => single (by scalar_tac)
      cases carries <;> cases author <;> cases committer <;> cases subject <;> cases files <;> cases bumps <;>
        cases answer <;> simp [classify_branch, StandsFor, Replaceable, OwnCommit, single, other]

/-! ### What is left to do -/

/-- GitHub after a step: what the branch has, and whether a pull request is open. -/
def after : NextStep → SyncBranch × Bool → SyncBranch × Bool
  | .Nothing, before => before
  | .Refuse, before => before
  | .OpenPullRequest, before => (before.1, true)
  | .PushBranch, before => (.Synced, before.2)
  | .PushAndOpen, _ => (.Synced, true)

/-- The step writes to the branch. -/
def Pushes (todo : NextStep) : Prop := todo = .PushBranch ∨ todo = .PushAndOpen

/-- The step opens a pull request. -/
def Opens (todo : NextStep) : Prop := todo = .OpenPullRequest ∨ todo = .PushAndOpen

/-- Whatever GitHub has, one run leaves an open pull request whose branch has the versions that `main` lacks.
Only a branch that lacks a version and has work that a push would drop stays as it is. -/
theorem one_run_is_enough (branch : SyncBranch) (isOpen : Bool) :
    ∃ todo, next_step true branch isOpen = ok todo ∧
      after todo (branch, isOpen) = match branch with
        | .BehindWithWork => (branch, isOpen)
        | _ => (.Synced, true) := by
  cases branch <;> cases isOpen <;> exact ⟨_, rfl, rfl⟩

/-- A repeated event changes nothing, whatever the first one found, and it fails only when the first one did. -/
theorem repeated_event_does_nothing (needed : Bool) (branch : SyncBranch) (isOpen : Bool) (todo : NextStep)
    (first : next_step needed branch isOpen = ok todo) :
    next_step needed (after todo (branch, isOpen)).1 (after todo (branch, isOpen)).2 = ok (match todo with
      | .Refuse => .Refuse
      | _ => .Nothing) := by
  cases needed <;> cases branch <;> cases isOpen <;> simp [next_step] at first <;> subst first <;> rfl

/-- Nothing happens when `main` has the versions already. -/
theorem nothing_without_need (branch : SyncBranch) (isOpen : Bool) :
    next_step false branch isOpen = ok .Nothing := rfl

/-- A branch that has the versions or work that a push would drop is never pushed, so the work stays. -/
theorem reviewed_branch_stays (needed : Bool) (branch : SyncBranch) (isOpen : Bool) (todo : NextStep)
    (kept : branch = .Synced ∨ branch = .BehindWithWork)
    (decided : next_step needed branch isOpen = ok todo) : ¬ Pushes todo := by
  rcases kept with rfl | rfl <;> cases needed <;> cases isOpen <;> simp [next_step] at decided <;>
    subst decided <;> simp [Pushes]

/-- A run fails exactly when `main` and the branch lack a version and a push would drop work. -/
theorem stops_only_for_work (needed : Bool) (branch : SyncBranch) (isOpen : Bool) :
    next_step needed branch isOpen = ok .Refuse ↔ needed = true ∧ branch = .BehindWithWork := by
  cases needed <;> cases branch <;> cases isOpen <;> simp [next_step]

/-- A run pushes only where no branch is, or where the newest commit is its own and no crate gets lower. -/
theorem push_drops_nothing (needed : Bool) (branch : Option BranchFacts) (kind : SyncBranch) (isOpen : Bool)
    (todo : NextStep) (classified : classify_branch branch = ok kind)
    (decided : next_step needed kind isOpen = ok todo) (pushes : Pushes todo) :
    ∀ facts, branch = some facts → Replaceable facts := by
  have fits := (classify_branch_iff branch kind).mp classified
  rintro facts rfl
  cases kind with
  | Absent => simp [StandsFor] at fits
  | Behind =>
    obtain ⟨_, same, _, replaceable⟩ := fits
    cases same
    exact replaceable
  | Synced => exact absurd pushes (reviewed_branch_stays needed _ isOpen todo (.inl rfl) decided)
  | BehindWithWork => exact absurd pushes (reviewed_branch_stays needed _ isOpen todo (.inr rfl) decided)

/-- A run fails exactly when `main` lacks a version, the branch lacks it too, and a push would take a commit or a
crate from the branch. -/
theorem refuses_iff (needed : Bool) (branch : Option BranchFacts) (isOpen : Bool) :
    (do let kind ← classify_branch branch; next_step needed kind isOpen) = ok .Refuse ↔
      needed = true ∧ ∃ facts, branch = some facts ∧ facts.carries_request = false ∧ ¬ Replaceable facts := by
  have answered : ∃ kind, classify_branch branch = ok kind := by
    cases branch with
    | none => exact ⟨.Absent, (classify_branch_iff _ _).mpr rfl⟩
    | some facts =>
      cases carries : facts.carries_request with
      | true => exact ⟨.Synced, (classify_branch_iff _ _).mpr ⟨facts, rfl, carries⟩⟩
      | false =>
        by_cases replaceable : Replaceable facts
        · exact ⟨.Behind, (classify_branch_iff _ _).mpr ⟨facts, rfl, carries, replaceable⟩⟩
        · exact ⟨.BehindWithWork, (classify_branch_iff _ _).mpr ⟨facts, rfl, carries, replaceable⟩⟩
  obtain ⟨kind, classified⟩ := answered
  have work := classify_branch_iff branch .BehindWithWork
  rw [classified, bind_ok, stops_only_for_work]
  rw [classified] at work
  simp only [ok.injEq, StandsFor] at work
  exact and_congr_right fun _ => work

/-- No second pull request is opened beside an open one. -/
theorem no_second_pull_request (needed : Bool) (branch : SyncBranch) (todo : NextStep)
    (decided : next_step needed branch true = ok todo) : ¬ Opens todo := by
  cases needed <;> cases branch <;> simp [next_step] at decided <;> subst decided <;> simp [Opens]

/-! ### The workflow -/

/-- The steps in their order: the request is judged before a credential exists, and no step follows the one
that uses it. -/
def reviewedOrder : List StepRole :=
  [.CheckConfiguration, .Checkout, .InstallRust, .BuildXtask, .Prepare, .MintToken, .Propose]

/-- What one step at `place` has to keep to. The first two rules are not about steps. -/
def StepKeeps (step : SyncStep) (place : Nat) : SyncFault → Prop
  | .Workflow => True
  | .Job => True
  | .Steps => reviewedOrder[place]? = some step.role
  | .ExpansionInScript => step.expands_in_script = false
  | .RequestOutsideItsSteps => step.reads_request = true → step.role = .Prepare ∨ step.role = .Propose
  | .SecretOutsideMint => step.reads_secret = true → step.role = .MintToken
  | .TokenOutsidePropose => step.reads_token = true → step.role = .Propose
  | .IgnoredFailure => step.ignores_failure = false
  | .Condition => step.reviewed_condition = true

/-- What the workflow has to keep to. -/
def Keeps (frame : SyncFrame) (steps : List SyncStep) : SyncFault → Prop
  | .Workflow => frame.reviewed_triggers = true ∧ frame.no_permissions = true ∧ frame.reviewed_group = true ∧
      frame.unknown_key = false
  | .Job => frame.only_job = true ∧ frame.guarded = true ∧ frame.hosted = true ∧ frame.reads_contents = true
  | .Steps => steps.map (·.role) = reviewedOrder
  | rule => ∀ step ∈ steps, StepKeeps step 0 rule

/-- Only the rule about the order depends on the place. -/
private theorem keeps_anywhere (step : SyncStep) (rule : SyncFault) (other : rule ≠ .Steps) (a b : Nat) :
    StepKeeps step a rule ↔ StepKeeps step b rule := by
  cases rule <;> simp_all [StepKeeps]

private theorem stands_decides (role : StepRole) (index : Std.Usize) :
    Decides (stands_at role index) (reviewedOrder[index.val]? = some role) := by
  by_cases inside : index.val < 7
  · obtain at_ | at_ | at_ | at_ | at_ | at_ | at_ : index.val = 0 ∨ index.val = 1 ∨ index.val = 2 ∨
        index.val = 3 ∨ index.val = 4 ∨ index.val = 5 ∨ index.val = 6 := by scalar_tac
    all_goals
      cases role <;> simp [Decides, stands_at, reviewedOrder, at_, usize_is]
  · have outside : reviewedOrder[index.val]? = none := by simp [reviewedOrder]; scalar_tac
    rw [outside]
    cases role <;> simp [Decides, stands_at, usize_is] <;> scalar_tac

/-- Each step gets an answer. `none` means that it keeps every rule, and a fault names one that it breaks. -/
private theorem step_spec (step : SyncStep) (index : Std.Usize) :
    ∃ answer, step_fault step index = ok answer ∧ match answer with
      | none => ∀ rule, StepKeeps step index.val rule
      | some fault => ¬ StepKeeps step index.val fault := by
  obtain ⟨stands, standsEq, standsOk⟩ := stands_decides step.role index
  obtain ⟨role, request, secret, token, expands, ignores, condition⟩ := step
  simp only at standsEq standsOk
  have order : StepKeeps ⟨role, request, secret, token, expands, ignores, condition⟩ index.val .Steps ↔
      stands = true := standsOk.symm
  cases expands
  swap
  · exact ⟨some .ExpansionInScript, by simp [step_fault], by simp [StepKeeps]⟩
  cases ignores
  swap
  · cases role <;> cases request <;> cases secret <;> cases token <;>
      simp only [step_fault, may_read_request, may_read_secret, may_read_token, bind_ok, ↓reduceIte,
        Bool.false_eq_true] <;>
      exact ⟨_, rfl, by simp [StepKeeps]⟩
  cases condition
  · cases role <;> cases request <;> cases secret <;> cases token <;>
      simp only [step_fault, may_read_request, may_read_secret, may_read_token, bind_ok, ↓reduceIte,
        Bool.false_eq_true] <;>
      exact ⟨_, rfl, by simp [StepKeeps]⟩
  cases role <;> cases request <;> cases secret <;> cases token <;>
    simp only [step_fault, may_read_request, may_read_secret, may_read_token, standsEq, bind_ok, ↓reduceIte,
      Bool.false_eq_true] <;>
    first
      | exact ⟨_, rfl, by simp [StepKeeps]⟩
      | (cases stands
         · exact ⟨_, rfl, fun kept => by simpa using order.mp kept⟩
         · refine ⟨_, rfl, fun rule => ?_⟩
           cases rule <;> first | exact order.mpr rfl | simp [StepKeeps])

/-- What an answer about the steps from `place` on means. -/
private def TailAnswer (steps : List SyncStep) (place : Nat) : Option SyncFault → Prop
  | none => steps.length = 7 ∧
      ∀ at_ step, place ≤ at_ → steps[at_]? = some step → ∀ rule, StepKeeps step at_ rule
  | some fault => (∃ at_ step, steps[at_]? = some step ∧ ¬ StepKeeps step at_ fault) ∨
      (fault = .Steps ∧ steps.length ≠ 7)

private theorem steps_scan (steps : Slice SyncStep) (index : Std.Usize) :
    steps_fault_loop steps index ⦃ answer => TailAnswer steps.val index.val answer ⦄ := by
  unfold steps_fault_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    step as ⟨here, hereEq⟩
    have found : steps.val[index.val]? = some here := by rw [hereEq]; simp [inBounds]
    obtain ⟨answer, answerEq, meaning⟩ := step_spec here index
    rw [answerEq]
    cases answer with
    | some fault =>
      simp only [bind_ok, Option.isSome, ↓reduceIte, WP.spec_ok]
      exact Or.inl ⟨index.val, here, found, meaning⟩
    | none =>
      simp only [bind_ok, Option.isSome, Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, nextEq⟩
      refine WP.spec_mono (steps_scan steps next) ?_
      intro rest tail
      cases rest with
      | some fault => exact tail
      | none =>
        refine ⟨tail.1, fun at_ step low given rule => ?_⟩
        rcases Nat.lt_or_ge index.val at_ with later | same
        · exact tail.2 at_ step (by scalar_tac) given rule
        · have equal : at_ = index.val := by scalar_tac
          subst equal
          rw [found] at given
          cases given
          exact meaning rule
  · simp only [STEPS]
    split
    · simp only [WP.spec_ok]
      refine ⟨by scalar_tac, fun at_ step low given => ?_⟩
      have := (List.getElem?_eq_some_iff.mp given).1
      scalar_tac
    · simp only [WP.spec_ok]
      exact Or.inr ⟨rfl, by scalar_tac⟩
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem steps_accepted {frame : SyncFrame} {steps : List SyncStep} (length : steps.length = 7)
    (all : ∀ at_ step, steps[at_]? = some step → ∀ rule, StepKeeps step at_ rule)
    (rule : SyncFault) (aboutSteps : rule ≠ .Workflow ∧ rule ≠ .Job) : Keeps frame steps rule := by
  by_cases order : rule = .Steps
  · subst order
    refine List.ext_getElem? fun at_ => ?_
    cases given : steps[at_]? with
    | some step => simpa [given] using (all at_ step given .Steps).symm
    | none =>
      have outside := List.getElem?_eq_none_iff.mp given
      have : reviewedOrder[at_]? = none := by simp [reviewedOrder]; scalar_tac
      simp [given, this]
  · have each : ∀ step ∈ steps, StepKeeps step 0 rule := by
      intro step member
      obtain ⟨at_, given⟩ := List.mem_iff_getElem?.mp member
      exact (keeps_anywhere step rule order at_ 0).mp (all at_ step given rule)
    cases rule <;> first | exact each | simp_all

private theorem broken_step {frame : SyncFrame} {steps : List SyncStep} {at_ : Nat} {step : SyncStep}
    {fault : SyncFault} (given : steps[at_]? = some step) (broken : ¬ StepKeeps step at_ fault) :
    ¬ Keeps frame steps fault := by
  intro kept
  by_cases order : fault = .Steps
  · subst order
    apply broken
    have same : (steps.map (·.role))[at_]? = reviewedOrder[at_]? := by rw [show steps.map (·.role) = _ from kept]
    simpa [StepKeeps, given] using same.symm
  · apply broken
    rw [keeps_anywhere step fault order at_ 0]
    have member : step ∈ steps := List.mem_iff_getElem?.mpr ⟨at_, given⟩
    cases fault <;> first | exact trivial | exact absurd rfl order | exact kept step member

/-- Every workflow gets an answer. `none` means that it keeps every rule, and a fault names one that it
breaks. -/
theorem workflow_spec (frame : SyncFrame) (steps : Slice SyncStep) :
    ∃ answer, sync_workflow_fault frame steps = ok answer ∧ match answer with
      | none => ∀ rule, Keeps frame steps.val rule
      | some fault => ¬ Keeps frame steps.val fault := by
  have scan := steps_scan steps 0#usize
  obtain ⟨triggers, permissions, group, single, guarded, hosted, contents, key⟩ := frame
  have tail : ∃ answer, steps_fault_loop steps 0#usize = ok answer ∧ TailAnswer steps.val 0 answer := by
    cases run : steps_fault_loop steps 0#usize with
    | ret answer => exact ⟨answer, rfl, by rw [run] at scan; exact (WP.spec_ok answer).mp scan⟩
    | vis e k => rw [run] at scan; exact False.elim ((WP.spec_vis e k).mp scan)
    | div => rw [run] at scan; exact False.elim (WP.spec_div.mp scan)
  obtain ⟨answer, answerEq, meaning⟩ := tail
  by_cases top : triggers = true ∧ permissions = true ∧ group = true ∧ key = false
  swap
  · refine ⟨some .Workflow, ?_, by simpa [Keeps] using top⟩
    cases triggers <;> cases permissions <;> cases group <;> cases key <;> simp_all [sync_workflow_fault]
  by_cases job : single = true ∧ guarded = true ∧ hosted = true ∧ contents = true
  swap
  · refine ⟨some .Job, ?_, by simpa [Keeps] using job⟩
    obtain ⟨rfl, rfl, rfl, rfl⟩ := top
    cases single <;> cases guarded <;> cases hosted <;> cases contents <;> simp_all [sync_workflow_fault]
  obtain ⟨rfl, rfl, rfl, rfl⟩ := top
  obtain ⟨rfl, rfl, rfl, rfl⟩ := job
  refine ⟨answer, by simp [sync_workflow_fault, steps_fault, answerEq], ?_⟩
  cases answer with
  | none =>
    intro rule
    by_cases first : rule = .Workflow
    · subst first; simp [Keeps]
    by_cases second : rule = .Job
    · subst second; simp [Keeps]
    exact steps_accepted meaning.1 (fun at_ step given => meaning.2 at_ step (Nat.zero_le _) given) rule
      ⟨first, second⟩
  | some fault =>
    rcases meaning with ⟨at_, step, given, broken⟩ | ⟨rfl, other⟩
    · exact broken_step given broken
    · intro kept
      apply other
      have := congrArg List.length (show steps.val.map (·.role) = reviewedOrder from kept)
      simpa [reviewedOrder] using this

/-- The workflow is accepted exactly when it keeps every rule. -/
theorem workflow_accepted_iff (frame : SyncFrame) (steps : Slice SyncStep) :
    sync_workflow_fault frame steps = ok none ↔ ∀ rule, Keeps frame steps.val rule := by
  obtain ⟨answer, answerEq, meaning⟩ := workflow_spec frame steps
  rw [answerEq]
  cases answer with
  | none => simpa using meaning
  | some fault => exact ⟨fun impossible => by simp at impossible, fun all => absurd (all fault) meaning⟩

/-- In an accepted workflow the private key is read at one place alone, after `xtask` was built and the
request was judged. The token is read by the last step alone, and the request by the two steps that judge
it. -/
theorem credentials_come_last (frame : SyncFrame) (steps : Slice SyncStep)
    (accepted : sync_workflow_fault frame steps = ok none) (at_ : Nat) (step : SyncStep)
    (given : steps.val[at_]? = some step) :
    (step.reads_secret = true → at_ = 5) ∧ (step.reads_token = true → at_ = 6) ∧
      (step.reads_request = true → at_ = 4 ∨ at_ = 6) := by
  have keeps := (workflow_accepted_iff frame steps).mp accepted
  have order : reviewedOrder[at_]? = some step.role := by
    rw [← show steps.val.map (·.role) = reviewedOrder from keeps .Steps]; simp [given]
  have member : step ∈ steps.val := List.mem_iff_getElem?.mpr ⟨at_, given⟩
  have secret := keeps .SecretOutsideMint step member
  have token := keeps .TokenOutsidePropose step member
  have request := keeps .RequestOutsideItsSteps step member
  have inside : at_ < 7 := by
    have := (List.getElem?_eq_some_iff.mp order).1
    simpa [reviewedOrder] using this
  simp only [StepKeeps] at secret token request
  obtain rfl | rfl | rfl | rfl | rfl | rfl | rfl : at_ = 0 ∨ at_ = 1 ∨ at_ = 2 ∨ at_ = 3 ∨ at_ = 4 ∨ at_ = 5 ∨
      at_ = 6 := by scalar_tac
  all_goals
    simp only [reviewedOrder, List.getElem?_cons_zero, List.getElem?_cons_succ, Option.some.injEq] at order
    rw [← order] at secret token request
    clear order given accepted keeps
    simp_all

/-- No script of an accepted workflow has an expression in it, so no value of a request is ever shell code. -/
theorem no_expression_in_a_script (frame : SyncFrame) (steps : Slice SyncStep)
    (accepted : sync_workflow_fault frame steps = ok none) (step : SyncStep) (member : step ∈ steps.val) :
    step.expands_in_script = false :=
  (workflow_accepted_iff frame steps).mp accepted .ExpansionInScript step member

/-- The rules can be kept together. -/
theorem workflow_can_be_accepted : ∃ frame steps, sync_workflow_fault frame steps = ok none := by
  let plain (role : StepRole) : SyncStep := ⟨role, false, false, false, false, false, true⟩
  let steps : List SyncStep := [plain .CheckConfiguration, plain .Checkout, plain .InstallRust, plain .BuildXtask,
    { plain .Prepare with reads_request := true }, { plain .MintToken with reads_secret := true },
    { plain .Propose with reads_request := true, reads_token := true }]
  refine ⟨⟨true, true, true, true, true, true, true, false⟩, Slice.from steps (by simp [steps]; scalar_tac), ?_⟩
  rw [workflow_accepted_iff]
  intro rule
  cases rule <;> simp [Keeps, StepKeeps, steps, plain, reviewedOrder]

end workflows_domain.FirstPartySync
