-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

/-! Which job of `itf-cache-publish.yml` may hold which secret and which write permission (#4112).

The workflow has a bucket with write keys, a public release, and public logs. So no job has both a write
key and `contents: write`, the job with the write keys runs its reviewed steps alone and takes the traces
from a job without a secret (#4205), the address is masked before another step gets a secret, an asset is
never replaced, and only a cleanup after an upload deletes old ones. `contract` writes down what each job may
have as data, and the other definitions are propositions about lists of steps of any length. The
theorems range over every job and every combination of facts, with no hypothesis about what a workflow
looks like. They do not speak about the text of the YAML: how `xtask` reads it is tested with weakened
workflows in `tools/xtask/xtask/tests/workflows/itf_cache_publish.rs`. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.ItfCachePublish

open itf_cache_publish

/-! ### What the workflow has to follow -/

/-- What one job may have. -/
structure Contract where
  frame : JobFrame
  secrets : SecretUse
  actions : List PublishAction
  commands : List CacheCommand

private def frameOf (runner : JobRunner) (token : TokenAccess) (needs : JobNeeds)
    (environment mirror : OwnKey) : JobFrame :=
  { guarded := true, runner, token, needs, environment, concurrency := mirror, env := mirror,
    unknown_key := false }

/-- A job without a secret. -/
def noSecret : SecretUse := ⟨false, false, false, false, false, false⟩

/-- The address and the keys that can only read. -/
def readSecrets : SecretUse := ⟨true, true, true, false, false, false⟩

/-- The address and the keys that can write. -/
def writeSecrets : SecretUse := ⟨true, false, false, true, true, false⟩

/-- What the job with the write keys runs, in this order. No step installs a package or runs Quint, and
the archive of the other job is unpacked before a secret is there. -/
def writeKeySteps : List StepText :=
  [.CheckoutTools, .InstallRust, .BuildXtask, .DownloadSnapshot, .UnpackSnapshot, .MaskAddress, .PushSnapshot]

/-- The reviewed contract of each job. -/
def contract : PublishJob → Contract
  | .PublishS3 =>
    ⟨frameOf .Light .ReadContents (.Only .Snapshot) .Reviewed .Absent, writeSecrets,
      [.Checkout, .DownloadArtifact], [.UnpackSnapshot, .PushSnapshot]⟩
  | .Snapshot =>
    ⟨frameOf .Hosted .ReadContents .Nothing .Absent .Absent, noSecret,
      [.Checkout, .FetchFromMirror, .UploadArtifact],
      [.WriteSnapshot]⟩
  | .PublishMirror =>
    ⟨frameOf .Hosted .WriteContents (.Only .Snapshot) .Absent .Reviewed, noSecret, [.DownloadArtifact], []⟩
  | .RoundTripS3 =>
    ⟨frameOf .Light .ReadContents (.Only .PublishS3) .Absent .Absent, readSecrets, [.Checkout],
      [.NegativeControl, .FetchSnapshot, .FetchBlobs]⟩
  | .RoundTripMirror =>
    ⟨frameOf .Hosted .ReadContents (.Only .PublishMirror) .Absent .Absent, noSecret, [.Checkout],
      [.FetchMirror]⟩

/-- A step before `at_` holds a secret. -/
def SecretBefore (steps : List PublishStep) (at_ : Nat) : Prop :=
  ∃ before step, before < at_ ∧ steps[before]? = some step ∧ step.holds_secret = true

/-- The first step with a secret masks the address, and every later one runs only `xtask`. -/
def MaskedFirst (steps : List PublishStep) : Prop :=
  ∀ at_ step, steps[at_]? = some step → step.holds_secret = true →
    (¬ SecretBefore steps at_ → step.masks_address = true) ∧
      (SecretBefore steps at_ → step.runs_xtask = true)

/-- One rule of a job, by the fault that breaking it gives. -/
def JobKeeps (job : PublishJob) (facts : JobFacts) : PublishJobFault → Prop
  | .Frame => facts.frame = (contract job).frame
  | .Secrets => facts.secrets = (contract job).secrets
  | .Actions => facts.actions.val = (contract job).actions
  | .Commands => facts.commands.val = (contract job).commands
  | .MaskOrder => MaskedFirst facts.steps.val
  | .UnsafeStep => ∀ step ∈ facts.steps.val, step.writes_github_env = false ∧ step.ignores_failure = false
  | .Steps => job = .PublishS3 → facts.steps.val.map (·.text) = writeKeySteps

/-- `step` at `at_` is the only one with this role. -/
def Only (role : MirrorStep → Bool) (steps : List MirrorStep) (at_ : Nat) (step : MirrorStep) : Prop :=
  steps[at_]? = some step ∧ role step = true ∧
    ∀ other found, steps[other]? = some found → role found = true → other = at_

/-- One rule of `publish-mirror`, by the fault that breaking it gives. -/
def MirrorKeeps (steps : List MirrorStep) : MirrorFault → Prop
  | .ForbiddenCommand => ∀ step ∈ steps, step.replaces_asset = false ∧ step.runs_repository_code = false
  | .Prerelease => ∃ at_ step, Only (·.creates_release) steps at_ step ∧ step.prerelease = true
  | .Generations => ∃ at_ upload later cleanup, Only (·.uploads) steps at_ upload ∧
      Only (·.cleans_up) steps later cleanup ∧ at_ < later ∧ upload.reports_upload = true ∧
      cleanup.waits_for_upload = true ∧ ∃ count, cleanup.keeps = some count ∧ count.val = 300

/-- One rule of the workflow outside its jobs, by the fault that breaking it gives. -/
def WorkflowKeeps (workflow : PublishWorkflow) : PublishWorkflowFault → Prop
  | .TopLevel => workflow.reviewed_triggers = true ∧ workflow.read_only = true ∧ workflow.unknown_key = false
  | .Jobs => workflow.missing_job = false ∧ workflow.unknown_job = false

/-- The order in which the broken rules of a job are reported. -/
def jobRank : PublishJobFault → Nat
  | .Frame => 0
  | .Secrets => 1
  | .Actions => 2
  | .Commands => 3
  | .MaskOrder => 4
  | .UnsafeStep => 5
  | .Steps => 6

/-- The order in which the broken rules of `publish-mirror` are reported. -/
def mirrorRank : MirrorFault → Nat
  | .ForbiddenCommand => 0
  | .Prerelease => 1
  | .Generations => 2

/-- The order in which the broken rules of the workflow are reported. -/
def workflowRank : PublishWorkflowFault → Nat
  | .TopLevel => 0
  | .Jobs => 1

/-- What an answer has to mean: no fault when every rule is kept, and otherwise the first broken one. -/
def Answer {Fault : Type} (Keeps : Fault → Prop) (rank : Fault → Nat) : Option Fault → Prop
  | none => ∀ rule, Keeps rule
  | some fault => ¬ Keeps fault ∧ ∀ earlier, rank earlier < rank fault → Keeps earlier

theorem answer_unique {Fault : Type} {Keeps : Fault → Prop} {rank : Fault → Nat}
    (apart : ∀ a b, rank a = rank b → a = b) {a b : Option Fault}
    (ha : Answer Keeps rank a) (hb : Answer Keeps rank b) : a = b := by
  cases a with
  | none =>
    cases b with
    | none => rfl
    | some y => exact absurd (ha y) hb.1
  | some x =>
    cases b with
    | none => exact absurd (hb x) ha.1
    | some y =>
      rcases Nat.lt_trichotomy (rank x) (rank y) with low | same | high
      · exact absurd (hb.2 x low) ha.1
      · rw [apart x y same]
      · exact absurd (ha.2 y high) hb.1

theorem iff_of_spec {Fault : Type} {Keeps : Fault → Prop} {rank : Fault → Nat}
    (apart : ∀ a b, rank a = rank b → a = b) {computed : Result (Option Fault)}
    (spec : ∃ given, computed = ok given ∧ Answer Keeps rank given) (answer : Option Fault) :
    computed = ok answer ↔ Answer Keeps rank answer := by
  obtain ⟨given, same, meaning⟩ := spec
  rw [same]
  constructor
  · intro equal
    rw [← (by simpa using equal : given = answer)]
    exact meaning
  · intro other
    rw [answer_unique apart meaning other]

/-! ### Single checks -/

/-- The check `m` ends, and says whether `P` holds. -/
def Decides (m : Result Bool) (P : Prop) : Prop := ∃ b, m = ok b ∧ (b = true ↔ P)

theorem decides_of_spec {m : Result Bool} {P : Prop} (h : m ⦃ r => r = true ↔ P ⦄) : Decides m P := by
  cases m with
  | ret r => exact ⟨r, rfl, (WP.spec_ok r).mp h⟩
  | vis e k => exact False.elim ((WP.spec_vis e k).mp h)
  | div => exact False.elim (WP.spec_div.mp h)

private theorem decides_and {m n : Result Bool} {P Q : Prop} (hm : Decides m P) (hn : Decides n Q) :
    Decides (do let b ← m; if b then n else ok false) (P ∧ Q) := by
  obtain ⟨b, same, meaning⟩ := hm
  subst same
  cases b
  · exact ⟨false, by simp, by simp [← meaning]⟩
  · obtain ⟨c, sameC, meaningC⟩ := hn
    exact ⟨c, by simp [sameC], by simp [← meaning, meaningC]⟩

private theorem runner_decides (job : PublishJob) (runner : JobRunner) :
    Decides (reviewed_runner job runner) (runner = (contract job).frame.runner) := by
  cases job <;> cases runner <;> simp [Decides, reviewed_runner, contract, frameOf]

private theorem token_decides (job : PublishJob) (token : TokenAccess) :
    Decides (reviewed_token job token) (token = (contract job).frame.token) := by
  cases job <;> cases token <;> simp [Decides, reviewed_token, contract, frameOf]

private theorem needs_decides (job : PublishJob) (needs : JobNeeds) :
    Decides (reviewed_needs job needs) (needs = (contract job).frame.needs) := by
  cases job <;> rcases needs with _ | other | _ <;> try cases other
  all_goals simp [Decides, reviewed_needs, contract, frameOf]

private theorem own_key_decides (owns : Bool) (key : OwnKey) :
    Decides (reviewed_own_key owns key) (key = if owns then .Reviewed else .Absent) := by
  cases owns <;> cases key <;> simp [Decides, reviewed_own_key]

private theorem frame_decides (job : PublishJob) (frame : JobFrame) :
    Decides (reviewed_frame job frame) (frame = (contract job).frame) := by
  obtain ⟨guarded, runner, token, needs, environment, concurrency, env, unknown⟩ := frame
  have keys := fun environment' mirror' =>
    decides_and (runner_decides job runner) (decides_and (token_decides job token)
      (decides_and (needs_decides job needs) (decides_and (own_key_decides environment' environment)
        (decides_and (own_key_decides mirror' concurrency) (own_key_decides mirror' env)))))
  cases guarded
  · exact ⟨false, by cases job <;> simp [reviewed_frame], by cases job <;> simp [contract, frameOf]⟩
  cases unknown
  swap
  · exact ⟨false, by cases job <;> simp [reviewed_frame], by cases job <;> simp [contract, frameOf]⟩
  cases job
  case PublishS3 => simpa [reviewed_frame, contract, frameOf, and_assoc] using keys true false
  case PublishMirror => simpa [reviewed_frame, contract, frameOf, and_assoc] using keys false true
  all_goals simpa [reviewed_frame, contract, frameOf, and_assoc] using keys false false

private theorem secrets_decides (job : PublishJob) (secrets : SecretUse) :
    Decides (reviewed_secrets job secrets) (secrets = (contract job).secrets) := by
  obtain ⟨endpoint, readId, readKey, writeId, writeKey, other⟩ := secrets
  cases job <;> cases endpoint <;> cases readId <;> cases readKey <;> cases writeId <;> cases writeKey <;>
    cases other <;> simp [Decides, reviewed_secrets, contract, noSecret, readSecrets, writeSecrets]

theorem usize_is (x y : Std.Usize) : x = y ↔ x.val = y.val := by
  simp [UScalar.eq_equiv]

private theorem actions_decides (job : PublishJob) (actions : Slice PublishAction) :
    Decides (reviewed_actions job actions) (actions.val = (contract job).actions) := by
  cases job
  case Snapshot =>
    rcases items : actions.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, rest⟩⟩⟩⟩
    case cons.cons.cons.nil =>
      cases a <;> try (simp [Decides, reviewed_actions, contract, usize_is, Slice.index_usize, items]; done)
      cases b <;> try (simp [Decides, reviewed_actions, contract, usize_is, Slice.index_usize, items]; done)
      cases c <;> simp [Decides, reviewed_actions, contract, usize_is, Slice.index_usize, items]
    all_goals simp [Decides, reviewed_actions, contract, items]
  all_goals
    rcases items : actions.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, rest⟩⟩⟩ <;> try cases a
    all_goals try cases b
    all_goals simp [Decides, reviewed_actions, contract, usize_is, Slice.index_usize, items]

private theorem commands_decides (job : PublishJob) (commands : Slice CacheCommand) :
    Decides (reviewed_commands job commands) (commands.val = (contract job).commands) := by
  cases job
  case RoundTripS3 =>
    rcases items : commands.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, rest⟩⟩⟩⟩
    case cons.cons.cons.nil =>
      cases a <;> try (simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, items]; done)
      cases b <;> try (simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, items]; done)
      cases c <;> simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, items]
    all_goals simp [Decides, reviewed_commands, contract, items]
  case PublishS3 =>
    rcases items : commands.val with _ | ⟨a, _ | ⟨b, _ | ⟨c, rest⟩⟩⟩
    case cons.cons.nil =>
      cases a <;> try (simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, items]; done)
      cases b <;> simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, items]
    all_goals simp [Decides, reviewed_commands, contract, items]
  all_goals
    rcases items : commands.val with _ | ⟨a, _ | ⟨b, rest⟩⟩ <;> try cases a
    all_goals
      simp [Decides, reviewed_commands, contract, usize_is, Slice.index_usize, core.slice.Slice.is_empty, items]

private theorem seven {α : Type} (items : List α) (length : items.length = 7) :
    ∃ a b c d e f g, items = [a, b, c, d, e, f, g] := by
  rcases items with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, _ | ⟨e, _ | ⟨f, _ | ⟨g, _ | ⟨h, rest⟩⟩⟩⟩⟩⟩⟩⟩
  case cons.cons.cons.cons.cons.cons.cons.nil => exact ⟨a, b, c, d, e, f, g, rfl⟩
  all_goals simp at length

private theorem steps_decides (job : PublishJob) (steps : Slice PublishStep) :
    Decides (reviewed_steps job steps) (job = .PublishS3 → steps.val.map (·.text) = writeKeySteps) := by
  cases job
  case PublishS3 =>
    by_cases length : steps.val.length = 7
    · obtain ⟨a, b, c, d, e, f, g, items⟩ := seven steps.val length
      have many : Slice.len steps = 7#usize := by rw [usize_is]; simpa using length
      have at0 : Slice.index_usize steps 0#usize = ok a := by simp [Slice.index_usize, items]
      have at1 : Slice.index_usize steps 1#usize = ok b := by simp [Slice.index_usize, items]
      have at2 : Slice.index_usize steps 2#usize = ok c := by simp [Slice.index_usize, items]
      have at3 : Slice.index_usize steps 3#usize = ok d := by simp [Slice.index_usize, items]
      have at4 : Slice.index_usize steps 4#usize = ok e := by simp [Slice.index_usize, items]
      have at5 : Slice.index_usize steps 5#usize = ok f := by simp [Slice.index_usize, items]
      have at6 : Slice.index_usize steps 6#usize = ok g := by simp [Slice.index_usize, items]
      have meaning : (PublishJob.PublishS3 = .PublishS3 → steps.val.map (·.text) = writeKeySteps) ↔
          a.text = .CheckoutTools ∧ b.text = .InstallRust ∧ c.text = .BuildXtask ∧
            d.text = .DownloadSnapshot ∧ e.text = .UnpackSnapshot ∧ f.text = .MaskAddress ∧
            g.text = .PushSnapshot := by simp [items, writeKeySteps]
      rw [meaning]
      simp only [reviewed_steps, many, at0, at1, at2, at3, at4, at5, at6, bind_ok, ↓reduceIte]
      refine decides_and ?_ (decides_and ?_ (decides_and ?_ (decides_and ?_ (decides_and ?_ (decides_and ?_ ?_)))))
      all_goals split <;> simp_all [Decides]
    · refine ⟨false, by simp [reviewed_steps, length], by simp, fun same => ?_⟩
      have := congrArg List.length (same rfl)
      exact absurd (by simpa [writeKeySteps] using this) length
  all_goals exact ⟨true, rfl, by simp⟩

/-! ### Scans over the steps -/

/-- `MaskedFirst` for what is left of the steps, when `masked` says whether a secret came before. -/
private def MaskedFrom (masked : Bool) : List PublishStep → Prop
  | [] => True
  | step :: rest =>
    if step.holds_secret then (if masked then step.runs_xtask else step.masks_address) = true ∧ MaskedFrom true rest
    else MaskedFrom masked rest

private theorem mask_scan (steps : Slice PublishStep) (masked : Bool) (index : Std.Usize) :
    masks_the_address_first_loop steps masked index
      ⦃ r => r = true ↔ MaskedFrom masked (steps.val.drop index.val) ⦄ := by
  unfold masks_the_address_first_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here]
    simp only [MaskedFrom]
    have tail : ∀ next', (do let next ← index + 1#usize; masks_the_address_first_loop steps next' next)
        ⦃ r => r = true ↔ MaskedFrom next' (steps.val.drop (index.val + 1)) ⦄ := by
      intro next'
      step as ⟨next, hnext⟩
      rw [← hnext]
      exact mask_scan steps next' next
    cases step.holds_secret
    · simpa using tail masked
    · have allowed : (if masked = true then ok step.runs_xtask else ok step.masks_address : Result Bool) =
          ok (if masked then step.runs_xtask else step.masks_address) := by cases masked <;> rfl
      simp only [↓reduceIte, allowed, bind_ok]
      cases (if masked then step.runs_xtask else step.masks_address)
      · simp [WP.spec_ok]
      · simpa using tail true
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, MaskedFrom, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem secret_before_cons (step : PublishStep) (rest : List PublishStep) (at_ : Nat) :
    SecretBefore (step :: rest) (at_ + 1) ↔ step.holds_secret = true ∨ SecretBefore rest at_ := by
  constructor
  · rintro ⟨before, found, low, here, holds⟩
    cases before with
    | zero => exact .inl (by simp at here; rw [here]; exact holds)
    | succ k => exact .inr ⟨k, found, Nat.lt_of_succ_lt_succ low, by simpa using here, holds⟩
  · rintro (holds | ⟨before, found, low, here, holds⟩)
    · exact ⟨0, step, Nat.succ_pos _, rfl, holds⟩
    · exact ⟨before + 1, found, Nat.succ_lt_succ low, by simpa using here, holds⟩

private theorem masked_from_iff (steps : List PublishStep) : ∀ masked, MaskedFrom masked steps ↔
    ∀ at_ step, steps[at_]? = some step → step.holds_secret = true →
      (¬ (masked = true ∨ SecretBefore steps at_) → step.masks_address = true) ∧
        ((masked = true ∨ SecretBefore steps at_) → step.runs_xtask = true) := by
  induction steps with
  | nil => simp [MaskedFrom]
  | cons head rest hyp =>
    intro masked
    have nothing : ¬ SecretBefore (head :: rest) 0 := fun ⟨_, _, low, _⟩ => absurd low (Nat.not_lt_zero _)
    constructor
    · intro kept at_ step here holds
      cases at_ with
      | zero =>
        have same : head = step := by simpa using here
        subst same
        cases masked <;> simp_all [MaskedFrom]
      | succ k =>
        have there : rest[k]? = some step := by simpa using here
        rw [secret_before_cons]
        cases secret : head.holds_secret
        · have := (hyp masked).mp (by simpa [MaskedFrom, secret] using kept) k step there holds
          simpa using this
        · have := (hyp true).mp (by simpa [MaskedFrom, secret] using And.right (by simpa [MaskedFrom, secret] using kept)) k step there holds
          simpa using this
    · intro all
      have later : ∀ next, (next = true ↔ masked = true ∨ head.holds_secret = true) → MaskedFrom next rest := by
        intro next meaning
        refine (hyp next).mpr fun k step there holds => ?_
        have := all (k + 1) step (by simpa using there) holds
        rw [secret_before_cons, ← or_assoc, ← meaning] at this
        exact this
      cases secret : head.holds_secret
      · simpa [MaskedFrom, secret] using later masked (by simp [secret])
      · have first := all 0 head rfl secret
        simp only [MaskedFrom, secret, ↓reduceIte]
        refine ⟨?_, later true (by simp [secret])⟩
        cases masked
        · simpa [nothing] using first
        · simpa using first

private theorem masks_decides (steps : Slice PublishStep) :
    Decides (masks_the_address_first steps) (MaskedFirst steps.val) := by
  have scan := decides_of_spec (mask_scan steps false 0#usize)
  have same : MaskedFrom false (steps.val.drop (0#usize : Std.Usize).val) ↔ MaskedFirst steps.val := by
    simpa [MaskedFirst] using masked_from_iff steps.val false
  rwa [same] at scan

private theorem unsafe_scan (steps : Slice PublishStep) (index : Std.Usize) :
    has_unsafe_step_loop steps index
      ⦃ r => r = true ↔ ¬ ∀ step ∈ steps.val.drop index.val,
        step.writes_github_env = false ∧ step.ignores_failure = false ⦄ := by
  unfold has_unsafe_step_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.forall_mem_cons]
    cases step.writes_github_env
    · cases step.ignores_failure
      · simp only [Bool.false_eq_true, ↓reduceIte, and_self, true_and]
        step as ⟨next, hnext⟩
        rw [← hnext]
        exact unsafe_scan steps next
      · simp [WP.spec_ok]
    · simp [WP.spec_ok]
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

private theorem forbidden_scan (steps : Slice MirrorStep) (index : Std.Usize) :
    has_forbidden_command_loop steps index
      ⦃ r => r = true ↔ ¬ ∀ step ∈ steps.val.drop index.val,
        step.replaces_asset = false ∧ step.runs_repository_code = false ⦄ := by
  unfold has_forbidden_command_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨step, here⟩
    rw [← here, List.forall_mem_cons]
    cases step.replaces_asset
    · cases step.runs_repository_code
      · simp only [Bool.false_eq_true, ↓reduceIte, and_self, true_and]
        step as ⟨next, hnext⟩
        rw [← hnext]
        exact forbidden_scan steps next
      · simp [WP.spec_ok]
    · simp [WP.spec_ok]
  · have exhausted : steps.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by steps.length - index.val
decreasing_by scalar_decr_tac

/-- The role that a name of the extracted enum stands for. -/
private def roleOf : MirrorRole → MirrorStep → Bool
  | .CreatesRelease => (·.creates_release)
  | .Uploads => (·.uploads)
  | .CleansUp => (·.cleans_up)

/-- What is known about the steps before `limit`. -/
private def OnlyBelow (role : MirrorStep → Bool) (steps : List MirrorStep) (limit : Nat) :
    Option Std.Usize → Prop
  | none => ∀ at_ step, at_ < limit → steps[at_]? = some step → role step = false
  | some found => found.val < limit ∧ (∃ step, steps[found.val]? = some step ∧ role step = true) ∧
      ∀ at_ step, at_ < limit → steps[at_]? = some step → role step = true → at_ = found.val

/-- What the search for the only step with a role answers. -/
private def OnlyAnswer (role : MirrorStep → Bool) (steps : List MirrorStep) : Option Std.Usize → Prop
  | none => ¬ ∃ at_ step, Only role steps at_ step
  | some found => ∃ step, Only role steps found.val step

private theorem only_scan (steps : Slice MirrorStep) (role : MirrorRole) (found : Option Std.Usize)
    (index : Std.Usize) (known : OnlyBelow (roleOf role) steps.val index.val found) :
    only_step_loop steps role found index ⦃ r => OnlyAnswer (roleOf role) steps.val r ⦄ := by
  unfold only_step_loop
  dsimp only
  split
  · have inBounds : index.val < steps.val.length := by scalar_tac
    step as ⟨step, here⟩
    have there : steps.val[index.val]? = some step := by rw [List.getElem?_eq_getElem inBounds, here]
    have asked : has_role step role = ok (roleOf role step) := by cases role <;> rfl
    simp only [asked, bind_ok]
    have at_or : ∀ at_, at_ < index.val + 1 → at_ < index.val ∨ at_ = index.val :=
      fun at_ low => Nat.lt_or_eq_of_le (Nat.le_of_lt_succ low)
    cases has : roleOf role step
    · simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, hnext⟩
      refine only_scan steps role found next ?_
      rw [hnext]
      cases found with
      | none =>
        intro at_ other low found
        rcases at_or at_ low with earlier | same
        · exact known at_ other earlier found
        · rw [same, there] at found
          rw [← Option.some.inj found, has]
      | some first =>
        refine ⟨Nat.lt_succ_of_lt known.1, known.2.1, fun at_ other low found holds => ?_⟩
        rcases at_or at_ low with earlier | same
        · exact known.2.2 at_ other earlier found holds
        · rw [same, there] at found
          rw [← Option.some.inj found, has] at holds
          cases holds
    · cases found with
      | none =>
        simp only [Option.isSome_none, Bool.false_eq_true, ↓reduceIte]
        step as ⟨next, hnext⟩
        refine only_scan steps role (some index) next ?_
        rw [hnext]
        refine ⟨Nat.lt_succ_self _, ⟨step, there, has⟩, fun at_ other low found holds => ?_⟩
        rcases at_or at_ low with earlier | same
        · rw [known at_ other earlier found] at holds
          cases holds
        · exact same
      | some first =>
        simp only [Option.isSome_some, ↓reduceIte, WP.spec_ok]
        rintro ⟨at_, mine, _, _, unique⟩
        obtain ⟨low, ⟨other, foundFirst, holds⟩, _⟩ := known
        have one := unique first.val other foundFirst holds
        have two := unique index.val step there has
        exact absurd (one.trans two.symm) (Nat.ne_of_lt low)
  · have all : ∀ at_ step, steps.val[at_]? = some step → at_ < index.val := by
      intro at_ step found
      have := (List.getElem?_eq_some_iff.mp found).1
      scalar_tac
    simp only [WP.spec_ok]
    cases found with
    | none =>
      rintro ⟨at_, step, here, holds, _⟩
      rw [known at_ step (all at_ step here) here] at holds
      cases holds
    | some first =>
      obtain ⟨_, ⟨step, here, holds⟩, unique⟩ := known
      exact ⟨step, here, holds, fun at_ other found => unique at_ other (all at_ other found) found⟩
termination_by steps.length - index.val
decreasing_by all_goals scalar_decr_tac

private theorem only_step_spec (steps : Slice MirrorStep) (role : MirrorRole) :
    ∃ r, only_step steps role = ok r ∧ OnlyAnswer (roleOf role) steps.val r := by
  have scan := only_scan steps role none 0#usize (fun at_ _ low _ => absurd low (Nat.not_lt_zero _))
  unfold only_step
  generalize only_step_loop steps role none 0#usize = m at scan
  cases m with
  | ret r => exact ⟨r, rfl, (WP.spec_ok r).mp scan⟩
  | vis e k => exact False.elim ((WP.spec_vis e k).mp scan)
  | div => exact False.elim (WP.spec_div.mp scan)

private theorem index_of_found {steps : Slice MirrorStep} {at_ : Std.Usize} {step : MirrorStep}
    (found : steps.val[at_.val]? = some step) : Slice.index_usize steps at_ = ok step := by
  simp [Slice.index_usize, found]

private theorem only_unique {role : MirrorStep → Bool} {steps : List MirrorStep} {a b : Nat}
    {x y : MirrorStep} (ha : Only role steps a x) (hb : Only role steps b y) : a = b ∧ x = y := by
  have same := hb.2.2 a x ha.1 ha.2.1
  subst same
  exact ⟨rfl, Option.some.inj (ha.1.symm.trans hb.1)⟩

private theorem prerelease_decides (steps : Slice MirrorStep) :
    Decides (creates_prerelease steps) (MirrorKeeps steps.val .Prerelease) := by
  obtain ⟨r, computed, meaning⟩ := only_step_spec steps .CreatesRelease
  simp only [creates_prerelease, computed, bind_ok, MirrorKeeps]
  cases r with
  | none =>
    refine ⟨false, rfl, by simp, ?_⟩
    rintro ⟨at_, step, mine, _⟩
    exact absurd ⟨at_, step, mine⟩ meaning
  | some at_ =>
    obtain ⟨step, mine⟩ := meaning
    refine ⟨step.prerelease, by simp [index_of_found mine.1], fun yes => ⟨at_.val, step, mine, yes⟩, ?_⟩
    rintro ⟨other, found, onlyFound, yes⟩
    rw [(only_unique mine onlyFound).2]
    exact yes

private theorem count_decides (keeps : Option Std.U32) :
    Decides (is_reviewed_count keeps) (∃ count, keeps = some count ∧ count.val = 300) := by
  cases keeps with
  | none => simp [Decides, is_reviewed_count]
  | some count =>
    have value : count = KEPT_SNAPSHOTS ↔ count.val = 300 := by simp [KEPT_SNAPSHOTS, UScalar.eq_equiv]
    refine ⟨decide (count = KEPT_SNAPSHOTS), by simp [is_reviewed_count], ?_⟩
    rw [decide_eq_true_eq, value]
    exact ⟨fun same => ⟨count, rfl, same⟩, fun ⟨_, same, other⟩ => Option.some.inj same ▸ other⟩

private theorem generations_decides (steps : Slice MirrorStep) :
    Decides (keeps_generations steps) (MirrorKeeps steps.val .Generations) := by
  obtain ⟨r, computed, meaning⟩ := only_step_spec steps .Uploads
  obtain ⟨s, computedS, meaningS⟩ := only_step_spec steps .CleansUp
  simp only [keeps_generations, computed, computedS, bind_ok, MirrorKeeps]
  cases r with
  | none =>
    refine ⟨false, rfl, by simp, ?_⟩
    rintro ⟨at_, upload, _, _, mine, _⟩
    exact absurd ⟨at_, upload, mine⟩ meaning
  | some at_ =>
    cases s with
    | none =>
      refine ⟨false, rfl, by simp, ?_⟩
      rintro ⟨_, _, later, cleanup, _, mine, _⟩
      exact absurd ⟨later, cleanup, mine⟩ meaningS
    | some later =>
      obtain ⟨upload, onlyUpload⟩ := meaning
      obtain ⟨cleanup, onlyCleanup⟩ := meaningS
      obtain ⟨count, counted, countMeans⟩ := count_decides cleanup.keeps
      simp only [index_of_found onlyUpload.1, index_of_found onlyCleanup.1, bind_ok, counted]
      have exact_ : MirrorKeeps steps.val .Generations ↔ at_.val < later.val ∧ upload.reports_upload = true ∧
          cleanup.waits_for_upload = true ∧ count = true := by
        rw [countMeans]
        constructor
        · rintro ⟨a, x, b, y, onlyX, onlyY, order, rest⟩
          obtain ⟨sameA, sameX⟩ := only_unique onlyUpload onlyX
          obtain ⟨sameB, sameY⟩ := only_unique onlyCleanup onlyY
          subst sameX sameY
          exact ⟨by rw [sameA, sameB]; exact order, rest⟩
        · rintro ⟨order, rest⟩
          exact ⟨at_.val, upload, later.val, cleanup, onlyUpload, onlyCleanup, order, rest⟩
      refine (by rfl : Decides _ (MirrorKeeps steps.val .Generations) ↔ _).mpr ?_
      rw [exact_]
      by_cases order : at_ < later
      · have low : at_.val < later.val := by scalar_tac
        cases reports : upload.reports_upload <;> cases waits : cleanup.waits_for_upload <;> cases count <;>
          simp [Decides, order, low]
      · have high : ¬ at_.val < later.val := by scalar_tac
        simp [Decides, order, high]

/-! ### The answers -/

/-- Every workflow gets an answer, and it means what `Answer` says. -/
theorem workflow_spec (workflow : PublishWorkflow) :
    ∃ answer, publish_workflow_fault workflow = ok answer ∧
      Answer (WorkflowKeeps workflow) workflowRank answer := by
  obtain ⟨triggers, readOnly, unknownKey, missing, unknownJob⟩ := workflow
  cases triggers <;> cases readOnly <;> cases unknownKey <;> cases missing <;> cases unknownJob <;>
    refine ⟨_, rfl, ?_⟩ <;> simp only [Answer] <;>
    first
      | (intro rule; cases rule <;> simp [WorkflowKeeps])
      | (refine ⟨by simp [WorkflowKeeps], fun earlier low => ?_⟩
         cases earlier <;> simp_all [WorkflowKeeps, workflowRank])

/-- A workflow is accepted exactly when it starts only on `main` as reviewed, can only read by itself,
has no other top-level key, and has exactly the jobs with a contract. -/
theorem workflow_accepted_iff (workflow : PublishWorkflow) :
    publish_workflow_fault workflow = ok none ↔
      workflow.reviewed_triggers = true ∧ workflow.read_only = true ∧ workflow.unknown_key = false ∧
        workflow.missing_job = false ∧ workflow.unknown_job = false := by
  rw [iff_of_spec (by intro a b; cases a <;> cases b <;> simp [workflowRank]) (workflow_spec workflow) none]
  constructor
  · intro all
    exact ⟨(all .TopLevel).1, (all .TopLevel).2.1, (all .TopLevel).2.2, all .Jobs⟩
  · rintro ⟨triggers, readOnly, key, jobs⟩ rule
    cases rule
    · exact ⟨triggers, readOnly, key⟩
    · exact jobs

/-- Every job with any facts gets an answer, and it means what `Answer` says. -/
theorem job_spec (job : PublishJob) (facts : JobFacts) :
    ∃ answer, publish_job_fault job facts = ok answer ∧ Answer (JobKeeps job facts) jobRank answer := by
  obtain ⟨frame, frameEq, frameOk⟩ := frame_decides job facts.frame
  obtain ⟨secrets, secretsEq, secretsOk⟩ := secrets_decides job facts.secrets
  obtain ⟨actions, actionsEq, actionsOk⟩ := actions_decides job facts.actions
  obtain ⟨commands, commandsEq, commandsOk⟩ := commands_decides job facts.commands
  obtain ⟨masks, masksEq, masksOk⟩ := masks_decides facts.steps
  obtain ⟨risky, riskyEq, riskyOk⟩ := decides_of_spec (unsafe_scan facts.steps 0#usize)
  have riskyEq' : has_unsafe_step facts.steps = ok risky := riskyEq
  obtain ⟨texts, textsEq, textsOk⟩ := steps_decides job facts.steps
  simp only [publish_job_fault, frameEq, secretsEq, actionsEq, commandsEq, masksEq, riskyEq', textsEq, bind_ok]
  have rules : ∀ rule, JobKeeps job facts rule ↔ (match rule with
      | .Frame => frame | .Secrets => secrets | .Actions => actions | .Commands => commands
      | .MaskOrder => masks | .UnsafeStep => !risky | .Steps => texts) = true := by
    intro rule
    cases rule
    · exact frameOk.symm
    · exact secretsOk.symm
    · exact actionsOk.symm
    · exact commandsOk.symm
    · exact masksOk.symm
    · cases risky <;> simpa [JobKeeps] using riskyOk
    · exact textsOk.symm
  cases frame
  · exact ⟨some .Frame, by simp, by simp [rules], fun e low => absurd low (Nat.not_lt_zero _)⟩
  cases secrets
  · exact ⟨some .Secrets, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases actions
  · exact ⟨some .Actions, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases commands
  · exact ⟨some .Commands, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases masks
  · exact ⟨some .MaskOrder, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases risky
  swap
  · exact ⟨some .UnsafeStep, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases texts
  · exact ⟨some .Steps, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  · exact ⟨none, by simp, fun rule => by rw [rules]; cases rule <;> rfl⟩

/-- The answer about a job is the one that `Answer` describes, and no other one. -/
theorem job_iff (job : PublishJob) (facts : JobFacts) (answer : Option PublishJobFault) :
    publish_job_fault job facts = ok answer ↔ Answer (JobKeeps job facts) jobRank answer :=
  iff_of_spec (by intro a b; cases a <;> cases b <;> simp [jobRank]) (job_spec job facts) answer

/-- A job is accepted exactly when it keeps every rule of its contract. -/
theorem job_accepted_iff (job : PublishJob) (facts : JobFacts) :
    publish_job_fault job facts = ok none ↔ ∀ rule, JobKeeps job facts rule :=
  job_iff job facts none

/-- A job that reads a write key of the bucket, whichever of the two, can only read the repository, runs
only on `main`, and takes the keys from the environment that admits only `main`. It waits for the job
`snapshot`, which reads no secret, and each of its steps is a reviewed one: none calls `itf-cache-fetch`,
and none runs npm, Quint, or anything else (#4205). -/
theorem write_key_apart_from_release (job : PublishJob) (facts : JobFacts)
    (accepted : publish_job_fault job facts = ok none)
    (key : facts.secrets.write_key_id = true ∨ facts.secrets.write_secret_key = true) :
    facts.frame.token = .ReadContents ∧ facts.frame.guarded = true ∧ facts.frame.environment = .Reviewed ∧
      facts.frame.needs = .Only .Snapshot ∧
      (∀ before, publish_job_fault .Snapshot before = ok none → before.secrets = noSecret) ∧
      PublishAction.FetchFromMirror ∉ facts.actions.val ∧ facts.steps.val.map (·.text) = writeKeySteps ∧
      ∀ step ∈ facts.steps.val, step.text ≠ .Other := by
  have keeps := (job_accepted_iff job facts).mp accepted
  have frame : facts.frame = _ := keeps .Frame
  have secrets : facts.secrets = _ := keeps .Secrets
  have actions : facts.actions.val = _ := keeps .Actions
  have steps : job = .PublishS3 → facts.steps.val.map (·.text) = writeKeySteps := keeps .Steps
  rw [secrets] at key
  have writer : job = .PublishS3 := by
    cases job <;> simp_all [contract, noSecret, readSecrets, writeSecrets]
  have texts := steps writer
  subst writer
  rw [frame, actions]
  refine ⟨rfl, rfl, rfl, rfl, fun before admitted => (job_accepted_iff .Snapshot before).mp admitted .Secrets,
    by simp [contract], texts, fun step member other => ?_⟩
  have listed : step.text ∈ facts.steps.val.map (·.text) := List.mem_map_of_mem member
  rw [texts, other] at listed
  simp [writeKeySteps] at listed

/-- A job with `contents: write` reads no secret at all, checks nothing out, and runs no `xtask`. -/
theorem release_job_holds_nothing (job : PublishJob) (facts : JobFacts)
    (accepted : publish_job_fault job facts = ok none) (writes : facts.frame.token = .WriteContents) :
    facts.secrets = noSecret ∧ PublishAction.Checkout ∉ facts.actions.val ∧ facts.commands.val = [] := by
  have keeps := (job_accepted_iff job facts).mp accepted
  have frame : facts.frame = _ := keeps .Frame
  have secrets : facts.secrets = _ := keeps .Secrets
  have actions : facts.actions.val = _ := keeps .Actions
  have commands : facts.commands.val = _ := keeps .Commands
  rw [frame] at writes
  rw [secrets, actions, commands]
  cases job <;> simp_all [contract, frameOf]

/-- A job on a runner of GitHub, which cannot reach the bucket, reads no secret. -/
theorem hosted_job_holds_no_secret (job : PublishJob) (facts : JobFacts)
    (accepted : publish_job_fault job facts = ok none) (hosted : facts.frame.runner ≠ .Light) :
    facts.secrets = noSecret := by
  have keeps := (job_accepted_iff job facts).mp accepted
  have frame : facts.frame = _ := keeps .Frame
  have secrets : facts.secrets = _ := keeps .Secrets
  rw [frame] at hosted
  rw [secrets]
  cases job <;> simp_all [contract, frameOf]

/-- A secret that no contract names is never accepted, in whichever job. -/
theorem unknown_secret_rejected (job : PublishJob) (facts : JobFacts) (other : facts.secrets.other = true) :
    publish_job_fault job facts ≠ ok none := by
  intro accepted
  have secrets : facts.secrets = _ := (job_accepted_iff job facts).mp accepted .Secrets
  rw [secrets] at other
  cases job <;> simp [contract, noSecret, readSecrets, writeSecrets] at other

/-- Behind every step with a secret stands the one that masks the address: it is the first step with a
secret, and every other step with one runs only `xtask`. -/
theorem address_masked_before_use (job : PublishJob) (facts : JobFacts)
    (accepted : publish_job_fault job facts = ok none) (at_ : Nat) (step : PublishStep)
    (here : facts.steps.val[at_]? = some step) (holds : step.holds_secret = true) :
    ∃ first mask, first ≤ at_ ∧ facts.steps.val[first]? = some mask ∧ mask.masks_address = true ∧
      ¬ SecretBefore facts.steps.val first ∧ (first < at_ → step.runs_xtask = true) := by
  have order : MaskedFirst facts.steps.val := (job_accepted_iff job facts).mp accepted .MaskOrder
  have walk : ∀ bound at' found, at' ≤ bound → facts.steps.val[at']? = some found →
      found.holds_secret = true → ∃ first mask, first ≤ at' ∧ facts.steps.val[first]? = some mask ∧
        mask.holds_secret = true ∧ mask.masks_address = true ∧ ¬ SecretBefore facts.steps.val first := by
    intro bound
    induction bound with
    | zero =>
      intro at' found low there secret
      have zero : at' = 0 := Nat.le_zero.mp low
      subst zero
      have nothing : ¬ SecretBefore facts.steps.val 0 := fun ⟨_, _, low', _⟩ => absurd low' (Nat.not_lt_zero _)
      exact ⟨0, found, Nat.le_refl _, there, secret, (order 0 found there secret).1 nothing, nothing⟩
    | succ bound hyp =>
      intro at' found low there secret
      by_cases earlier : SecretBefore facts.steps.val at'
      · obtain ⟨before, other, less, thereOther, secretOther⟩ := earlier
        obtain ⟨first, mask, below, rest⟩ :=
          hyp before other (Nat.le_of_lt_succ (Nat.lt_of_lt_of_le less low)) thereOther secretOther
        exact ⟨first, mask, Nat.le_trans below (Nat.le_of_lt less), rest⟩
      · exact ⟨at', found, Nat.le_refl _, there, secret, (order at' found there secret).1 earlier, earlier⟩
  obtain ⟨first, mask, below, there, secret, masks, nothing⟩ := walk at_ at_ step (Nat.le_refl _) here holds
  exact ⟨first, mask, below, there, masks, nothing, fun less =>
    (order at_ step here holds).2 ⟨first, mask, less, there, secret⟩⟩

/-- Every list of steps of `publish-mirror` gets an answer, and it means what `Answer` says. -/
theorem mirror_spec (steps : Slice MirrorStep) :
    ∃ answer, mirror_fault steps = ok answer ∧ Answer (MirrorKeeps steps.val) mirrorRank answer := by
  obtain ⟨forbidden, forbiddenEq, forbiddenOk⟩ := decides_of_spec (forbidden_scan steps 0#usize)
  have forbiddenEq' : has_forbidden_command steps = ok forbidden := forbiddenEq
  obtain ⟨creates, createsEq, createsOk⟩ := prerelease_decides steps
  obtain ⟨keeps, keepsEq, keepsOk⟩ := generations_decides steps
  simp only [mirror_fault, forbiddenEq', createsEq, keepsEq, bind_ok]
  have rules : ∀ rule, MirrorKeeps steps.val rule ↔ (match rule with
      | .ForbiddenCommand => !forbidden | .Prerelease => creates | .Generations => keeps) = true := by
    intro rule
    cases rule
    · cases forbidden <;> simpa [MirrorKeeps] using forbiddenOk
    · exact createsOk.symm
    · exact keepsOk.symm
  cases forbidden
  swap
  · exact ⟨some .ForbiddenCommand, by simp, by simp [rules], fun e low => absurd low (Nat.not_lt_zero _)⟩
  cases creates
  · exact ⟨some .Prerelease, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  cases keeps
  · exact ⟨some .Generations, by simp, by simp [rules], fun e low => by
      cases e <;> first | exact absurd low (by decide) | exact (rules _).mpr rfl⟩
  · exact ⟨none, by simp, fun rule => by rw [rules]; cases rule <;> rfl⟩

/-- The answer about `publish-mirror` is the one that `Answer` describes, and no other one. -/
theorem mirror_iff (steps : Slice MirrorStep) (answer : Option MirrorFault) :
    mirror_fault steps = ok answer ↔ Answer (MirrorKeeps steps.val) mirrorRank answer :=
  iff_of_spec (by intro a b; cases a <;> cases b <;> simp [mirrorRank]) (mirror_spec steps) answer

/-- `publish-mirror` is accepted exactly when it replaces nothing, runs no code of the repository,
creates one prerelease, and cleans up once, after its one upload, down to 300 snapshots. -/
theorem mirror_accepted_iff (steps : Slice MirrorStep) :
    mirror_fault steps = ok none ↔ ∀ rule, MirrorKeeps steps.val rule :=
  mirror_iff steps none

/-- One step that replaces an asset or runs code of the repository is enough for a rejection, wherever it
stands. -/
theorem forbidden_command_rejected (steps : Slice MirrorStep) (step : MirrorStep) (member : step ∈ steps.val)
    (forbidden : step.replaces_asset = true ∨ step.runs_repository_code = true) :
    mirror_fault steps = ok (some .ForbiddenCommand) := by
  refine (mirror_iff steps _).mpr ⟨fun all => ?_, fun e low => absurd low (Nat.not_lt_zero _)⟩
  have := all step member
  simp_all

/-- A cleanup that leaves any other number of snapshots, or does not say how many, is never accepted. -/
theorem other_count_rejected (steps : Slice MirrorStep) (step : MirrorStep) (member : step ∈ steps.val)
    (cleans : step.cleans_up = true) (other : ∀ count, step.keeps = some count → count.val ≠ 300) :
    mirror_fault steps ≠ ok none := by
  intro accepted
  obtain ⟨_, _, later, cleanup, _, mine, _, _, _, count, keeps, value⟩ :=
    (mirror_accepted_iff steps).mp accepted .Generations
  obtain ⟨at_, here⟩ := List.mem_iff_getElem?.mp member
  have same := mine.2.2 at_ step here cleans
  rw [same, mine.1] at here
  rw [← Option.some.inj here] at other
  exact other count keeps value

/-- Every job can keep its contract with a step that masks the address and a later one that uses a secret,
so no rule excludes another one. -/
theorem every_job_can_be_accepted (job : PublishJob) :
    ∃ facts mask use, publish_job_fault job facts = ok none ∧ facts.steps.val[5]? = some mask ∧
      facts.steps.val[6]? = some use ∧ mask.holds_secret = true ∧ mask.masks_address = true ∧
      use.holds_secret = true ∧ use.runs_xtask = true := by
  have short : (contract job).actions.length ≤ 3 ∧ (contract job).commands.length ≤ 3 := by
    cases job <;> simp [contract]
  let plain (text : StepText) : PublishStep := ⟨false, false, false, false, false, text⟩
  let mask : PublishStep := ⟨true, true, false, false, false, .MaskAddress⟩
  let use : PublishStep := ⟨true, false, true, false, false, .PushSnapshot⟩
  let steps := [plain .CheckoutTools, plain .InstallRust, plain .BuildXtask, plain .DownloadSnapshot,
    plain .UnpackSnapshot, mask, use]
  refine ⟨⟨(contract job).frame, (contract job).secrets, Slice.from (contract job).actions (by scalar_tac),
    Slice.from (contract job).commands (by scalar_tac), Slice.from steps (by scalar_tac)⟩, mask, use, ?_,
    by simp [steps], by simp [steps], rfl, rfl, rfl, rfl⟩
  rw [job_accepted_iff]
  have order : MaskedFirst steps := by
    have nothing : ¬ SecretBefore steps 5 := by
      rintro ⟨before, step, low, here, holds⟩
      rcases before with _ | _ | _ | _ | _ | more
      iterate 5
        · simp [steps, plain] at here
          subst here
          cases holds
      · exact absurd low (Nat.not_lt.mpr (Nat.le_add_left 5 more))
    have something : SecretBefore steps 6 := ⟨5, mask, by decide, rfl, rfl⟩
    intro at_ step here holds
    rcases at_ with _ | _ | _ | _ | _ | _ | _ | more
    iterate 5
      · simp [steps, plain] at here
        subst here
        cases holds
    · have same : mask = step := by simpa [steps] using here
      exact ⟨fun _ => same ▸ rfl, fun before => absurd before nothing⟩
    · have same : use = step := by simpa [steps] using here
      exact ⟨fun first => absurd something first, fun _ => same ▸ rfl⟩
    · simp [steps] at here
  intro rule
  cases rule
  case MaskOrder => simpa [JobKeeps] using order
  all_goals simp [JobKeeps, steps, plain, mask, use, writeKeySteps]

/-- `publish-mirror` can keep its rules with a step that creates the release, one that uploads and one
that cleans up. -/
theorem mirror_can_be_accepted : ∃ steps, mirror_fault steps = ok none := by
  let create : MirrorStep := ⟨false, false, true, true, false, false, false, false, none⟩
  let upload : MirrorStep := ⟨false, false, false, false, true, true, false, false, none⟩
  let cleanup : MirrorStep := ⟨false, false, false, false, false, false, true, true, some 300#u32⟩
  refine ⟨Slice.from [create, upload, cleanup] (by scalar_tac), ?_⟩
  rw [mirror_accepted_iff]
  have search : ∀ (role : MirrorStep → Bool) at_,
      (role create = true → at_ = 0) → (role upload = true → at_ = 1) → (role cleanup = true → at_ = 2) →
      ∀ other found, [create, upload, cleanup][other]? = some found → role found = true → other = at_ := by
    intro role at_ first second third other found here holds
    rcases other with _ | _ | _ | more
    · have same : create = found := by simpa using here
      exact (first (same ▸ holds)).symm
    · have same : upload = found := by simpa using here
      exact (second (same ▸ holds)).symm
    · have same : cleanup = found := by simpa using here
      exact (third (same ▸ holds)).symm
    · simp at here
  intro rule
  cases rule
  · simp [MirrorKeeps, create, upload, cleanup]
  · exact ⟨0, create, ⟨rfl, rfl, search _ 0 (fun _ => rfl) (fun h => by cases h) (fun h => by cases h)⟩, rfl⟩
  · exact ⟨1, upload, 2, cleanup,
      ⟨rfl, rfl, search _ 1 (fun h => by cases h) (fun _ => rfl) (fun h => by cases h)⟩,
      ⟨rfl, rfl, search _ 2 (fun h => by cases h) (fun h => by cases h) (fun _ => rfl)⟩,
      by decide, rfl, rfl, 300#u32, rfl, rfl⟩

end workflows_domain.ItfCachePublish
