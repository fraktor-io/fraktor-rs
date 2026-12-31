-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

/-! The setup of `check-tests` and the cache of the Cargo registry.

`check-tests` only joins what the test shards uploaded, so it may use five actions, may name no tool
of the shards in a command, and keeps the registry of exactly the workspaces that it builds. The
statements write these rules as propositions about lists of any length, with every action and word, any
number of cache steps, and every position. They say when the setup is accepted, which fault is reported,
and that the fault is the first one. They do not speak about the text of `ci.yml`: the classification of
names is a table that `tools/xtask/workflows-domain/tests/check_tests_setup.rs` checks. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.CheckTestsSetup

open check_tests_setup registry_cache

/-- The actions that a step of `check-tests` needs. -/
def neededActions : List SetupAction :=
  [.Checkout, .WorkspaceRust, .RustCache, .CargoBuildJobs, .DownloadArtifact]

/-- The words that fetch or start a tool of the test shards. -/
def shardTools : List CommandWord := [.Makers, .Download, .InstallNextest, .Uv, .Uvx]

/-- `at_` is the first position whose element breaks the rule `Allowed`. -/
def FirstBreak {α : Type} (Allowed : α → Prop) (items : List α) (at_ : Nat) : Prop :=
  (∃ item, items[at_]? = some item ∧ ¬ Allowed item) ∧
    ∀ before item, before < at_ → items[before]? = some item → Allowed item

/-- The cache step lists every workspace that the job builds once, and no other one. -/
def ListsWhatIsBuilt (workspaces : List WorkspaceUse) : Prop :=
  ∀ entry ∈ workspaces,
    (entry.built = true ∧ entry.listed.val = 1) ∨ (entry.built = false ∧ entry.listed.val = 0)

/-- The cache step comes before `cargo-build-jobs`, if the job has that step. -/
def BeforeBuildJobs (step : CacheStep) (jobsAt : Option Std.Usize) : Prop :=
  ∀ jobs, jobsAt = some jobs → step.at.val < jobs.val

/-- One rule of the cache, by the fault that breaking it gives. -/
def Keeps (cache : CacheUse) : RegistryCacheFault → Prop
  | .StepCount => ∃ step, cache.steps.val = [step]
  | .Workspaces => ListsWhatIsBuilt cache.workspaces.val
  | .AfterBuildJobs => ∀ step ∈ cache.steps.val, BeforeBuildJobs step cache.jobs_at
  | .Conditional => ∀ step ∈ cache.steps.val, step.conditional = false
  | .SharedKey => ∀ step ∈ cache.steps.val, step.own_key = true
  | .Targets => ∀ step ∈ cache.steps.val, step.keeps_targets = false

/-- The order in which the broken rules of a cache are reported. -/
def rank : RegistryCacheFault → Nat
  | .StepCount => 0
  | .Workspaces => 1
  | .AfterBuildJobs => 2
  | .Conditional => 3
  | .SharedKey => 4
  | .Targets => 5

/-- A job keeps the registry, and only the registry, of what it builds. -/
def RegistryOnly (cache : CacheUse) : Prop :=
  ∃ step, cache.steps.val = [step] ∧ ListsWhatIsBuilt cache.workspaces.val ∧
    BeforeBuildJobs step cache.jobs_at ∧ step.conditional = false ∧ step.own_key = true ∧
    step.keeps_targets = false

/-- What the answer about a cache has to mean. -/
def CacheAnswer (cache : CacheUse) : Option RegistryCacheFault → Prop
  | none => RegistryOnly cache
  | some fault => ¬ Keeps cache fault ∧ ∀ earlier, rank earlier < rank fault → Keeps cache earlier

/-- What the answer about the whole setup has to mean: actions first, then words, then the cache. -/
def SetupAnswer (actions : List SetupAction) (words : List CommandWord) (cache : CacheUse) :
    Option SetupFault → Prop
  | none => (∀ action ∈ actions, action ∈ neededActions) ∧ (∀ word ∈ words, word ∉ shardTools) ∧
      RegistryOnly cache
  | some (.UnusedAction at_) => FirstBreak (· ∈ neededActions) actions at_.val
  | some (.ShardTool at_) => (∀ action ∈ actions, action ∈ neededActions) ∧
      FirstBreak (· ∉ shardTools) words at_.val
  | some (.Cache fault) => (∀ action ∈ actions, action ∈ neededActions) ∧
      (∀ word ∈ words, word ∉ shardTools) ∧ CacheAnswer cache (some fault)

private theorem returns {α : Type} {m : Result α} {P : α → Prop} (h : m ⦃ r => P r ⦄) :
    ∃ r, m = ok r ∧ P r := by
  cases m with
  | ret r => exact ⟨r, rfl, (WP.spec_ok r).mp h⟩
  | vis e k => exact False.elim ((WP.spec_vis e k).mp h)
  | div => exact False.elim (WP.spec_div.mp h)

/-- What a scan for the first break from `start` answers. -/
private def Scanned {α : Type} (Allowed : α → Prop) (items : List α) (start : Nat) :
    Option Std.Usize → Prop
  | none => ∀ at_ item, start ≤ at_ → items[at_]? = some item → Allowed item
  | some found => start ≤ found.val ∧ (∃ item, items[found.val]? = some item ∧ ¬ Allowed item) ∧
      ∀ at_ item, start ≤ at_ → at_ < found.val → items[at_]? = some item → Allowed item

private theorem scanned_past {α : Type} {Allowed : α → Prop} {items : List α} {start : Nat}
    (past : items.length ≤ start) : Scanned Allowed items start none := by
  intro at_ item low found
  rw [List.getElem?_eq_none (Nat.le_trans past low)] at found
  cases found

private theorem scanned_here {α : Type} {Allowed : α → Prop} {items : List α} {start : Std.Usize} {item : α}
    (here : items[start.val]? = some item) (broken : ¬ Allowed item) :
    Scanned Allowed items start.val (some start) :=
  ⟨Nat.le_refl _, ⟨item, here, broken⟩, fun _ _ low high _ => absurd high (Nat.not_lt.mpr low)⟩

private theorem scanned_next {α : Type} {Allowed : α → Prop} {items : List α} {start : Nat} {item : α}
    (here : items[start]? = some item) (allowed : Allowed item) {result : Option Std.Usize}
    (rest : Scanned Allowed items (start + 1) result) : Scanned Allowed items start result := by
  have first : ∀ at_ other, start ≤ at_ → items[at_]? = some other → at_ = start → Allowed other := by
    intro at_ other _ found same
    rw [same, here] at found
    exact Option.some.inj found ▸ allowed
  cases result with
  | none =>
    intro at_ other low found
    rcases Nat.eq_or_lt_of_le low with same | later
    · exact first at_ other low found same.symm
    · exact rest at_ other later found
  | some stop =>
    obtain ⟨low, broken, before⟩ := rest
    refine ⟨Nat.le_of_succ_le low, broken, fun at_ other low high found => ?_⟩
    rcases Nat.eq_or_lt_of_le low with same | later
    · exact first at_ other low found same.symm
    · exact before at_ other later high found

private theorem needed_eq (action : SetupAction) :
    ∃ needed, is_needed action = ok needed ∧ (needed = true ↔ action ∈ neededActions) := by
  cases action <;> simp [is_needed, neededActions]

private theorem tool_eq (word : CommandWord) :
    ∃ tool, is_shard_tool word = ok tool ∧ (tool = true ↔ word ∈ shardTools) := by
  cases word <;> simp [is_shard_tool, shardTools]

private theorem actions_scan (actions : Slice SetupAction) (index : Std.Usize) :
    first_unused_action_loop actions index
      ⦃ r => Scanned (· ∈ neededActions) actions.val index.val r ⦄ := by
  unfold first_unused_action_loop
  dsimp only
  split
  · have inBounds : index.val < actions.val.length := by scalar_tac
    step as ⟨action, here⟩
    have found : actions.val[index.val]? = some action := by
      rw [List.getElem?_eq_getElem inBounds, here]
    obtain ⟨needed, computed, meaning⟩ := needed_eq action
    simp only [computed, bind_ok]
    cases needed
    · have broken : action ∉ neededActions := fun member => by simpa using meaning.mpr member
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      exact scanned_here found broken
    · simp only [↓reduceIte]
      step as ⟨next, hnext⟩
      apply WP.spec_mono (actions_scan actions next)
      intro result rest
      rw [hnext] at rest
      exact scanned_next found (meaning.mp rfl) rest
  · simp only [WP.spec_ok]
    exact scanned_past (by scalar_tac)
termination_by actions.length - index.val
decreasing_by scalar_decr_tac

private theorem words_scan (words : Slice CommandWord) (index : Std.Usize) :
    first_shard_tool_loop words index
      ⦃ r => Scanned (· ∉ shardTools) words.val index.val r ⦄ := by
  unfold first_shard_tool_loop
  dsimp only
  split
  · have inBounds : index.val < words.val.length := by scalar_tac
    step as ⟨word, here⟩
    have found : words.val[index.val]? = some word := by
      rw [List.getElem?_eq_getElem inBounds, here]
    obtain ⟨tool, computed, meaning⟩ := tool_eq word
    simp only [computed, bind_ok]
    cases tool
    · have allowed : word ∉ shardTools := fun member => by simpa using meaning.mpr member
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, hnext⟩
      apply WP.spec_mono (words_scan words next)
      intro result rest
      rw [hnext] at rest
      exact scanned_next (Allowed := (· ∉ shardTools)) found allowed rest
    · simp only [↓reduceIte, WP.spec_ok]
      exact scanned_here (Allowed := (· ∉ shardTools)) found (not_not_intro (meaning.mp rfl))
  · simp only [WP.spec_ok]
    exact scanned_past (by scalar_tac)
termination_by words.length - index.val
decreasing_by scalar_decr_tac

private theorem usize_is (x y : Std.Usize) : x = y ↔ x.val = y.val := by
  simp [UScalar.eq_equiv]

private theorem workspaces_scan (workspaces : Slice WorkspaceUse) (index : Std.Usize) :
    lists_built_workspaces_loop workspaces index
      ⦃ r => r = true ↔ ListsWhatIsBuilt (workspaces.val.drop index.val) ⦄ := by
  unfold lists_built_workspaces_loop
  dsimp only
  split
  · have inBounds : index.val < workspaces.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨entry, here⟩
    rw [← here]
    obtain ⟨listed, built⟩ := entry
    have tail : ∀ (keeps : (built = true ∧ listed.val = 1) ∨ (built = false ∧ listed.val = 0)),
        (do let next ← index + 1#usize; lists_built_workspaces_loop workspaces next)
          ⦃ r => r = true ↔
            ListsWhatIsBuilt (⟨listed, built⟩ :: workspaces.val.drop (index.val + 1)) ⦄ := by
      intro keeps
      step as ⟨next, hnext⟩
      apply WP.spec_mono (workspaces_scan workspaces next)
      intro result rest
      rw [hnext] at rest
      rw [rest]
      unfold ListsWhatIsBuilt
      rw [List.forall_mem_cons]
      exact ⟨fun others => ⟨keeps, others⟩, And.right⟩
    have stop : ∀ (breaks : ¬ ((built = true ∧ listed.val = 1) ∨ (built = false ∧ listed.val = 0))),
        ¬ ListsWhatIsBuilt (⟨listed, built⟩ :: workspaces.val.drop (index.val + 1)) := by
      intro breaks all
      exact breaks (all _ List.mem_cons_self)
    cases built
    · by_cases none_ : listed = 0#usize
      · have value : listed.val = 0 := by rw [none_]; rfl
        simpa [none_] using tail (.inr ⟨rfl, value⟩)
      · have value : listed.val ≠ 0 := fun same => none_ ((usize_is _ _).mpr same)
        simp only [Bool.false_eq_true, ↓reduceIte, bind_ok, bne_iff_ne, ne_eq, none_, not_false_eq_true,
          WP.spec_ok, false_iff]
        exact stop (by simp [value])
    · by_cases once : listed = 1#usize
      · have value : listed.val = 1 := by rw [once]; rfl
        simpa [once] using tail (.inl ⟨rfl, value⟩)
      · have value : listed.val ≠ 1 := fun same => once ((usize_is _ _).mpr same)
        simp only [↓reduceIte, bind_ok, bne_iff_ne, ne_eq, once, not_false_eq_true, WP.spec_ok,
          Bool.false_eq_true, false_iff]
        exact stop (by simp [value])
  · have exhausted : workspaces.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, ListsWhatIsBuilt, WP.spec_ok]
termination_by workspaces.length - index.val
decreasing_by scalar_decr_tac

private theorem all_of_scanned {α : Type} {Allowed : α → Prop} {items : List α}
    (clean : Scanned Allowed items 0 none) : ∀ item ∈ items, Allowed item := by
  intro item member
  obtain ⟨at_, found⟩ := List.mem_iff_getElem?.mp member
  exact clean at_ item (Nat.zero_le _) found

private theorem first_of_scanned {α : Type} {Allowed : α → Prop} {items : List α} {at_ : Std.Usize}
    (stopped : Scanned Allowed items 0 (some at_)) : FirstBreak Allowed items at_.val :=
  ⟨stopped.2.1, fun before item early found => stopped.2.2 before item (Nat.zero_le _) early found⟩

private theorem no_first_break {α : Type} {Allowed : α → Prop} {items : List α} {at_ : Nat}
    (all : ∀ item ∈ items, Allowed item) : ¬ FirstBreak Allowed items at_ :=
  fun ⟨⟨item, found, broken⟩, _⟩ => broken (all item (List.mem_of_getElem? found))

private theorem first_break_unique {α : Type} {Allowed : α → Prop} {items : List α} {a b : Std.Usize}
    (ha : FirstBreak Allowed items a.val) (hb : FirstBreak Allowed items b.val) : a = b := by
  obtain ⟨⟨x, foundX, brokenX⟩, beforeA⟩ := ha
  obtain ⟨⟨y, foundY, brokenY⟩, beforeB⟩ := hb
  rcases Nat.lt_trichotomy a.val b.val with low | same | high
  · exact absurd (beforeB _ x low foundX) brokenX
  · exact (usize_is a b).mpr same
  · exact absurd (beforeA _ y high foundY) brokenY

private theorem registry_only_keeps {cache : CacheUse} (sound : RegistryOnly cache)
    (rule : RegistryCacheFault) : Keeps cache rule := by
  obtain ⟨step, single, workspaces, before, always, own, registry⟩ := sound
  cases rule <;> simp only [Keeps, single, List.mem_singleton, forall_eq]
  · exact ⟨step, rfl⟩
  all_goals assumption

private theorem rank_injective {a b : RegistryCacheFault} (same : rank a = rank b) : a = b := by
  cases a <;> cases b <;> first | rfl | exact absurd same (by decide)

private theorem cache_answer_unique {cache : CacheUse} {a b : Option RegistryCacheFault}
    (ha : CacheAnswer cache a) (hb : CacheAnswer cache b) : a = b := by
  cases a with
  | none =>
    cases b with
    | none => rfl
    | some y => exact absurd (registry_only_keeps ha y) hb.1
  | some x =>
    cases b with
    | none => exact absurd (registry_only_keeps hb x) ha.1
    | some y =>
      rcases Nat.lt_trichotomy (rank x) (rank y) with low | same | high
      · exact absurd (hb.2 x low) ha.1
      · rw [rank_injective same]
      · exact absurd (ha.2 y high) hb.1

/-- Every cache gets an answer, and the answer means what `CacheAnswer` says. -/
theorem registry_cache_spec (cache : CacheUse) :
    ∃ answer, registry_cache_fault cache = ok answer ∧ CacheAnswer cache answer := by
  by_cases single : Keeps cache .StepCount
  swap
  · refine ⟨some .StepCount, ?_, single, fun earlier low => absurd low (Nat.not_lt_zero _)⟩
    have count : Slice.len cache.steps ≠ 1#usize := by
      intro one
      have value : cache.steps.val.length = 1 := by simpa [usize_is] using one
      exact single (List.length_eq_one_iff.mp value)
    simp [registry_cache_fault, count]
  obtain ⟨step, alone⟩ := id single
  have one : Slice.len cache.steps = 1#usize := by simp [usize_is, alone]
  have first : Slice.index_usize cache.steps 0#usize = ok step := by simp [Slice.index_usize, alone]
  obtain ⟨listed, scan, meaning⟩ := returns (workspaces_scan cache.workspaces 0#usize)
  have whole : listed = true ↔ Keeps cache .Workspaces := by simpa [Keeps] using meaning
  by_cases workspaces : Keeps cache .Workspaces
  swap
  · have answer : listed = false := by simpa using fun yes => workspaces (whole.mp yes)
    refine ⟨some .Workspaces, ?_, workspaces, fun earlier low => ?_⟩
    · simp [registry_cache_fault, one, first, lists_built_workspaces, scan, answer]
    · cases earlier <;> first | assumption | exact absurd low (by decide)
  have answer : listed = true := whole.mpr workspaces
  by_cases before : Keeps cache .AfterBuildJobs
  swap
  · refine ⟨some .AfterBuildJobs, ?_, before, fun earlier low => ?_⟩
    · cases jobs : cache.jobs_at with
      | none => exact absurd (by simp [Keeps, BeforeBuildJobs, jobs]) before
      | some at_ =>
        have late : at_.val ≤ step.at.val := by simpa [Keeps, BeforeBuildJobs, alone, jobs] using before
        simp [registry_cache_fault, one, first, lists_built_workspaces, scan, answer, jobs,
          UScalar.le_equiv, late]
    · cases earlier <;> first | assumption | exact absurd low (by decide)
  have rest : registry_cache_fault cache =
      ok (if step.conditional then some .Conditional else if step.own_key then
        (if step.keeps_targets then some .Targets else none) else some .SharedKey) := by
    cases jobs : cache.jobs_at with
    | none =>
      cases h1 : step.conditional <;> cases h2 : step.own_key <;> cases h3 : step.keeps_targets <;>
        simp [registry_cache_fault, one, first, lists_built_workspaces, scan, answer, jobs, h1, h2, h3]
    | some at_ =>
      have early : ¬ at_.val ≤ step.at.val := by simpa [Keeps, BeforeBuildJobs, alone, jobs] using before
      cases h1 : step.conditional <;> cases h2 : step.own_key <;> cases h3 : step.keeps_targets <;>
        simp [registry_cache_fault, one, first, lists_built_workspaces, scan, answer, jobs,
          UScalar.le_equiv, early, h1, h2, h3]
  rw [rest]
  by_cases always : Keeps cache .Conditional
  swap
  · have value : step.conditional = true := by simpa [Keeps, alone] using always
    refine ⟨some .Conditional, by simp [value], always, fun earlier low => ?_⟩
    cases earlier <;> first | assumption | exact absurd low (by decide)
  have runs : step.conditional = false := by simpa [Keeps, alone] using always
  by_cases own : Keeps cache .SharedKey
  swap
  · have value : step.own_key = false := by simpa [Keeps, alone] using own
    refine ⟨some .SharedKey, by simp [value, runs], own, fun earlier low => ?_⟩
    cases earlier <;> first | assumption | exact absurd low (by decide)
  have key : step.own_key = true := by simpa [Keeps, alone] using own
  by_cases registry : Keeps cache .Targets
  swap
  · have value : step.keeps_targets = true := by simpa [Keeps, alone] using registry
    refine ⟨some .Targets, by simp [value, runs, key], registry, fun earlier low => ?_⟩
    cases earlier <;> first | assumption | exact absurd low (by decide)
  have targets : step.keeps_targets = false := by simpa [Keeps, alone] using registry
  refine ⟨none, by simp [targets, runs, key], step, alone, workspaces, ?_, runs, key, targets⟩
  exact before step (by simp [alone])

/-- The answer about a cache is the one that `CacheAnswer` describes, and no other one. -/
theorem registry_cache_iff (cache : CacheUse) (answer : Option RegistryCacheFault) :
    registry_cache_fault cache = ok answer ↔ CacheAnswer cache answer := by
  obtain ⟨given, computed, meaning⟩ := registry_cache_spec cache
  rw [computed]
  constructor
  · intro same
    rw [← (by simpa using same : given = answer)]
    exact meaning
  · intro other
    rw [cache_answer_unique meaning other]

private theorem setup_answer_unique {actions : List SetupAction} {words : List CommandWord}
    {cache : CacheUse} {a b : Option SetupFault} (ha : SetupAnswer actions words cache a)
    (hb : SetupAnswer actions words cache b) : a = b := by
  rcases a with _ | (x | x | x) <;> rcases b with _ | (y | y | y)
  · rfl
  · exact absurd hb (no_first_break ha.1)
  · exact absurd hb.2 (no_first_break ha.2.1)
  · exact absurd (registry_only_keeps ha.2.2 y) hb.2.2.1
  · exact absurd ha (no_first_break hb.1)
  · rw [first_break_unique ha hb]
  · exact absurd ha (no_first_break hb.1)
  · exact absurd ha (no_first_break hb.1)
  · exact absurd ha.2 (no_first_break hb.2.1)
  · exact absurd hb (no_first_break ha.1)
  · rw [first_break_unique ha.2 hb.2]
  · exact absurd ha.2 (no_first_break hb.2.1)
  · exact absurd (registry_only_keeps hb.2.2 x) ha.2.2.1
  · exact absurd hb (no_first_break ha.1)
  · exact absurd hb.2 (no_first_break ha.2.1)
  · rw [Option.some.inj (cache_answer_unique ha.2.2 hb.2.2)]

/-- Every setup gets an answer, and the answer means what `SetupAnswer` says. -/
theorem setup_spec (actions : Slice SetupAction) (words : Slice CommandWord) (cache : CacheUse) :
    ∃ answer, setup_fault actions words cache = ok answer ∧
      SetupAnswer actions.val words.val cache answer := by
  obtain ⟨unused, actionScan, actionMeaning⟩ := returns (actions_scan actions 0#usize)
  obtain ⟨tool, wordScan, wordMeaning⟩ := returns (words_scan words 0#usize)
  obtain ⟨fault, cacheCheck, cacheMeaning⟩ := registry_cache_spec cache
  cases unused with
  | some at_ =>
    exact ⟨some (.UnusedAction at_), by simp [setup_fault, first_unused_action, actionScan],
      first_of_scanned actionMeaning⟩
  | none =>
    have needed := all_of_scanned actionMeaning
    cases tool with
    | some at_ =>
      exact ⟨some (.ShardTool at_),
        by simp [setup_fault, first_unused_action, first_shard_tool, actionScan, wordScan],
        needed, first_of_scanned wordMeaning⟩
    | none =>
      have clean := all_of_scanned wordMeaning
      cases fault with
      | some broken =>
        exact ⟨some (.Cache broken),
          by simp [setup_fault, first_unused_action, first_shard_tool, actionScan, wordScan, cacheCheck],
          needed, clean, cacheMeaning⟩
      | none =>
        exact ⟨none,
          by simp [setup_fault, first_unused_action, first_shard_tool, actionScan, wordScan, cacheCheck],
          needed, clean, cacheMeaning⟩

/-- The answer about a setup is the one that `SetupAnswer` describes, and no other one. -/
theorem setup_iff (actions : Slice SetupAction) (words : Slice CommandWord) (cache : CacheUse)
    (answer : Option SetupFault) :
    setup_fault actions words cache = ok answer ↔ SetupAnswer actions.val words.val cache answer := by
  obtain ⟨given, computed, meaning⟩ := setup_spec actions words cache
  rw [computed]
  constructor
  · intro same
    rw [← (by simpa using same : given = answer)]
    exact meaning
  · intro other
    rw [setup_answer_unique meaning other]

/-- A setup is accepted exactly when it uses only needed actions, names no tool of the shards, and
keeps only the registry of what the job builds. -/
theorem setup_accepted_iff (actions : Slice SetupAction) (words : Slice CommandWord) (cache : CacheUse) :
    setup_fault actions words cache = ok none ↔
      (∀ action ∈ actions.val, action ∈ neededActions) ∧ (∀ word ∈ words.val, word ∉ shardTools) ∧
        RegistryOnly cache :=
  setup_iff actions words cache none

/-- One action without a use is enough for a rejection, wherever it stands. -/
theorem other_action_rejected (actions : Slice SetupAction) (words : Slice CommandWord) (cache : CacheUse)
    (extra : SetupAction.Other ∈ actions.val) : setup_fault actions words cache ≠ ok none := by
  intro accepted
  exact absurd (((setup_accepted_iff _ _ _).mp accepted).1 _ extra) (by simp [neededActions])

/-- One tool of the shards is enough for a rejection, whichever it is and wherever it stands. -/
theorem shard_tool_rejected (actions : Slice SetupAction) (words : Slice CommandWord) (cache : CacheUse)
    (word : CommandWord) (tool : word ≠ .Other) (named : word ∈ words.val) :
    setup_fault actions words cache ≠ ok none := by
  intro accepted
  have allowed := ((setup_accepted_iff _ _ _).mp accepted).2.1 word named
  cases word <;> simp [shardTools] at allowed tool

/-- A cache at the position of `cargo-build-jobs` or after it is never accepted. -/
theorem late_cache_rejected (cache : CacheUse) (step : CacheStep) (jobs : Std.Usize)
    (cached : step ∈ cache.steps.val) (has : cache.jobs_at = some jobs) (late : jobs.val ≤ step.at.val) :
    registry_cache_fault cache ≠ ok none := by
  intro accepted
  have before := registry_only_keeps ((registry_cache_iff cache none).mp accepted) .AfterBuildJobs
  exact absurd (before step cached jobs has) (Nat.not_lt.mpr late)

private def cacheOf (steps : List CacheStep) (workspaces : List WorkspaceUse) (jobs : Option Std.Usize)
    (hs : steps.length ≤ 2) (hw : workspaces.length ≤ 2) : CacheUse :=
  ⟨Slice.from steps (by scalar_tac), Slice.from workspaces (by scalar_tac), jobs⟩

/-- The rules can be kept, and each of them can be the first one that breaks. -/
theorem every_cache_answer_happens (answer : Option RegistryCacheFault) :
    ∃ cache, registry_cache_fault cache = ok answer := by
  have given : ∃ cache, CacheAnswer cache answer := by
    let good : CacheStep := ⟨2#usize, false, true, false⟩
    rcases answer with _ | (_ | _ | _ | _ | _ | _)
    · refine ⟨cacheOf [good] [⟨1#usize, true⟩] (some 3#usize) (by decide) (by decide), good,
        by simp [cacheOf], ?_⟩
      simp [cacheOf, good, ListsWhatIsBuilt, BeforeBuildJobs]
    · refine ⟨cacheOf [good, good] [] none (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, Keeps]
      · exact absurd low (Nat.not_lt_zero _)
    · refine ⟨cacheOf [good] [⟨1#usize, false⟩] none (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, Keeps, ListsWhatIsBuilt]
      · cases e <;> first | exact absurd low (by decide) | simp [cacheOf, Keeps]
    · refine ⟨cacheOf [good] [] (some 2#usize) (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, good, Keeps, BeforeBuildJobs]
      · cases e <;> first | exact absurd low (by decide) | simp [cacheOf, Keeps, ListsWhatIsBuilt]
    · refine ⟨cacheOf [⟨2#usize, true, true, false⟩] [] none (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, Keeps]
      · cases e <;> first
          | exact absurd low (by decide)
          | simp [cacheOf, Keeps, ListsWhatIsBuilt, BeforeBuildJobs]
    · refine ⟨cacheOf [⟨2#usize, false, false, false⟩] [] none (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, Keeps]
      · cases e <;> first
          | exact absurd low (by decide)
          | simp [cacheOf, Keeps, ListsWhatIsBuilt, BeforeBuildJobs]
    · refine ⟨cacheOf [⟨2#usize, false, true, true⟩] [] none (by decide) (by decide), ?_, fun e low => ?_⟩
      · simp [cacheOf, Keeps]
      · cases e <;> first
          | exact absurd low (by decide)
          | simp [cacheOf, Keeps, ListsWhatIsBuilt, BeforeBuildJobs]
  obtain ⟨cache, meaning⟩ := given
  exact ⟨cache, (registry_cache_iff cache answer).mpr meaning⟩

end workflows_domain.CheckTestsSetup
