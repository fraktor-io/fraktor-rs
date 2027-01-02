// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which forms of `.github/actions/itf-cache-fetch`, `ci.yml` and `main-pr-ci.yml` the command
// `xtask check-workflows` accepts, and which rule it names for the others (#4112).
//
// The logs of CI are public, a fork has no secret, and a build runs code of its dependencies. So the
// action builds without a secret, masks every form of the address, and then gives the address and the
// two read-only keys to the fetch alone. Each job that reads ITF traces calls the action before its
// first test, and nothing else in the two workflows uses the bucket. An edit changes the three files,
// and edits add up until the files are restored. After each of them the command judges the files.
//
// This is a model of its own. `itf_cache_fetch_boundary.qnt` is about the sources that the fetch asks,
// and has no workflow. Not in the model: how the YAML is read, and a key of a step that no rule covers.
// `xtask/tests/workflows/itf_cache_fetch.rs` tests both with weakened files. Another rule of the
// command guards `itf-cache-verify`, and here that job only stands for one that must not fetch.
//
// Pekko: no counterpart.
module itf_cache_fetch_policy_rules {
  // fraktor-added: what a step of the action reads. `Foreign` is any other secret, token or input, such
  // as a write key.
  type Input = Address | KeyId | SecretKey | Foreign

  // fraktor-added: what the masking step hides. `LowerCase` stands for the other three in lower case.
  type Form = Url | Authority | Host | LowerCase

  // fraktor-added: what a step of the action does.
  type Command = Build | Mask | Fetch

  // fraktor-added: one step of the action.
  type ActionStep = {
    command: Command,
    reads: Set[Input],
    hides: Set[Form],
    conditional: bool,
    exports: bool,
    ignoresFailure: bool,
  }

  // fraktor-added: a job of `ci.yml` whose tests read traces.
  type Job = CheckTestsWorkspace | MergeGroupTests | ItfMbt | KernelNoStd

  // fraktor-added: a step of such a job: the reviewed call of the action, a changed one, the command
  // with which the job first reads traces, or other tests.
  type JobStep = FetchCall | ChangedCall | ReadTraces | OtherTests

  // fraktor-added: what the workflows say of the bucket outside the calls of these jobs.
  type Wiring = { writeKey: bool, otherUser: bool, optional: bool, passed: bool }

  // fraktor-added: the three files, as far as the bucket is concerned.
  type Files = {
    optionalInputs: bool, steps: List[ActionStep], jobs: Job -> List[JobStep], wiring: Wiring,
  }

  // fraktor-added: what the command can name as broken.
  type Rule =
    | ActionInputs
    | ActionCredentials
    | ActionMask
    | ActionSteps
    | ActionUnsafe
    | FetchChanged(Job)
    | TestBeforeFetch(Job)
    | NoTraceRead(Job)
    | WriteKeyNamed
    | BucketUsedElsewhere
    | SecretRequired
    | SecretNotPassed

  // fraktor-added: what the command says of the files.
  type Verdict = NotJudged | Accepted | Refused(Rule)

  // fraktor-added: the files, and the verdict on them.
  type Contract = { files: Files, verdict: Verdict }

  // fraktor-added: every form of the address.
  pure val FORMS: Set[Form] = Set(Url, Authority, Host, LowerCase)

  // fraktor-added: every job that has to fetch.
  pure val JOBS: Set[Job] = Set(CheckTestsWorkspace, MergeGroupTests, ItfMbt, KernelNoStd)

  // fraktor-added: what a step has to read, and may read at most.
  pure def needs(command: Command): Set[Input] = match command {
    | Build => Set()
    | Mask => Set(Address)
    | Fetch => Set(Address, KeyId, SecretKey)
  }

  // fraktor-added: every form of the address is certainly hidden when the step at `at` runs.
  pure def hiddenBefore(steps: List[ActionStep], at: int): bool =
    steps.indices().exists(i => and {
      i < at,
      steps[i].command == Mask,
      steps[i].hides == FORMS,
      not(steps[i].conditional),
      not(steps[i].ignoresFailure),
    })

  // fraktor-added: no step gets a secret that it has no use for or hands one on, and only the mask
  // itself sees the address before it is hidden.
  pure def secretsStayHidden(steps: List[ActionStep]): bool =
    steps.indices().forall(at => and {
      steps[at].reads.subseteq(needs(steps[at].command)),
      not(steps[at].exports),
      steps[at].command == Mask or steps[at].reads == Set() or hiddenBefore(steps, at),
    })

  // fraktor-added: every run of the action builds `xtask` and then fetches with what it was given, and a
  // failure is seen.
  pure def everyRunFetches(steps: List[ActionStep]): bool = and {
    steps.indices().exists(at => and {
      steps[at].command == Fetch,
      steps[at].reads == needs(Fetch),
      steps.indices().exists(i => i < at and steps[i].command == Build),
    }),
    steps.indices().forall(at => not(steps[at].conditional) and not(steps[at].ignoresFailure)),
  }

  // fraktor-added: the job reads traces, each of its tests runs behind a reviewed call of the action,
  // and it makes no other call.
  pure def testsFollowFetch(steps: List[JobStep]): bool = and {
    steps.indices().exists(at => steps[at] == ReadTraces),
    steps.indices().forall(at => and {
      steps[at] != ChangedCall,
      steps[at] == FetchCall or steps.indices().exists(i => i < at and steps[i] == FetchCall),
    }),
  }

  // fraktor-added: a fork, which has no secret, can start every job, and a run that has them gets them.
  pure def secretsArrive(files: Files): bool =
    files.optionalInputs and files.wiring.optional and files.wiring.passed

  // fraktor-added: what has to be true of every run of files that were accepted.
  pure def runsAreSafe(files: Files): bool = and {
    secretsStayHidden(files.steps),
    everyRunFetches(files.steps),
    JOBS.forall(job => testsFollowFetch(files.jobs.get(job))),
    secretsArrive(files),
    not(files.wiring.writeKey),
    not(files.wiring.otherUser),
  }

  // fraktor-added: the command accepts files with safe runs, and refuses all others.
  pure def contractHolds(c: Contract): bool = match c.verdict {
    | NotJudged => true
    | Accepted => runsAreSafe(c.files)
    | Refused(rule) => not(runsAreSafe(c.files))
  }
}

module itf_cache_fetch_policy_boundary {
  import itf_cache_fetch_policy_rules.*

  // fraktor-added: the action as it was reviewed.
  pure val REVIEWED_ACTION: List[ActionStep] = [
    {
      command: Build, reads: Set(), hides: Set(),
      conditional: false, exports: false, ignoresFailure: false,
    },
    {
      command: Mask, reads: Set(Address), hides: FORMS,
      conditional: false, exports: false, ignoresFailure: false,
    },
    {
      command: Fetch, reads: Set(Address, KeyId, SecretKey), hides: Set(),
      conditional: false, exports: false, ignoresFailure: false,
    },
  ]

  // fraktor-added: the three files as they were reviewed.
  pure val REVIEWED: Files = {
    optionalInputs: true,
    steps: REVIEWED_ACTION,
    jobs: JOBS.mapBy(job => [FetchCall, ReadTraces]),
    wiring: { writeKey: false, otherUser: false, optional: true, passed: true },
  }

  // fraktor-added: the rules in the order in which the command looks at them.
  pure val RULES: List[Rule] = [
    ActionInputs, ActionCredentials, ActionMask, ActionSteps, ActionUnsafe,
    FetchChanged(CheckTestsWorkspace), TestBeforeFetch(CheckTestsWorkspace),
    NoTraceRead(CheckTestsWorkspace),
    FetchChanged(MergeGroupTests), TestBeforeFetch(MergeGroupTests), NoTraceRead(MergeGroupTests),
    FetchChanged(ItfMbt), TestBeforeFetch(ItfMbt), NoTraceRead(ItfMbt),
    FetchChanged(KernelNoStd), TestBeforeFetch(KernelNoStd), NoTraceRead(KernelNoStd),
    WriteKeyNamed, BucketUsedElsewhere, SecretRequired, SecretNotPassed,
  ]

  // fraktor-added: each edit of the action, with the rule that it breaks in the reviewed files.
  pure val ACTION_CASES: List[{ edit: Edit, rule: Rule }] = [
    { edit: RequireInput(Address), rule: ActionInputs },
    { edit: RequireInput(SecretKey), rule: ActionInputs },
    { edit: ReadInput({ command: Build, input: Address }), rule: ActionCredentials },
    { edit: ReadInput({ command: Build, input: KeyId }), rule: ActionCredentials },
    { edit: ReadInput({ command: Build, input: SecretKey }), rule: ActionCredentials },
    { edit: ReadInput({ command: Mask, input: SecretKey }), rule: ActionCredentials },
    { edit: ReadInput({ command: Fetch, input: Foreign }), rule: ActionCredentials },
    { edit: ForgetInput(Address), rule: ActionCredentials },
    { edit: ForgetInput(KeyId), rule: ActionCredentials },
    { edit: MaskLast, rule: ActionCredentials },
    { edit: DropStep(Mask), rule: ActionCredentials },
    { edit: ShowForm(Url), rule: ActionMask },
    { edit: ShowForm(Authority), rule: ActionMask },
    { edit: ShowForm(Host), rule: ActionMask },
    { edit: ShowForm(LowerCase), rule: ActionMask },
    { edit: DropStep(Build), rule: ActionSteps },
    { edit: DropStep(Fetch), rule: ActionSteps },
    { edit: AddCondition(Build), rule: ActionSteps },
    { edit: AddCondition(Mask), rule: ActionSteps },
    { edit: AddCondition(Fetch), rule: ActionSteps },
    { edit: ExportAddress, rule: ActionUnsafe },
    { edit: IgnoreFailure(Mask), rule: ActionUnsafe },
    { edit: IgnoreFailure(Fetch), rule: ActionUnsafe },
  ]

  // fraktor-added: each edit of a job that reads traces, with the rule that it breaks.
  pure val JOB_CASES: List[{ edit: Edit, rule: Rule }] = [
    { edit: DropFetch(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
    { edit: DropFetch(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
    { edit: DropFetch(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
    { edit: DropFetch(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
    { edit: FetchLast(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
    { edit: FetchLast(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
    { edit: FetchLast(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
    { edit: FetchLast(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
    { edit: TestFirst(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
    { edit: TestFirst(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
    { edit: ChangeCall(CheckTestsWorkspace), rule: FetchChanged(CheckTestsWorkspace) },
    { edit: ChangeCall(MergeGroupTests), rule: FetchChanged(MergeGroupTests) },
    { edit: ChangeCall(ItfMbt), rule: FetchChanged(ItfMbt) },
    { edit: ChangeCall(KernelNoStd), rule: FetchChanged(KernelNoStd) },
    { edit: RenameRead(CheckTestsWorkspace), rule: NoTraceRead(CheckTestsWorkspace) },
    { edit: RenameRead(MergeGroupTests), rule: NoTraceRead(MergeGroupTests) },
    { edit: RenameRead(ItfMbt), rule: NoTraceRead(ItfMbt) },
    { edit: RenameRead(KernelNoStd), rule: NoTraceRead(KernelNoStd) },
  ]

  // fraktor-added: each edit of the wiring, with the rule that it breaks.
  pure val WIRING_CASES: List[{ edit: Edit, rule: Rule }] = [
    { edit: NameWriteKey(Called), rule: WriteKeyNamed },
    { edit: NameWriteKey(Caller), rule: WriteKeyNamed },
    { edit: CallInVerify, rule: BucketUsedElsewhere },
    { edit: ReadBesideCall, rule: BucketUsedElsewhere },
    { edit: RequireSecret(Address), rule: SecretRequired },
    { edit: RequireSecret(KeyId), rule: SecretRequired },
    { edit: RequireSecret(SecretKey), rule: SecretRequired },
    { edit: WithholdSecret(Address), rule: SecretNotPassed },
    { edit: WithholdSecret(KeyId), rule: SecretNotPassed },
    { edit: WithholdSecret(SecretKey), rule: SecretNotPassed },
  ]

  // fraktor-added: every edit.
  pure val EDITS: Set[Edit] = Set(ACTION_CASES, JOB_CASES, WIRING_CASES)
    .map(cases => cases.indices().map(i => cases[i].edit)).flatten()

  // fraktor-added: `ci.yml`, which is called, or `main-pr-ci.yml`, which calls it.
  type Workflow = Called | Caller

  // fraktor-added: one change of the files. `ReadInput` also gives a step back what it has to read.
  // `CallInVerify` calls the action in `itf-cache-verify`, and `ReadBesideCall` reads the address in
  // another step of a job that fetches.
  type Edit =
    | RequireInput(Input)
    | ReadInput({ command: Command, input: Input })
    | ForgetInput(Input)
    | MaskLast
    | DropStep(Command)
    | ShowForm(Form)
    | AddCondition(Command)
    | ExportAddress
    | IgnoreFailure(Command)
    | DropFetch(Job)
    | FetchLast(Job)
    | TestFirst(Job)
    | ChangeCall(Job)
    | RenameRead(Job)
    | NameWriteKey(Workflow)
    | CallInVerify
    | ReadBesideCall
    | RequireSecret(Input)
    | WithholdSecret(Input)

  // fraktor-added: one record, whose contract holds the files and the verdict.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Change({ edit: Edit })
    | Check
    | Restore
    | MutantAcceptLateMask
    | MutantAcceptLeakedKey
    | MutantAcceptLateFetch

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the reviewed files, which nobody has judged yet.
  pure val initial: State = { seen: { files: REVIEWED, verdict: NotJudged } }

  // fraktor-added: the steps of the action with this command go through `change`.
  pure def changeSteps(steps: List[ActionStep], command: Command, change: ActionStep => ActionStep): List[ActionStep] =
    steps.foldl([], (done, each) => done.append(if (each.command == command) change(each) else each))

  // fraktor-added: the edit of the action. The steps are named by their commands.
  pure def editedAction(steps: List[ActionStep], edit: Edit): List[ActionStep] = match edit {
    | ReadInput(read) =>
        changeSteps(steps, read.command, s => { ...s, reads: s.reads.union(Set(read.input)) })
    | ForgetInput(input) =>
        changeSteps(steps, Fetch, s => { ...s, reads: s.reads.exclude(Set(input)) })
    | MaskLast => steps.select(s => s.command != Mask).concat(steps.select(s => s.command == Mask))
    | DropStep(command) => steps.select(s => s.command != command)
    | ShowForm(form) => changeSteps(steps, Mask, s => { ...s, hides: s.hides.exclude(Set(form)) })
    | AddCondition(command) => changeSteps(steps, command, s => { ...s, conditional: true })
    | ExportAddress => changeSteps(steps, Mask, s => { ...s, exports: true })
    | IgnoreFailure(command) => changeSteps(steps, command, s => { ...s, ignoresFailure: true })
    | _ => steps
  }

  // fraktor-added: every step `old` of a job becomes `new`.
  pure def renamed(steps: List[JobStep], old: JobStep, new: JobStep): List[JobStep] =
    steps.foldl([], (done, each) => done.append(if (each == old) new else each))

  // fraktor-added: the edit of the jobs. A test that is put first is put there once.
  pure def editedJobs(jobs: Job -> List[JobStep], edit: Edit): Job -> List[JobStep] = match edit {
    | DropFetch(job) => jobs.setBy(job, steps => steps.select(s => s != FetchCall))
    | FetchLast(job) => jobs.setBy(job, steps =>
        steps.select(s => s != FetchCall).concat(steps.select(s => s == FetchCall)))
    | TestFirst(job) => jobs.setBy(job, steps =>
        if (steps[0] == OtherTests) steps else [OtherTests].concat(steps))
    | ChangeCall(job) => jobs.setBy(job, steps => renamed(steps, FetchCall, ChangedCall))
    | RenameRead(job) => jobs.setBy(job, steps => renamed(steps, ReadTraces, OtherTests))
    | _ => jobs
  }

  // fraktor-added: the edit of the wiring.
  pure def editedWiring(wiring: Wiring, edit: Edit): Wiring = match edit {
    | NameWriteKey(workflow) => { ...wiring, writeKey: true }
    | CallInVerify => { ...wiring, otherUser: true }
    | ReadBesideCall => { ...wiring, otherUser: true }
    | RequireSecret(input) => { ...wiring, optional: false }
    | WithholdSecret(input) => { ...wiring, passed: false }
    | _ => wiring
  }

  // fraktor-added: the files after the edit.
  pure def edited(files: Files, edit: Edit): Files = {
    optionalInputs: match edit {
      | RequireInput(input) => false
      | _ => files.optionalInputs
    },
    steps: editedAction(files.steps, edit),
    jobs: editedJobs(files.jobs, edit),
    wiring: editedWiring(files.wiring, edit),
  }

  // fraktor-added: one pass over the action: each step reads exactly what it needs, and none but a mask
  // reads anything before a mask.
  pure def credentialsAreMasked(steps: List[ActionStep]): bool =
    steps.foldl({ masked: false, kept: true }, (pass, each) => {
      masked: pass.masked or each.command == Mask,
      kept: and {
        pass.kept,
        each.reads == needs(each.command),
        each.command == Mask or pass.masked or each.reads == Set(),
      },
    }).kept

  // fraktor-added: one pass over a job: no test before the first reviewed call.
  pure def fetchesBeforeTests(steps: List[JobStep]): bool =
    steps.foldl({ fetched: false, kept: true }, (pass, each) => {
      fetched: pass.fetched or each == FetchCall,
      kept: pass.kept and (pass.fetched or not(each.in(Set(ReadTraces, OtherTests)))),
    }).kept

  // fraktor-added: the action runs its three commands in this order, and nothing else.
  pure def stepsAreReviewed(steps: List[ActionStep]): bool =
    steps.length() == 3 and steps[0].command == Build and steps[1].command == Mask and
      steps[2].command == Fetch and steps.indices().forall(i => not(steps[i].conditional))

  // fraktor-added: the files keep this rule.
  pure def keeps(files: Files, rule: Rule): bool = match rule {
    | ActionInputs => files.optionalInputs
    | ActionCredentials => credentialsAreMasked(files.steps)
    | ActionMask => files.steps.indices().forall(i =>
        files.steps[i].command == Mask implies files.steps[i].hides == FORMS)
    | ActionSteps => stepsAreReviewed(files.steps)
    | ActionUnsafe => files.steps.indices().forall(i =>
        not(files.steps[i].exports) and not(files.steps[i].ignoresFailure))
    | FetchChanged(job) => files.jobs.get(job).indices().forall(i => files.jobs.get(job)[i] != ChangedCall)
    | TestBeforeFetch(job) => fetchesBeforeTests(files.jobs.get(job))
    | NoTraceRead(job) => files.jobs.get(job).indices().exists(i => files.jobs.get(job)[i] == ReadTraces)
    | WriteKeyNamed => not(files.wiring.writeKey)
    | BucketUsedElsewhere => not(files.wiring.otherUser)
    | SecretRequired => files.wiring.optional
    | SecretNotPassed => files.wiring.passed
  }

  // fraktor-added: the command names the first broken rule.
  pure def verdictOn(files: Files): Verdict =
    RULES.foldl(Accepted, (verdict, rule) =>
      if (verdict == Accepted and not(keeps(files, rule))) Refused(rule) else verdict)

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: somebody edits one of the files. An edit that changes nothing is none.
  action change(edit: Edit): bool = all {
    edited(state.seen.files, edit) != state.seen.files,
    state' = { seen: { files: edited(state.seen.files, edit), verdict: NotJudged } },
    lastAction' = Change({ edit: edit }),
  }

  // fraktor-added: `xtask check-workflows` judges the files.
  action check: bool = all {
    state.seen.verdict == NotJudged,
    state' = { seen: { ...state.seen, verdict: verdictOn(state.seen.files) } },
    lastAction' = Check,
  }

  // fraktor-added: the files are as they were reviewed again.
  action restore: bool = all {
    state.seen.verdict != NotJudged,
    state' = initial,
    lastAction' = Restore,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet edit = EDITS.oneOf()
    any { change(edit), check, restore }
  }

  // fraktor-added: negative control, a command that does not look at the order of mask and fetch.
  action mutantAcceptLateMask: bool = all {
    not(credentialsAreMasked(state.seen.files.steps)),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLateMask,
  }

  // fraktor-added: negative control, a command that lets the build read a key, or a write key pass.
  action mutantAcceptLeakedKey: bool = all {
    state.seen.files.wiring.writeKey or state.seen.files.steps[0].reads != Set(),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLeakedKey,
  }

  // fraktor-added: negative control, a command that does not look at the order of fetch and tests.
  action mutantAcceptLateFetch: bool = all {
    JOBS.exists(job => not(fetchesBeforeTests(state.seen.files.jobs.get(job)))),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLateFetch,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: the reviewed files are accepted.
  run reviewedFilesTest = init.then(check).expect(state.seen.verdict == Accepted and invariant)

  // fraktor-added: each edit of the action alone is refused for its own rule.
  run eachActionEditTest = init.then(ACTION_CASES.length().reps(i =>
    change(ACTION_CASES[i].edit)
      .then(check).expect(state.seen.verdict == Refused(ACTION_CASES[i].rule) and invariant)
      .then(restore)))

  // fraktor-added: each edit of a job alone is refused for its own rule and with the name of the job.
  run eachJobEditTest = init.then(JOB_CASES.length().reps(i =>
    change(JOB_CASES[i].edit)
      .then(check).expect(state.seen.verdict == Refused(JOB_CASES[i].rule) and invariant)
      .then(restore)))

  // fraktor-added: each edit of the wiring alone is refused for its own rule.
  run eachWiringEditTest = init.then(WIRING_CASES.length().reps(i =>
    change(WIRING_CASES[i].edit)
      .then(check).expect(state.seen.verdict == Refused(WIRING_CASES[i].rule) and invariant)
      .then(restore)))

  // fraktor-added: with several broken rules the command names the first one: the action comes before the
  // jobs, and the jobs come before the wiring. The restored files are accepted, and a build with a key is
  // refused although the mask is where it was.
  run firstBrokenRuleTest = init
    .then(change(NameWriteKey(Called)))
    .then(check).expect(state.seen.verdict == Refused(WriteKeyNamed) and invariant)
    .then(change(FetchLast(KernelNoStd)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(KernelNoStd)) and invariant)
    .then(change(MaskLast))
    .then(check).expect(state.seen.verdict == Refused(ActionCredentials) and invariant)
    .then(restore).then(check).expect(state.seen.verdict == Accepted and invariant)
    .then(change(ReadInput({ command: Build, input: KeyId })))
    .then(check).expect(state.seen.verdict == Refused(ActionCredentials) and invariant)

  // fraktor-added: a key that the fetch lost and got back leaves the reviewed files.
  run returnedKeyTest = init
    .then(change(ForgetInput(KeyId)))
    .then(check).expect(state.seen.verdict == Refused(ActionCredentials) and invariant)
    .then(change(ReadInput({ command: Fetch, input: KeyId })))
    .expect(state.seen.files == REVIEWED)
    .then(check).expect(state.seen.verdict == Accepted and invariant)

  // fraktor-added: the first negative control gives the fetch its secrets before the address is hidden.
  run mutantAcceptLateMaskTest = init
    .then(change(MaskLast)).then(mutantAcceptLateMask)
    .expect(not(secretsStayHidden(state.seen.files.steps)) and not(invariant))

  // fraktor-added: the second negative control gives a key to the build, or names a write key.
  run mutantAcceptLeakedKeyTest = init
    .then(change(ReadInput({ command: Build, input: KeyId }))).then(mutantAcceptLeakedKey)
    .expect(not(secretsStayHidden(state.seen.files.steps)) and not(invariant))
    .then(restore).then(change(NameWriteKey(Called))).then(mutantAcceptLeakedKey)
    .expect(secretsStayHidden(state.seen.files.steps) and not(invariant))

  // fraktor-added: the third negative control reads traces that no step has fetched.
  run mutantAcceptLateFetchTest = init
    .then(change(FetchLast(KernelNoStd))).then(mutantAcceptLateFetch)
    .expect(not(testsFollowFetch(state.seen.files.jobs.get(KernelNoStd))) and not(invariant))
}
