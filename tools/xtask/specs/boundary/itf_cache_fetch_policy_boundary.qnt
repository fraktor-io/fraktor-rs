// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which forms of `.github/actions/itf-cache-fetch` and of the workflows the command
// `xtask check-workflows` accepts, and which rule it names for the others (#4112).
//
// The logs of CI are public, a fork has no secret, and a build runs code of its dependencies. So the
// action builds without a secret, masks every form of the address, and then gives the address and the
// two read-only keys to the fetch alone. The fetch leaves the traces that no source has to two more
// steps (#4205): one installs Quint, which runs code of packages, and the last one generates the traces
// or fails. Neither gets a secret. Each job that reads ITF traces calls the action before its first
// test. A job on a runner of GitHub passes no secret. A job that the routing table sends to a self-hosted
// runner passes the three read-only ones, in expressions that are empty when it runs on one of GitHub
// after all. Nothing else in the workflows uses the bucket. An edit changes the files, and edits add up
// until the files are restored. After each of them the command judges the files.
//
// The files are kept as facts and not as lists of steps: which of the five steps are there, what each
// of them reads, whether the mask still stands before the fetch, and whether the call of a job stands
// before its tests. No edit needs more, and `quint verify` stays fast.
//
// The command judges each job alone and with the same rules. So the state holds one job that edits have
// changed, whichever it is, and every other job is as it was reviewed. The number of jobs adds nothing to
// a state. Two changed jobs at once are not in the model: `xtask/tests/workflows/itf_cache_fetch.rs` tests
// that the command refuses them.
//
// This is a model of its own. `itf_cache_fetch_boundary.qnt` is about the sources that the fetch asks,
// and has no workflow. Not in the model: how the YAML is read, and a key of a step that no rule covers.
// `xtask/tests/workflows/itf_cache_fetch.rs` tests both with weakened files.
//
// Pekko: no counterpart.
module itf_cache_fetch_policy_rules {
  // fraktor-added: what a step of the action reads. `Foreign` is any other secret, token or input, such
  // as a write key.
  type Input = Address | KeyId | SecretKey | Foreign

  // fraktor-added: what the masking step hides. `LowerCase` stands for the other three in lower case.
  type Form = Url | Authority | Host | LowerCase

  // fraktor-added: what a step of the action does.
  type Command = Build | Mask | Fetch | Install | Generate

  // fraktor-added: one step of the action. A step that is not there reads nothing.
  type ActionStep = {
    present: bool,
    address: bool,
    keyId: bool,
    secretKey: bool,
    foreign: bool,
    conditional: bool,
    exports: bool,
    ignoresFailure: bool,
  }

  // fraktor-added: the forms of the address that the masking step hides.
  type Hidden = { url: bool, authority: bool, host: bool, lowerCase: bool }

  // fraktor-added: a job whose tests read traces. The first eight are in `ci.yml`.
  type Job =
    | CheckTestsWorkspace
    | MergeGroupTests
    | ItfMbt
    | KernelNoStd
    | ItfCacheVerify
    | CheckLints
    | CheckTools
    | Quint
    | LinuxCoverage
    | MutantsBaseline
    | MutantsShards
    | IgnoredTests

  // fraktor-added: where a job runs: always on a runner of GitHub, or where the routing table sends it.
  type Runner = GitHub | Routed

  // fraktor-added: the secrets that a job passes to the action: none, or the three read-only ones, each
  // for a self-hosted runner alone.
  type Passed = Nothing | ReadOnly

  // fraktor-added: such a job: it calls the action in its reviewed form but for the secrets, what it
  // passes in that call, that call stands before every test, it calls the action in another form, and it
  // has the command with which it first reads traces.
  type JobState = {
    hasFetch: bool, passes: Passed, fetchBeforeTests: bool, fetchChanged: bool, hasReadTraces: bool,
  }

  // fraktor-added: what the workflows say of the bucket outside the calls of these jobs.
  type Wiring = { writeKey: bool, otherUser: bool, optional: bool, passed: bool }

  // fraktor-added: the files, as far as the bucket is concerned. `job` is the one job that may differ from
  // its reviewed form, and `jobState` is its state. The build is always the first step that is there, and
  // installing and generating come last, so the one order that can change is that of mask and fetch.
  type Files = {
    optionalInputs: bool,
    build: ActionStep,
    mask: ActionStep,
    fetch: ActionStep,
    install: ActionStep,
    generate: ActionStep,
    maskBeforeFetch: bool,
    hidden: Hidden,
    job: Job,
    jobState: JobState,
    wiring: Wiring,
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

  // fraktor-added: every form of the address is certainly hidden when the fetch runs.
  pure def addressIsHidden(files: Files): bool = and {
    files.mask.present,
    files.maskBeforeFetch,
    not(files.mask.conditional),
    not(files.mask.ignoresFailure),
    files.hidden.url and files.hidden.authority and files.hidden.host and files.hidden.lowerCase,
  }

  // fraktor-added: the step has the address or a secret.
  pure def readsAnything(step: ActionStep): bool =
    step.address or step.keyId or step.secretKey or step.foreign

  // fraktor-added: no step gets a secret that it has no use for or hands one on, and only the mask
  // itself sees the address before it is hidden.
  pure def secretsStayHidden(files: Files): bool = and {
    not(readsAnything(files.build)),
    not(files.mask.keyId or files.mask.secretKey or files.mask.foreign),
    not(files.fetch.foreign),
    not(readsAnything(files.install) or readsAnything(files.generate)),
    not(files.build.exports or files.mask.exports or files.fetch.exports),
    readsAnything(files.fetch) implies addressIsHidden(files),
  }

  // fraktor-added: the step runs in every run, and its failure is seen.
  pure def alwaysRuns(step: ActionStep): bool =
    step.present and not(step.conditional) and not(step.ignoresFailure)

  // fraktor-added: every run of the action builds `xtask` and then fetches with what it was given. The
  // fetch passes although a trace is missing, so the last step has to generate it or to fail. Its
  // reviewed condition is that a trace is missing, and `conditional` stands for any other one.
  pure def everyRunFetches(files: Files): bool = and {
    alwaysRuns(files.build),
    alwaysRuns(files.fetch),
    alwaysRuns(files.install),
    alwaysRuns(files.generate),
    files.fetch.address and files.fetch.keyId and files.fetch.secretKey,
  }

  // fraktor-added: where this job runs.
  pure def runnerOf(job: Job): Runner = match job {
    | CheckTestsWorkspace => Routed
    | MergeGroupTests => Routed
    | ItfMbt => Routed
    | KernelNoStd => Routed
    | ItfCacheVerify => GitHub
    | CheckLints => Routed
    | CheckTools => Routed
    | Quint => Routed
    | LinuxCoverage => GitHub
    | MutantsBaseline => GitHub
    | MutantsShards => GitHub
    | IgnoredTests => GitHub
  }

  // fraktor-added: what a job has to pass: nothing on a runner of GitHub, which others than the project
  // operate, and elsewhere what the bucket asks for.
  pure def duePasses(job: Job): Passed = if (runnerOf(job) == GitHub) Nothing else ReadOnly

  // fraktor-added: a job as it was reviewed.
  pure def reviewedJob(job: Job): JobState = {
    hasFetch: true,
    passes: duePasses(job),
    fetchBeforeTests: true,
    fetchChanged: false,
    hasReadTraces: true,
  }

  // fraktor-added: the job reads traces, each of its tests runs behind a reviewed call of the action with
  // the secrets that are due, and it makes no other call.
  pure def testsFollowFetch(job: Job, now: JobState): bool = and {
    now.hasReadTraces,
    now.hasFetch and now.fetchBeforeTests and not(now.fetchChanged),
    now.passes == duePasses(job),
  }

  // fraktor-added: a fork, which has no secret, can start every job, and a run that has them gets them.
  pure def secretsArrive(files: Files): bool =
    files.optionalInputs and files.wiring.optional and files.wiring.passed

  // fraktor-added: what has to be true of every run of files that were accepted.
  pure def runsAreSafe(files: Files): bool = and {
    secretsStayHidden(files),
    everyRunFetches(files),
    testsFollowFetch(files.job, files.jobState),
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

  // fraktor-added: a step that is not there.
  pure val NO_STEP: ActionStep = {
    present: false, address: false, keyId: false, secretKey: false, foreign: false,
    conditional: false, exports: false, ignoresFailure: false,
  }

  // fraktor-added: the files as they were reviewed. No job is changed, so which one `job` names says
  // nothing.
  pure val REVIEWED: Files = {
    optionalInputs: true,
    build: { ...NO_STEP, present: true },
    mask: { ...NO_STEP, present: true, address: true },
    fetch: { ...NO_STEP, present: true, address: true, keyId: true, secretKey: true },
    install: { ...NO_STEP, present: true },
    generate: { ...NO_STEP, present: true },
    maskBeforeFetch: true,
    hidden: { url: true, authority: true, host: true, lowerCase: true },
    job: CheckTestsWorkspace,
    jobState: reviewedJob(CheckTestsWorkspace),
    wiring: { writeKey: false, otherUser: false, optional: true, passed: true },
  }

  // fraktor-added: `ci.yml`, which is called, or `main-pr-ci.yml`, which calls it.
  type Workflow = Called | Caller

  // fraktor-added: one change of the files. `ReadInput` also gives a step back what it has to read.
  // `SwapSecrets` gives the call the secrets on a runner of GitHub and takes them from a routed job.
  // `ReadBesideCall` reads the address in another step of a job that fetches.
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
    | SwapSecrets(Job)
    | RenameRead(Job)
    | NameWriteKey(Workflow)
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
    | MutantAcceptHostedSecret

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the reviewed files, which nobody has judged yet.
  pure val initial: State = { seen: { files: REVIEWED, verdict: NotJudged } }

  // fraktor-added: the step of the action with this command goes through `update`, if it is there.
  pure def onStep(files: Files, command: Command, update: ActionStep => ActionStep): Files = {
    ...files,
    build: if (command == Build and files.build.present) update(files.build) else files.build,
    mask: if (command == Mask and files.mask.present) update(files.mask) else files.mask,
    fetch: if (command == Fetch and files.fetch.present) update(files.fetch) else files.fetch,
    install: if (command == Install and files.install.present) update(files.install) else files.install,
    generate:
      if (command == Generate and files.generate.present) update(files.generate) else files.generate,
  }

  // fraktor-added: an input of the action gets no default.
  pure def inputRequired(files: Files): Files = { ...files, optionalInputs: false }

  // fraktor-added: the step reads this input as well.
  pure def inputRead(files: Files, command: Command, input: Input): Files =
    onStep(files, command, s => {
      ...s,
      address: s.address or input == Address,
      keyId: s.keyId or input == KeyId,
      secretKey: s.secretKey or input == SecretKey,
      foreign: s.foreign or input == Foreign,
    })

  // fraktor-added: the fetch does not read this input any more.
  pure def inputForgotten(files: Files, input: Input): Files =
    onStep(files, Fetch, s => {
      ...s,
      address: s.address and input != Address,
      keyId: s.keyId and input != KeyId,
      secretKey: s.secretKey and input != SecretKey,
    })

  // fraktor-added: the action loses this step.
  pure def stepDropped(files: Files, command: Command): Files =
    onStep(files, command, s => NO_STEP)

  // fraktor-added: the step gets a condition.
  pure def conditionAdded(files: Files, command: Command): Files =
    onStep(files, command, s => { ...s, conditional: true })

  // fraktor-added: the masking step writes the address for later steps.
  pure def addressExported(files: Files): Files =
    onStep(files, Mask, s => { ...s, exports: true })

  // fraktor-added: the action goes on after a failure of this step.
  pure def failureIgnored(files: Files, command: Command): Files =
    onStep(files, command, s => { ...s, ignoresFailure: true })

  // fraktor-added: the mask goes behind the fetch, if both are there.
  pure def maskedLast(files: Files): Files =
    { ...files, maskBeforeFetch: files.maskBeforeFetch and not(files.mask.present and files.fetch.present) }

  // fraktor-added: the masking step, if it is there, leaves this form visible.
  pure def formShown(files: Files, form: Form): Files = {
    ...files,
    hidden: {
      url: files.hidden.url and not(files.mask.present and form == Url),
      authority: files.hidden.authority and not(files.mask.present and form == Authority),
      host: files.hidden.host and not(files.mask.present and form == Host),
      lowerCase: files.hidden.lowerCase and not(files.mask.present and form == LowerCase),
    },
  }

  // fraktor-added: this job goes through `update`. Another job that is already changed stays the only one,
  // and then nothing happens.
  pure def onJob(files: Files, job: Job, update: JobState => JobState): Files = {
    val now = if (job == files.job) files.jobState else reviewedJob(job)
    if (job == files.job or files.jobState == reviewedJob(files.job))
      { ...files, job: job, jobState: update(now) }
    else files
  }

  // fraktor-added: the job loses its reviewed call. `changed` says that another call takes its place.
  pure def callRemoved(files: Files, job: Job, changed: bool): Files =
    onJob(files, job, j => {
      ...j,
      hasFetch: false,
      fetchBeforeTests: false,
      fetchChanged: j.fetchChanged or (changed and j.hasFetch),
    })

  // fraktor-added: the call passes the secrets of the other kind of runner, if it is there.
  pure def secretsSwapped(files: Files, job: Job): Files =
    onJob(files, job, j => {
      ...j,
      passes: if (not(j.hasFetch)) j.passes else if (j.passes == Nothing) ReadOnly else Nothing,
    })

  // fraktor-added: a test of the job stands before its call.
  pure def callLate(files: Files, job: Job): Files =
    onJob(files, job, j => { ...j, fetchBeforeTests: false })

  // fraktor-added: the command with which the job first reads traces becomes another one.
  pure def readRenamed(files: Files, job: Job): Files =
    onJob(files, job, j => { ...j, hasReadTraces: false })

  // fraktor-added: one of the workflows names a write key of the bucket.
  pure def writeKeyNamed(files: Files): Files =
    { ...files, wiring: { ...files.wiring, writeKey: true } }

  // fraktor-added: something else than the calls of these jobs uses the bucket.
  pure def bucketUsed(files: Files): Files =
    { ...files, wiring: { ...files.wiring, otherUser: true } }

  // fraktor-added: `ci.yml` asks for a secret that a fork does not have.
  pure def secretRequired(files: Files): Files =
    { ...files, wiring: { ...files.wiring, optional: false } }

  // fraktor-added: `main-pr-ci.yml` does not pass a secret.
  pure def secretWithheld(files: Files): Files =
    { ...files, wiring: { ...files.wiring, passed: false } }

  // fraktor-added: the files after the edit.
  pure def edited(files: Files, edit: Edit): Files = match edit {
    | RequireInput(input) => inputRequired(files)
    | ReadInput(read) => inputRead(files, read.command, read.input)
    | ForgetInput(input) => inputForgotten(files, input)
    | MaskLast => maskedLast(files)
    | DropStep(command) => stepDropped(files, command)
    | ShowForm(form) => formShown(files, form)
    | AddCondition(command) => conditionAdded(files, command)
    | ExportAddress => addressExported(files)
    | IgnoreFailure(command) => failureIgnored(files, command)
    | DropFetch(job) => callRemoved(files, job, false)
    | FetchLast(job) => callLate(files, job)
    | TestFirst(job) => callLate(files, job)
    | ChangeCall(job) => callRemoved(files, job, true)
    | SwapSecrets(job) => secretsSwapped(files, job)
    | RenameRead(job) => readRenamed(files, job)
    | NameWriteKey(workflow) => writeKeyNamed(files)
    | ReadBesideCall => bucketUsed(files)
    | RequireSecret(input) => secretRequired(files)
    | WithholdSecret(input) => secretWithheld(files)
  }

  // fraktor-added: each step reads exactly what it needs, and the fetch stands behind a mask.
  pure def credentialsAreMasked(files: Files): bool = and {
    not(readsAnything(files.build) or readsAnything(files.install) or readsAnything(files.generate)),
    files.mask.present implies
      files.mask.address and not(files.mask.keyId or files.mask.secretKey or files.mask.foreign),
    files.fetch.present implies and {
      files.fetch.address and files.fetch.keyId and files.fetch.secretKey,
      not(files.fetch.foreign),
      files.mask.present and files.maskBeforeFetch,
    },
  }

  // fraktor-added: a masking step hides every form.
  pure def masksAreComplete(files: Files): bool = files.mask.present implies
    files.hidden.url and files.hidden.authority and files.hidden.host and files.hidden.lowerCase

  // fraktor-added: the action has its five commands in this order, each under its reviewed condition.
  pure def stepsAreReviewed(files: Files): bool = and {
    files.build.present and files.mask.present and files.fetch.present,
    files.install.present and files.generate.present,
    files.maskBeforeFetch,
    not(files.build.conditional or files.mask.conditional or files.fetch.conditional),
    not(files.install.conditional or files.generate.conditional),
  }

  // fraktor-added: no step hands the address on or goes on after a failure.
  pure def stepsAreSafe(files: Files): bool = and {
    not(files.build.exports or files.mask.exports or files.fetch.exports),
    not(files.build.ignoresFailure or files.mask.ignoresFailure or files.fetch.ignoresFailure),
    not(files.install.ignoresFailure or files.generate.ignoresFailure),
  }

  // fraktor-added: the job calls the action in a form that was not reviewed for where it runs.
  pure def callIsChanged(files: Files): bool =
    files.jobState.fetchChanged or
      (files.jobState.hasFetch and files.jobState.passes != reviewedJob(files.job).passes)

  // fraktor-added: the command names the first broken rule: of the action, then of the changed job, and
  // then of the wiring.
  pure def verdictOn(files: Files): Verdict =
    if (not(files.optionalInputs)) Refused(ActionInputs)
    else if (not(credentialsAreMasked(files))) Refused(ActionCredentials)
    else if (not(masksAreComplete(files))) Refused(ActionMask)
    else if (not(stepsAreReviewed(files))) Refused(ActionSteps)
    else if (not(stepsAreSafe(files))) Refused(ActionUnsafe)
    else if (callIsChanged(files)) Refused(FetchChanged(files.job))
    else if (not(files.jobState.fetchBeforeTests)) Refused(TestBeforeFetch(files.job))
    else if (not(files.jobState.hasReadTraces)) Refused(NoTraceRead(files.job))
    else if (files.wiring.writeKey) Refused(WriteKeyNamed)
    else if (files.wiring.otherUser) Refused(BucketUsedElsewhere)
    else if (not(files.wiring.optional)) Refused(SecretRequired)
    else if (not(files.wiring.passed)) Refused(SecretNotPassed)
    else Accepted

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: somebody made this edit, which left these files. One that changes nothing is none.
  action leave(files: Files, edit: Edit): bool = {
    val after = files
    all {
      after != state.seen.files,
      state' = { seen: { files: after, verdict: NotJudged } },
      lastAction' = Change({ edit: edit }),
    }
  }

  // fraktor-added: somebody edits one of the files.
  action change(edit: Edit): bool = leave(edited(state.seen.files, edit), edit)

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

  // fraktor-added: any edit of the action. It draws the arguments of an edit and not the edit itself,
  // which keeps `quint verify` fast.
  action changeAction: bool = {
    nondet command = Set(Build, Mask, Fetch, Install, Generate).oneOf()
    nondet own = Set(Address, KeyId, SecretKey).oneOf()
    nondet input = Set(Address, KeyId, SecretKey, Foreign).oneOf()
    nondet form = Set(Url, Authority, Host, LowerCase).oneOf()
    any {
      leave(inputRequired(state.seen.files), RequireInput(own)),
      leave(inputRead(state.seen.files, command, input), ReadInput({ command: command, input: input })),
      leave(inputForgotten(state.seen.files, own), ForgetInput(own)),
      leave(maskedLast(state.seen.files), MaskLast),
      leave(stepDropped(state.seen.files, command), DropStep(command)),
      leave(formShown(state.seen.files, form), ShowForm(form)),
      leave(conditionAdded(state.seen.files, command), AddCondition(command)),
      leave(addressExported(state.seen.files), ExportAddress),
      leave(failureIgnored(state.seen.files, command), IgnoreFailure(command)),
    }
  }

  // fraktor-added: any edit of a job that reads traces.
  action changeJob: bool = {
    nondet job = Set(
      CheckTestsWorkspace, MergeGroupTests, ItfMbt, KernelNoStd, ItfCacheVerify, CheckLints, CheckTools,
      Quint, LinuxCoverage, MutantsBaseline, MutantsShards, IgnoredTests
    ).oneOf()
    any {
      leave(callRemoved(state.seen.files, job, false), DropFetch(job)),
      leave(callLate(state.seen.files, job), FetchLast(job)),
      leave(callLate(state.seen.files, job), TestFirst(job)),
      leave(callRemoved(state.seen.files, job, true), ChangeCall(job)),
      leave(secretsSwapped(state.seen.files, job), SwapSecrets(job)),
      leave(readRenamed(state.seen.files, job), RenameRead(job)),
    }
  }

  // fraktor-added: any edit of the wiring.
  action changeWiring: bool = {
    nondet own = Set(Address, KeyId, SecretKey).oneOf()
    nondet workflow = Set(Called, Caller).oneOf()
    any {
      leave(writeKeyNamed(state.seen.files), NameWriteKey(workflow)),
      leave(bucketUsed(state.seen.files), ReadBesideCall),
      leave(secretRequired(state.seen.files), RequireSecret(own)),
      leave(secretWithheld(state.seen.files), WithholdSecret(own)),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    any { changeAction, changeJob, changeWiring },
    check,
    restore,
  }

  // fraktor-added: negative control, a command that does not look at the order of mask and fetch.
  action mutantAcceptLateMask: bool = all {
    not(credentialsAreMasked(state.seen.files)),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLateMask,
  }

  // fraktor-added: negative control, a command that lets a step with code of others read a key, or a
  // write key pass.
  action mutantAcceptLeakedKey: bool = all {
    state.seen.files.wiring.writeKey or readsAnything(state.seen.files.build) or
      readsAnything(state.seen.files.install),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLeakedKey,
  }

  // fraktor-added: negative control, a command that does not look at the order of fetch and tests.
  action mutantAcceptLateFetch: bool = all {
    not(state.seen.files.jobState.fetchBeforeTests),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLateFetch,
  }

  // fraktor-added: negative control, a command that does not look at what a job passes and where it runs.
  action mutantAcceptHostedSecret: bool = all {
    runnerOf(state.seen.files.job) == GitHub,
    state.seen.files.jobState.passes == ReadOnly,
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptHostedSecret,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: the reviewed files are accepted.
  run reviewedFilesTest = init.then(check).expect(state.seen.verdict == Accepted and invariant)

  // fraktor-added: each edit of the action alone is refused for its own rule.
  run eachActionEditTest = {
    val cases: List[{ edit: Edit, rule: Rule }] = [
      { edit: RequireInput(Address), rule: ActionInputs },
      { edit: RequireInput(KeyId), rule: ActionInputs },
      { edit: RequireInput(SecretKey), rule: ActionInputs },
      { edit: ReadInput({ command: Build, input: Address }), rule: ActionCredentials },
      { edit: ReadInput({ command: Build, input: KeyId }), rule: ActionCredentials },
      { edit: ReadInput({ command: Build, input: SecretKey }), rule: ActionCredentials },
      { edit: ReadInput({ command: Build, input: Foreign }), rule: ActionCredentials },
      { edit: ReadInput({ command: Mask, input: KeyId }), rule: ActionCredentials },
      { edit: ReadInput({ command: Mask, input: SecretKey }), rule: ActionCredentials },
      { edit: ReadInput({ command: Mask, input: Foreign }), rule: ActionCredentials },
      { edit: ReadInput({ command: Fetch, input: Foreign }), rule: ActionCredentials },
      { edit: ReadInput({ command: Install, input: Address }), rule: ActionCredentials },
      { edit: ReadInput({ command: Install, input: KeyId }), rule: ActionCredentials },
      { edit: ReadInput({ command: Install, input: SecretKey }), rule: ActionCredentials },
      { edit: ReadInput({ command: Install, input: Foreign }), rule: ActionCredentials },
      { edit: ReadInput({ command: Generate, input: Address }), rule: ActionCredentials },
      { edit: ReadInput({ command: Generate, input: KeyId }), rule: ActionCredentials },
      { edit: ReadInput({ command: Generate, input: SecretKey }), rule: ActionCredentials },
      { edit: ReadInput({ command: Generate, input: Foreign }), rule: ActionCredentials },
      { edit: ForgetInput(Address), rule: ActionCredentials },
      { edit: ForgetInput(KeyId), rule: ActionCredentials },
      { edit: ForgetInput(SecretKey), rule: ActionCredentials },
      { edit: MaskLast, rule: ActionCredentials },
      { edit: DropStep(Mask), rule: ActionCredentials },
      { edit: ShowForm(Url), rule: ActionMask },
      { edit: ShowForm(Authority), rule: ActionMask },
      { edit: ShowForm(Host), rule: ActionMask },
      { edit: ShowForm(LowerCase), rule: ActionMask },
      { edit: DropStep(Build), rule: ActionSteps },
      { edit: DropStep(Fetch), rule: ActionSteps },
      { edit: DropStep(Install), rule: ActionSteps },
      { edit: DropStep(Generate), rule: ActionSteps },
      { edit: AddCondition(Build), rule: ActionSteps },
      { edit: AddCondition(Mask), rule: ActionSteps },
      { edit: AddCondition(Fetch), rule: ActionSteps },
      { edit: AddCondition(Install), rule: ActionSteps },
      { edit: AddCondition(Generate), rule: ActionSteps },
      { edit: ExportAddress, rule: ActionUnsafe },
      { edit: IgnoreFailure(Build), rule: ActionUnsafe },
      { edit: IgnoreFailure(Mask), rule: ActionUnsafe },
      { edit: IgnoreFailure(Fetch), rule: ActionUnsafe },
      { edit: IgnoreFailure(Install), rule: ActionUnsafe },
      { edit: IgnoreFailure(Generate), rule: ActionUnsafe },
    ]
    init.then(cases.length().reps(i =>
      change(cases[i].edit)
        .then(check).expect(state.seen.verdict == Refused(cases[i].rule) and invariant)
        .then(restore)))
  }

  // fraktor-added: each edit of a job alone is refused for its own rule and with the name of the job.
  run eachJobEditTest = {
    val cases: List[{ edit: Edit, rule: Rule }] = [
      { edit: DropFetch(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
      { edit: DropFetch(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
      { edit: DropFetch(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
      { edit: DropFetch(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
      { edit: DropFetch(ItfCacheVerify), rule: TestBeforeFetch(ItfCacheVerify) },
      { edit: DropFetch(CheckLints), rule: TestBeforeFetch(CheckLints) },
      { edit: DropFetch(CheckTools), rule: TestBeforeFetch(CheckTools) },
      { edit: DropFetch(Quint), rule: TestBeforeFetch(Quint) },
      { edit: DropFetch(LinuxCoverage), rule: TestBeforeFetch(LinuxCoverage) },
      { edit: DropFetch(MutantsBaseline), rule: TestBeforeFetch(MutantsBaseline) },
      { edit: DropFetch(MutantsShards), rule: TestBeforeFetch(MutantsShards) },
      { edit: DropFetch(IgnoredTests), rule: TestBeforeFetch(IgnoredTests) },
      { edit: FetchLast(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
      { edit: FetchLast(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
      { edit: FetchLast(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
      { edit: FetchLast(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
      { edit: FetchLast(ItfCacheVerify), rule: TestBeforeFetch(ItfCacheVerify) },
      { edit: FetchLast(CheckLints), rule: TestBeforeFetch(CheckLints) },
      { edit: FetchLast(CheckTools), rule: TestBeforeFetch(CheckTools) },
      { edit: FetchLast(Quint), rule: TestBeforeFetch(Quint) },
      { edit: FetchLast(LinuxCoverage), rule: TestBeforeFetch(LinuxCoverage) },
      { edit: FetchLast(MutantsBaseline), rule: TestBeforeFetch(MutantsBaseline) },
      { edit: FetchLast(MutantsShards), rule: TestBeforeFetch(MutantsShards) },
      { edit: FetchLast(IgnoredTests), rule: TestBeforeFetch(IgnoredTests) },
      { edit: TestFirst(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
      { edit: TestFirst(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
      { edit: TestFirst(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
      { edit: TestFirst(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
      { edit: TestFirst(ItfCacheVerify), rule: TestBeforeFetch(ItfCacheVerify) },
      { edit: TestFirst(CheckLints), rule: TestBeforeFetch(CheckLints) },
      { edit: TestFirst(CheckTools), rule: TestBeforeFetch(CheckTools) },
      { edit: TestFirst(Quint), rule: TestBeforeFetch(Quint) },
      { edit: TestFirst(LinuxCoverage), rule: TestBeforeFetch(LinuxCoverage) },
      { edit: TestFirst(MutantsBaseline), rule: TestBeforeFetch(MutantsBaseline) },
      { edit: TestFirst(MutantsShards), rule: TestBeforeFetch(MutantsShards) },
      { edit: TestFirst(IgnoredTests), rule: TestBeforeFetch(IgnoredTests) },
      { edit: ChangeCall(CheckTestsWorkspace), rule: FetchChanged(CheckTestsWorkspace) },
      { edit: ChangeCall(MergeGroupTests), rule: FetchChanged(MergeGroupTests) },
      { edit: ChangeCall(ItfMbt), rule: FetchChanged(ItfMbt) },
      { edit: ChangeCall(KernelNoStd), rule: FetchChanged(KernelNoStd) },
      { edit: ChangeCall(ItfCacheVerify), rule: FetchChanged(ItfCacheVerify) },
      { edit: ChangeCall(CheckLints), rule: FetchChanged(CheckLints) },
      { edit: ChangeCall(CheckTools), rule: FetchChanged(CheckTools) },
      { edit: ChangeCall(Quint), rule: FetchChanged(Quint) },
      { edit: ChangeCall(LinuxCoverage), rule: FetchChanged(LinuxCoverage) },
      { edit: ChangeCall(MutantsBaseline), rule: FetchChanged(MutantsBaseline) },
      { edit: ChangeCall(MutantsShards), rule: FetchChanged(MutantsShards) },
      { edit: ChangeCall(IgnoredTests), rule: FetchChanged(IgnoredTests) },
      { edit: SwapSecrets(CheckTestsWorkspace), rule: FetchChanged(CheckTestsWorkspace) },
      { edit: SwapSecrets(MergeGroupTests), rule: FetchChanged(MergeGroupTests) },
      { edit: SwapSecrets(ItfMbt), rule: FetchChanged(ItfMbt) },
      { edit: SwapSecrets(KernelNoStd), rule: FetchChanged(KernelNoStd) },
      { edit: SwapSecrets(ItfCacheVerify), rule: FetchChanged(ItfCacheVerify) },
      { edit: SwapSecrets(CheckLints), rule: FetchChanged(CheckLints) },
      { edit: SwapSecrets(CheckTools), rule: FetchChanged(CheckTools) },
      { edit: SwapSecrets(Quint), rule: FetchChanged(Quint) },
      { edit: SwapSecrets(LinuxCoverage), rule: FetchChanged(LinuxCoverage) },
      { edit: SwapSecrets(MutantsBaseline), rule: FetchChanged(MutantsBaseline) },
      { edit: SwapSecrets(MutantsShards), rule: FetchChanged(MutantsShards) },
      { edit: SwapSecrets(IgnoredTests), rule: FetchChanged(IgnoredTests) },
      { edit: RenameRead(CheckTestsWorkspace), rule: NoTraceRead(CheckTestsWorkspace) },
      { edit: RenameRead(MergeGroupTests), rule: NoTraceRead(MergeGroupTests) },
      { edit: RenameRead(ItfMbt), rule: NoTraceRead(ItfMbt) },
      { edit: RenameRead(KernelNoStd), rule: NoTraceRead(KernelNoStd) },
      { edit: RenameRead(ItfCacheVerify), rule: NoTraceRead(ItfCacheVerify) },
      { edit: RenameRead(CheckLints), rule: NoTraceRead(CheckLints) },
      { edit: RenameRead(CheckTools), rule: NoTraceRead(CheckTools) },
      { edit: RenameRead(Quint), rule: NoTraceRead(Quint) },
      { edit: RenameRead(LinuxCoverage), rule: NoTraceRead(LinuxCoverage) },
      { edit: RenameRead(MutantsBaseline), rule: NoTraceRead(MutantsBaseline) },
      { edit: RenameRead(MutantsShards), rule: NoTraceRead(MutantsShards) },
      { edit: RenameRead(IgnoredTests), rule: NoTraceRead(IgnoredTests) },
    ]
    init.then(cases.length().reps(i =>
      change(cases[i].edit)
        .then(check).expect(state.seen.verdict == Refused(cases[i].rule) and invariant)
        .then(restore)))
  }

  // fraktor-added: each edit of the wiring alone is refused for its own rule.
  run eachWiringEditTest = {
    val cases: List[{ edit: Edit, rule: Rule }] = [
      { edit: NameWriteKey(Called), rule: WriteKeyNamed },
      { edit: NameWriteKey(Caller), rule: WriteKeyNamed },
      { edit: ReadBesideCall, rule: BucketUsedElsewhere },
      { edit: RequireSecret(Address), rule: SecretRequired },
      { edit: RequireSecret(KeyId), rule: SecretRequired },
      { edit: RequireSecret(SecretKey), rule: SecretRequired },
      { edit: WithholdSecret(Address), rule: SecretNotPassed },
      { edit: WithholdSecret(KeyId), rule: SecretNotPassed },
      { edit: WithholdSecret(SecretKey), rule: SecretNotPassed },
    ]
    init.then(cases.length().reps(i =>
      change(cases[i].edit)
        .then(check).expect(state.seen.verdict == Refused(cases[i].rule) and invariant)
        .then(restore)))
  }

  // fraktor-added: with several broken rules the command names the first one: the action comes before the
  // jobs, and the jobs come before the wiring. The restored files are accepted, and a build with a key is
  // refused although the mask is where it was. So is one that gives Quint a key.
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
    .then(restore)
    .then(change(ReadInput({ command: Install, input: SecretKey })))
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
    .expect(not(secretsStayHidden(state.seen.files)) and not(invariant))

  // fraktor-added: the second negative control gives a key to the build or to the packages of Quint, or
  // names a write key.
  run mutantAcceptLeakedKeyTest = init
    .then(change(ReadInput({ command: Build, input: KeyId }))).then(mutantAcceptLeakedKey)
    .expect(not(secretsStayHidden(state.seen.files)) and not(invariant))
    .then(restore).then(change(NameWriteKey(Called))).then(mutantAcceptLeakedKey)
    .expect(secretsStayHidden(state.seen.files) and not(invariant))
    .then(restore).then(change(ReadInput({ command: Install, input: SecretKey })))
    .then(mutantAcceptLeakedKey)
    .expect(not(secretsStayHidden(state.seen.files)) and not(invariant))

  // fraktor-added: the third negative control reads traces that no step has fetched.
  run mutantAcceptLateFetchTest = init
    .then(change(FetchLast(KernelNoStd))).then(mutantAcceptLateFetch)
    .expect(not(testsFollowFetch(KernelNoStd, state.seen.files.jobState)) and not(invariant))

  // fraktor-added: the jobs that #4205 added are refused without their fetch, each with its own name, and
  // one of them is refused with the secrets of the bucket on a runner of GitHub.
  run laterJobsTest = init
    .then(change(DropFetch(CheckLints)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(CheckLints)) and invariant)
    .then(restore).then(change(DropFetch(CheckTools)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(CheckTools)) and invariant)
    .then(restore).then(change(DropFetch(Quint)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(Quint)) and invariant)
    .then(restore).then(change(DropFetch(LinuxCoverage)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(LinuxCoverage)) and invariant)
    .then(restore).then(change(DropFetch(MutantsBaseline)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(MutantsBaseline)) and invariant)
    .then(restore).then(change(DropFetch(MutantsShards)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(MutantsShards)) and invariant)
    .then(restore).then(change(DropFetch(IgnoredTests)))
    .then(check).expect(state.seen.verdict == Refused(TestBeforeFetch(IgnoredTests)) and invariant)
    .then(restore).then(change(SwapSecrets(LinuxCoverage)))
    .then(check).expect(state.seen.verdict == Refused(FetchChanged(LinuxCoverage)) and invariant)

  // fraktor-added: the fourth negative control passes the keys of the bucket to a runner of GitHub.
  run mutantAcceptHostedSecretTest = init
    .then(change(SwapSecrets(LinuxCoverage))).then(mutantAcceptHostedSecret)
    .expect(not(testsFollowFetch(LinuxCoverage, state.seen.files.jobState)) and not(invariant))
}
