// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which forms of `.github/actions/itf-cache-fetch`, `ci.yml` and `main-pr-ci.yml` the command
// `xtask check-workflows` accepts, and which rule it names for the others (#4112).
//
// The logs of CI are public, a fork has no secret, and a build runs code of its dependencies. So the
// action builds without a secret, masks every form of the address, and then gives the address and the
// two read-only keys to the fetch alone. The fetch leaves the traces that no source has to two more
// steps (#4205): one installs Quint, which runs code of packages, and the last one generates the traces
// or fails. Neither gets a secret. Each job that reads ITF traces calls the action before its first
// test, `itf-cache-verify` without a secret because it runs on a runner of GitHub, and nothing else in
// the two workflows uses the bucket. An edit changes the three files, and edits add up until the files
// are restored. After each of them the command judges the files.
//
// The files are kept as facts and not as lists of steps: which of the five steps are there, what each
// of them reads, whether the mask still stands before the fetch, and whether the call of a job stands
// before its tests. No edit needs more, and `quint verify` stays fast.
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

  // fraktor-added: a job of `ci.yml` whose tests read traces.
  type Job = CheckTestsWorkspace | MergeGroupTests | ItfMbt | KernelNoStd | ItfCacheVerify

  // fraktor-added: such a job: it calls the action as reviewed, that call stands before every test, it
  // calls the action in another form, and it has the command with which it first reads traces.
  type JobState = {
    hasFetch: bool, fetchBeforeTests: bool, fetchChanged: bool, hasReadTraces: bool,
  }

  // fraktor-added: every job that has to fetch.
  type Jobs = {
    workspace: JobState, mergeGroup: JobState, itfMbt: JobState, kernelNoStd: JobState,
    cacheVerify: JobState,
  }

  // fraktor-added: what the workflows say of the bucket outside the calls of these jobs.
  type Wiring = { writeKey: bool, otherUser: bool, optional: bool, passed: bool }

  // fraktor-added: the three files, as far as the bucket is concerned. The build is always the first
  // step that is there, and installing and generating come last, so the one order that can change is
  // that of mask and fetch.
  type Files = {
    optionalInputs: bool,
    build: ActionStep,
    mask: ActionStep,
    fetch: ActionStep,
    install: ActionStep,
    generate: ActionStep,
    maskBeforeFetch: bool,
    hidden: Hidden,
    jobs: Jobs,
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

  // fraktor-added: the job reads traces, each of its tests runs behind a reviewed call of the action,
  // and it makes no other call.
  pure def testsFollowFetch(job: JobState): bool =
    job.hasReadTraces and job.hasFetch and job.fetchBeforeTests and not(job.fetchChanged)

  // fraktor-added: a fork, which has no secret, can start every job, and a run that has them gets them.
  pure def secretsArrive(files: Files): bool =
    files.optionalInputs and files.wiring.optional and files.wiring.passed

  // fraktor-added: what has to be true of every run of files that were accepted.
  pure def runsAreSafe(files: Files): bool = and {
    secretsStayHidden(files),
    everyRunFetches(files),
    testsFollowFetch(files.jobs.workspace),
    testsFollowFetch(files.jobs.mergeGroup),
    testsFollowFetch(files.jobs.itfMbt),
    testsFollowFetch(files.jobs.kernelNoStd),
    testsFollowFetch(files.jobs.cacheVerify),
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

  // fraktor-added: a job as it was reviewed.
  pure val REVIEWED_JOB: JobState = {
    hasFetch: true, fetchBeforeTests: true, fetchChanged: false, hasReadTraces: true,
  }

  // fraktor-added: the three files as they were reviewed.
  pure val REVIEWED: Files = {
    optionalInputs: true,
    build: { ...NO_STEP, present: true },
    mask: { ...NO_STEP, present: true, address: true },
    fetch: { ...NO_STEP, present: true, address: true, keyId: true, secretKey: true },
    install: { ...NO_STEP, present: true },
    generate: { ...NO_STEP, present: true },
    maskBeforeFetch: true,
    hidden: { url: true, authority: true, host: true, lowerCase: true },
    jobs: {
      workspace: REVIEWED_JOB,
      mergeGroup: REVIEWED_JOB,
      itfMbt: REVIEWED_JOB,
      kernelNoStd: REVIEWED_JOB,
      cacheVerify: REVIEWED_JOB,
    },
    wiring: { writeKey: false, otherUser: false, optional: true, passed: true },
  }

  // fraktor-added: `ci.yml`, which is called, or `main-pr-ci.yml`, which calls it.
  type Workflow = Called | Caller

  // fraktor-added: one change of the files. `ReadInput` also gives a step back what it has to read.
  // `SecretsInVerify` calls the action with the secrets in `itf-cache-verify`, and `ReadBesideCall`
  // reads the address in another step of a job that fetches.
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
    | SecretsInVerify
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

  // fraktor-added: this job goes through `update`.
  pure def onJob(files: Files, job: Job, update: JobState => JobState): Files = {
    ...files,
    jobs: {
      workspace: if (job == CheckTestsWorkspace) update(files.jobs.workspace) else files.jobs.workspace,
      mergeGroup: if (job == MergeGroupTests) update(files.jobs.mergeGroup) else files.jobs.mergeGroup,
      itfMbt: if (job == ItfMbt) update(files.jobs.itfMbt) else files.jobs.itfMbt,
      kernelNoStd: if (job == KernelNoStd) update(files.jobs.kernelNoStd) else files.jobs.kernelNoStd,
      cacheVerify: if (job == ItfCacheVerify) update(files.jobs.cacheVerify) else files.jobs.cacheVerify,
    },
  }

  // fraktor-added: the job loses its reviewed call. `changed` says that another call takes its place.
  pure def callRemoved(files: Files, job: Job, changed: bool): Files =
    onJob(files, job, j => {
      ...j,
      hasFetch: false,
      fetchBeforeTests: false,
      fetchChanged: j.fetchChanged or (changed and j.hasFetch),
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

  // fraktor-added: something else than the reviewed calls of the five jobs uses the bucket.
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
    | RenameRead(job) => readRenamed(files, job)
    | NameWriteKey(workflow) => writeKeyNamed(files)
    | SecretsInVerify => bucketUsed(files)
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

  // fraktor-added: the command names the first broken rule: of the action, then of each job, and then
  // of the wiring.
  pure def verdictOn(files: Files): Verdict =
    if (not(files.optionalInputs)) Refused(ActionInputs)
    else if (not(credentialsAreMasked(files))) Refused(ActionCredentials)
    else if (not(masksAreComplete(files))) Refused(ActionMask)
    else if (not(stepsAreReviewed(files))) Refused(ActionSteps)
    else if (not(stepsAreSafe(files))) Refused(ActionUnsafe)
    else if (files.jobs.workspace.fetchChanged) Refused(FetchChanged(CheckTestsWorkspace))
    else if (not(files.jobs.workspace.fetchBeforeTests)) Refused(TestBeforeFetch(CheckTestsWorkspace))
    else if (not(files.jobs.workspace.hasReadTraces)) Refused(NoTraceRead(CheckTestsWorkspace))
    else if (files.jobs.mergeGroup.fetchChanged) Refused(FetchChanged(MergeGroupTests))
    else if (not(files.jobs.mergeGroup.fetchBeforeTests)) Refused(TestBeforeFetch(MergeGroupTests))
    else if (not(files.jobs.mergeGroup.hasReadTraces)) Refused(NoTraceRead(MergeGroupTests))
    else if (files.jobs.itfMbt.fetchChanged) Refused(FetchChanged(ItfMbt))
    else if (not(files.jobs.itfMbt.fetchBeforeTests)) Refused(TestBeforeFetch(ItfMbt))
    else if (not(files.jobs.itfMbt.hasReadTraces)) Refused(NoTraceRead(ItfMbt))
    else if (files.jobs.kernelNoStd.fetchChanged) Refused(FetchChanged(KernelNoStd))
    else if (not(files.jobs.kernelNoStd.fetchBeforeTests)) Refused(TestBeforeFetch(KernelNoStd))
    else if (not(files.jobs.kernelNoStd.hasReadTraces)) Refused(NoTraceRead(KernelNoStd))
    else if (files.jobs.cacheVerify.fetchChanged) Refused(FetchChanged(ItfCacheVerify))
    else if (not(files.jobs.cacheVerify.fetchBeforeTests)) Refused(TestBeforeFetch(ItfCacheVerify))
    else if (not(files.jobs.cacheVerify.hasReadTraces)) Refused(NoTraceRead(ItfCacheVerify))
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
    nondet job = Set(CheckTestsWorkspace, MergeGroupTests, ItfMbt, KernelNoStd, ItfCacheVerify).oneOf()
    any {
      leave(callRemoved(state.seen.files, job, false), DropFetch(job)),
      leave(callLate(state.seen.files, job), FetchLast(job)),
      leave(callLate(state.seen.files, job), TestFirst(job)),
      leave(callRemoved(state.seen.files, job, true), ChangeCall(job)),
      leave(readRenamed(state.seen.files, job), RenameRead(job)),
    }
  }

  // fraktor-added: any edit of the wiring.
  action changeWiring: bool = {
    nondet own = Set(Address, KeyId, SecretKey).oneOf()
    nondet workflow = Set(Called, Caller).oneOf()
    any {
      leave(writeKeyNamed(state.seen.files), NameWriteKey(workflow)),
      leave(bucketUsed(state.seen.files), SecretsInVerify),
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
    not(state.seen.files.jobs.workspace.fetchBeforeTests) or
      not(state.seen.files.jobs.mergeGroup.fetchBeforeTests) or
      not(state.seen.files.jobs.itfMbt.fetchBeforeTests) or
      not(state.seen.files.jobs.kernelNoStd.fetchBeforeTests) or
      not(state.seen.files.jobs.cacheVerify.fetchBeforeTests),
    state' = { seen: { ...state.seen, verdict: Accepted } },
    lastAction' = MutantAcceptLateFetch,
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
      { edit: FetchLast(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
      { edit: FetchLast(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
      { edit: FetchLast(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
      { edit: FetchLast(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
      { edit: FetchLast(ItfCacheVerify), rule: TestBeforeFetch(ItfCacheVerify) },
      { edit: TestFirst(CheckTestsWorkspace), rule: TestBeforeFetch(CheckTestsWorkspace) },
      { edit: TestFirst(MergeGroupTests), rule: TestBeforeFetch(MergeGroupTests) },
      { edit: TestFirst(ItfMbt), rule: TestBeforeFetch(ItfMbt) },
      { edit: TestFirst(KernelNoStd), rule: TestBeforeFetch(KernelNoStd) },
      { edit: TestFirst(ItfCacheVerify), rule: TestBeforeFetch(ItfCacheVerify) },
      { edit: ChangeCall(CheckTestsWorkspace), rule: FetchChanged(CheckTestsWorkspace) },
      { edit: ChangeCall(MergeGroupTests), rule: FetchChanged(MergeGroupTests) },
      { edit: ChangeCall(ItfMbt), rule: FetchChanged(ItfMbt) },
      { edit: ChangeCall(KernelNoStd), rule: FetchChanged(KernelNoStd) },
      { edit: ChangeCall(ItfCacheVerify), rule: FetchChanged(ItfCacheVerify) },
      { edit: RenameRead(CheckTestsWorkspace), rule: NoTraceRead(CheckTestsWorkspace) },
      { edit: RenameRead(MergeGroupTests), rule: NoTraceRead(MergeGroupTests) },
      { edit: RenameRead(ItfMbt), rule: NoTraceRead(ItfMbt) },
      { edit: RenameRead(KernelNoStd), rule: NoTraceRead(KernelNoStd) },
      { edit: RenameRead(ItfCacheVerify), rule: NoTraceRead(ItfCacheVerify) },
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
      { edit: SecretsInVerify, rule: BucketUsedElsewhere },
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
    .expect(not(testsFollowFetch(state.seen.files.jobs.kernelNoStd)) and not(invariant))
}
