// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which sources `xtask itf-cache fetch` asks for the traces that a checkout lacks, and how it ends.
//
// The command looks at the local traces, and refuses a checkout in which one has other bytes than its
// manifest says: it asks nobody and leaves the file as it is. Otherwise it asks the health probe of the
// S3 bucket, and then the bucket, the HTTPS mirror, and the mirror again for the snapshot of the base
// commit, each at most once and only for what is still missing. At last it runs Quint, if it may
// (#4205). It succeeds when every trace is local, and fails when no source is left or when Quint writes
// other bytes than the manifest says. After its end `xtask itf-cache size-cap` judges the checkout as
// the command left it: a row of its lockfile holds without its trace while a manifest names the trace,
// and is stale otherwise. This is a model of its own, because the specs of `itf-cache-domain` describe
// the manifests and the traces at rest and have no source, and `itf_cache_size_cap_boundary.qnt` has no
// manifest.
//
// The model has two traces, and sets of them are records of two flags, which keeps `quint verify` fast.
// An object of a server with other content than its manifest says is not in it: that stops the command
// at once, and `tests/itf_cache_remote.rs` covers it.
//
// Pekko: no counterpart.
module itf_cache_fetch_rules {
  // fraktor-added: some of the two traces that the manifests name.
  type Traces = { first: bool, second: bool }

  // fraktor-added: the bucket is not configured, fails its probe, refuses the key, or serves the
  // traces that it has.
  type BucketKind = NoBucket | Sick | Refusing | Serving(Traces)

  // fraktor-added: the mirror is not configured, has no snapshot, or has one with these traces.
  type MirrorKind = NoMirror | NoSnapshot | Snapshot(Traces)

  // fraktor-added: no base commit is given, or the mirror has its snapshot with these traces. Without a
  // mirror there is none.
  type BaseKind = NoBase | BaseSnapshot(Traces)

  // fraktor-added: the command may not run Quint, or Quint writes the recorded bytes or other ones.
  type QuintKind = NotAllowed | Faithful | Unfaithful

  // fraktor-added: how the command ended. `Rejected` says that Quint wrote other bytes, and `Refused`
  // that the checkout had a trace with other bytes.
  type Outcome = Running | Complete | Missing | Rejected | Refused

  // fraktor-added: what `size-cap` says of the rows of the lockfile.
  type Gate = NotJudged | Passed | StaleRow

  // fraktor-added: what surrounds one run of the command. The lockfile has a row for the first trace,
  // and with `strayRow` also one for a trace that no manifest names. With `altered`, the first trace
  // that is not in `before` is there with other bytes than its manifest says.
  type World = {
    before: Traces, altered: bool, offline: bool, bucket: BucketKind, mirror: MirrorKind,
    base: BaseKind, quint: QuintKind, strayRow: bool,
  }

  // fraktor-added: who has been asked. The probe belongs to the bucket.
  type Asked = { probe: bool, bucket: bool, mirror: bool, base: bool, quint: bool }

  // fraktor-added: one run, as the user, the servers, and Quint see it.
  type Contract = { world: World, local: Traces, asked: Asked, outcome: Outcome, gate: Gate }

  // fraktor-added: no trace.
  pure val NONE: Traces = { first: false, second: false }

  // fraktor-added: every trace.
  pure val ALL: Traces = { first: true, second: true }

  // fraktor-added: nobody has been asked.
  pure val NOBODY: Asked =
    { probe: false, bucket: false, mirror: false, base: false, quint: false }

  // fraktor-added: the traces of both.
  pure def both(a: Traces, b: Traces): Traces =
    { first: a.first or b.first, second: a.second or b.second }

  // fraktor-added: every trace of `a` is in `b`.
  pure def within(a: Traces, b: Traces): bool =
    (a.first implies b.first) and (a.second implies b.second)

  // fraktor-added: what the bucket gives out.
  pure def bucketHas(world: World): Traces = match world.bucket {
    | Serving(traces) => traces
    | _ => NONE
  }

  // fraktor-added: what the mirror gives out under the name of the checkout.
  pure def mirrorHas(world: World): Traces = match world.mirror {
    | Snapshot(traces) => traces
    | _ => NONE
  }

  // fraktor-added: there is a mirror that can have the snapshot of the base commit.
  pure def hasBase(world: World): bool = match world.base {
    | NoBase => false
    | BaseSnapshot(traces) => world.mirror != NoMirror
  }

  // fraktor-added: what the mirror gives out under the name of the base commit.
  pure def baseHas(world: World): Traces = match world.base {
    | NoBase => NONE
    | BaseSnapshot(traces) => if (world.mirror != NoMirror) traces else NONE
  }

  // fraktor-added: what the network can add to the checkout.
  pure def serversHave(world: World): Traces =
    if (world.offline) NONE else both(both(bucketHas(world), mirrorHas(world)), baseHas(world))

  // fraktor-added: a trace is there with other bytes. A checkout with every right trace has none.
  pure def isAltered(world: World): bool = world.altered and world.before != ALL

  // fraktor-added: the command succeeds only with every trace. It fails when one is missing that no
  // server has and that it may not generate, and when Quint does not repeat one. It refuses a checkout
  // with an altered trace, and no other one.
  pure def outcomeIsRight(c: Contract): bool = match c.outcome {
    | Running => true
    | Refused => isAltered(c.world)
    | Complete => c.local == ALL and not(isAltered(c.world))
    | Missing => and {
        not(isAltered(c.world)), c.local != ALL, within(serversHave(c.world), c.local),
        c.world.quint == NotAllowed,
      }
    | Rejected => and {
        not(isAltered(c.world)), c.local != ALL, within(serversHave(c.world), c.local),
        c.world.quint == Unfaithful, c.asked.quint,
      }
  }

  // fraktor-added: nobody is asked for a complete checkout or one with an altered trace, and no server
  // offline. Each source is asked only for what the ones before it left open, and Quint only if it may
  // run.
  pure def requestsAreRight(c: Contract): bool = and {
    (c.world.before == ALL or isAltered(c.world)) implies c.asked == NOBODY,
    c.world.offline implies
      not(c.asked.probe or c.asked.bucket or c.asked.mirror or c.asked.base),
    c.asked.bucket implies c.asked.probe and c.world.bucket != Sick,
    c.asked.mirror implies both(c.world.before, bucketHas(c.world)) != ALL,
    c.asked.base implies
      both(both(c.world.before, bucketHas(c.world)), mirrorHas(c.world)) != ALL,
    c.asked.quint implies and {
      c.world.quint != NotAllowed, both(c.world.before, serversHave(c.world)) != ALL,
    },
  }

  // fraktor-added: a run keeps what was local and adds only what an asked source has. Quint adds only
  // the recorded bytes.
  pure def tracesAreRight(c: Contract): bool = and {
    within(c.world.before, c.local),
    c.asked.quint and c.world.quint == Faithful or within(c.local, both(c.world.before, both(
      if (c.asked.bucket) bucketHas(c.world) else NONE,
      both(
        if (c.asked.mirror) mirrorHas(c.world) else NONE,
        if (c.asked.base) baseHas(c.world) else NONE
      )
    ))),
  }

  // fraktor-added: a missing trace makes no row stale while a manifest names it, and a row for a trace
  // that no manifest names is always stale.
  pure def gateIsRight(c: Contract): bool = match c.gate {
    | NotJudged => true
    | Passed => not(c.world.strayRow)
    | StaleRow => c.world.strayRow
  }

  // fraktor-added: what every run keeps to.
  pure def contractHolds(c: Contract): bool =
    and { outcomeIsRight(c), requestsAreRight(c), tracesAreRight(c), gateIsRight(c) }
}

module itf_cache_fetch_boundary {
  import itf_cache_fetch_rules.*

  // fraktor-added: the first trace alone.
  pure val FIRST: Traces = { first: true, second: false }

  // fraktor-added: the second trace alone.
  pure val SECOND: Traces = { first: false, second: true }

  // fraktor-added: the bucket lacks a trace that the mirror has.
  pure val GAP: World = {
    before: NONE, altered: false, offline: false, bucket: Serving(FIRST), mirror: Snapshot(ALL),
    base: NoBase, quint: NotAllowed, strayRow: false,
  }

  // fraktor-added: no source has the second trace.
  pure val EXHAUSTED: World = { ...GAP, mirror: Snapshot(FIRST) }

  // fraktor-added: manifests that are newer than every snapshot. The base has what did not change.
  pure val NEWER: World =
    { ...GAP, bucket: NoBucket, mirror: NoSnapshot, base: BaseSnapshot(FIRST), quint: Faithful }

  // fraktor-added: every part of the traces.
  pure val PARTS: Set[Traces] = Set(NONE, FIRST, SECOND, ALL)

  // fraktor-added: every kind of bucket.
  pure val BUCKETS: Set[BucketKind] = Set(
    NoBucket, Sick, Refusing, Serving(NONE), Serving(FIRST), Serving(SECOND), Serving(ALL)
  )

  // fraktor-added: every kind of mirror.
  pure val MIRRORS: Set[MirrorKind] = Set(
    NoMirror, NoSnapshot, Snapshot(NONE), Snapshot(FIRST), Snapshot(SECOND), Snapshot(ALL)
  )

  // fraktor-added: every kind of base.
  pure val BASES: Set[BaseKind] = Set(
    NoBase, BaseSnapshot(NONE), BaseSnapshot(FIRST), BaseSnapshot(SECOND), BaseSnapshot(ALL)
  )

  // fraktor-added: one record. `probed` says that the health probe is done or not needed, and the
  // other four which source the loop can still ask.
  type State = {
    seen: Contract, probed: bool, bucketLeft: bool, mirrorLeft: bool, baseLeft: bool, quintLeft: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ world: World })
    | AskProbe
    | AskBucket
    | AskMirror
    | AskBase
    | RunQuint
    | Finish
    | JudgeRows
    | MutantSkipMirror
    | MutantAcceptMissing
    | MutantIgnoreOffline

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the command still runs, and a trace is missing.
  pure def lacks(c: Contract): bool = c.outcome == Running and c.local != ALL

  // fraktor-added: the command may use the network and has a reason to.
  pure def mayAsk(c: Contract): bool = lacks(c) and not(c.world.offline)

  // fraktor-added: a server is left that the command may ask.
  pure def serverLeft(s: State): bool =
    not(s.seen.world.offline) and (s.bucketLeft or s.mirrorLeft or s.baseLeft)

  // fraktor-added: the command has looked at the local traces. An altered one leaves nothing to ask.
  pure def begun(world: World): State = {
    seen: {
      world: world, local: world.before, asked: NOBODY, outcome: Running, gate: NotJudged,
    },
    probed:
      world.offline or world.before == ALL or world.bucket == NoBucket or isAltered(world),
    bucketLeft: false,
    mirrorLeft: world.mirror != NoMirror and not(isAltered(world)),
    baseLeft: hasBase(world) and not(isAltered(world)),
    quintLeft: world.quint != NotAllowed and not(isAltered(world)),
  }

  // fraktor-added: the contract after a source gave out `traces`.
  pure def answered(c: Contract, asked: Asked, traces: Traces): Contract =
    { ...c, local: both(c.local, traces), asked: asked }

  // fraktor-added: how a command ends that has nothing left to do.
  pure def ending(c: Contract): Outcome =
    if (isAltered(c.world)) Refused
    else if (c.local == ALL) Complete
    else if (c.asked.quint) Rejected
    else Missing

  // fraktor-added: the command starts in this world.
  action begin(world: World): bool = all {
    state' = begun(world),
    lastAction' = Begin({ world: world }),
  }

  // fraktor-added: any world.
  action beginAny: bool = {
    nondet before = PARTS.oneOf()
    nondet altered = Set(true, false).oneOf()
    nondet offline = Set(true, false).oneOf()
    nondet bucket = BUCKETS.oneOf()
    nondet mirror = MIRRORS.oneOf()
    nondet base = BASES.oneOf()
    nondet quint = Set(NotAllowed, Faithful, Unfaithful).oneOf()
    nondet strayRow = Set(true, false).oneOf()
    begin({
      before: before, altered: altered, offline: offline, bucket: bucket, mirror: mirror, base: base,
      quint: quint, strayRow: strayRow,
    })
  }

  // fraktor-added: starts in any world.
  action init: bool = beginAny

  // fraktor-added: the health probe decides whether the bucket is asked at all.
  action askProbe: bool = all {
    not(state.probed),
    state' = {
      ...state,
      seen: answered(state.seen, { ...state.seen.asked, probe: true }, NONE),
      probed: true,
      bucketLeft: state.seen.world.bucket != Sick,
    },
    lastAction' = AskProbe,
  }

  // fraktor-added: the bucket gives out what it has and is used up.
  action askBucket: bool = all {
    state.probed,
    mayAsk(state.seen),
    state.bucketLeft,
    state' = {
      ...state,
      seen: answered(state.seen, { ...state.seen.asked, bucket: true }, bucketHas(state.seen.world)),
      bucketLeft: false,
    },
    lastAction' = AskBucket,
  }

  // fraktor-added: the mirror is asked when the bucket is used up or not available.
  action askMirror: bool = all {
    state.probed,
    mayAsk(state.seen),
    not(state.bucketLeft),
    state.mirrorLeft,
    state' = {
      ...state,
      seen: answered(state.seen, { ...state.seen.asked, mirror: true }, mirrorHas(state.seen.world)),
      mirrorLeft: false,
    },
    lastAction' = AskMirror,
  }

  // fraktor-added: the snapshot of the base commit has what the one of the checkout lacks.
  action askBase: bool = all {
    state.probed,
    mayAsk(state.seen),
    not(state.bucketLeft or state.mirrorLeft),
    state.baseLeft,
    state' = {
      ...state,
      seen: answered(state.seen, { ...state.seen.asked, base: true }, baseHas(state.seen.world)),
      baseLeft: false,
    },
    lastAction' = AskBase,
  }

  // fraktor-added: Quint writes what no server has. Other bytes are not stored and end the command.
  action runQuint: bool = all {
    state.probed,
    lacks(state.seen),
    not(serverLeft(state)),
    state.quintLeft,
    state' = {
      ...state,
      seen: answered(
        state.seen,
        { ...state.seen.asked, quint: true },
        if (state.seen.world.quint == Faithful) ALL else NONE
      ),
      quintLeft: false,
    },
    lastAction' = RunQuint,
  }

  // fraktor-added: the command ends when nothing is missing or nothing is left to ask.
  action finish: bool = all {
    state.seen.outcome == Running,
    state.probed,
    state.seen.local == ALL or not(serverLeft(state) or state.quintLeft),
    state' = { ...state, seen: { ...state.seen, outcome: ending(state.seen) } },
    lastAction' = Finish,
  }

  // fraktor-added: `size-cap` judges the checkout, with or without its traces.
  action judgeRows: bool = all {
    state.seen.outcome != Running,
    state.seen.gate == NotJudged,
    state' = {
      ...state,
      seen: { ...state.seen, gate: if (state.seen.world.strayRow) StaleRow else Passed },
    },
    lastAction' = JudgeRows,
  }

  // fraktor-added: next-state relation of the model. A new run starts when one has ended.
  action step: bool = any {
    askProbe,
    askBucket,
    askMirror,
    askBase,
    runQuint,
    finish,
    judgeRows,
    all { state.seen.outcome != Running, beginAny },
  }

  // fraktor-added: negative control, a loop that gives up although the mirror has another snapshot.
  action mutantSkipMirror: bool = all {
    state.mirrorLeft or state.baseLeft,
    state' = { ...state, seen: { ...state.seen, outcome: Missing } },
    lastAction' = MutantSkipMirror,
  }

  // fraktor-added: negative control, a loop that succeeds although a trace is missing or Quint wrote
  // another one, and a gate that takes every row whose trace is missing.
  action mutantAcceptMissing: bool = all {
    state.seen.local != ALL,
    state' = {
      ...state,
      seen: {
        ...state.seen,
        outcome: if (state.seen.outcome == Running) Complete else state.seen.outcome,
        gate: if (state.seen.outcome == Running) NotJudged else Passed,
      },
    },
    lastAction' = MutantAcceptMissing,
  }

  // fraktor-added: negative control, a loop that does not know `--offline`, or that takes an altered
  // trace for a missing one.
  action mutantIgnoreOffline: bool = all {
    state.seen.world.offline or isAltered(state.seen.world),
    state' = {
      ...state,
      seen: answered(state.seen, { ...state.seen.asked, probe: true }, NONE),
    },
    lastAction' = MutantIgnoreOffline,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a complete checkout asks nobody.
  run alreadyLocalTest = begin({ ...GAP, before: ALL, quint: Faithful })
    .then(finish).expect(state.seen.outcome == Complete and state.seen.asked == NOBODY and invariant)

  // fraktor-added: offline, an incomplete checkout fails without a request, and no row is stale.
  run offlineTest = begin({ ...GAP, offline: true })
    .then(finish).expect(state.seen.outcome == Missing and state.seen.asked == NOBODY and invariant)
    .then(judgeRows).expect(state.seen.gate == Passed and invariant)

  // fraktor-added: an altered trace is refused, although the bucket has the right one.
  run alteredTest = begin({ ...GAP, bucket: Serving(ALL), altered: true, quint: Faithful })
    .then(finish)
    .expect(and {
      state.seen.outcome == Refused, state.seen.asked == NOBODY, state.seen.local == NONE, invariant,
    })
    .then(judgeRows).expect(state.seen.gate == Passed and invariant)

  // fraktor-added: the trace beside the altered one stays, also offline.
  run alteredBesideTest = begin({ ...GAP, before: FIRST, altered: true, offline: true })
    .then(finish)
    .expect(state.seen.outcome == Refused and state.seen.local == FIRST and invariant)

  // fraktor-added: a bucket with everything makes the mirror needless.
  run fullBucketTest = begin({ ...GAP, bucket: Serving(ALL) })
    .then(askProbe).then(askBucket).then(finish)
    .expect(state.seen.outcome == Complete and not(state.seen.asked.mirror) and invariant)
    .then(judgeRows).expect(state.seen.gate == Passed and invariant)

  // fraktor-added: the mirror fills the gap of the bucket.
  run partialBucketTest = begin(GAP)
    .then(askProbe).then(askBucket).expect(state.seen.local == FIRST and invariant)
    .then(askMirror).expect(state.seen.local == ALL and invariant)
    .then(finish).expect(state.seen.outcome == Complete and invariant)

  // fraktor-added: the mirror replaces a bucket that fails its probe.
  run sickBucketTest = begin({ ...GAP, bucket: Sick })
    .then(askProbe).then(askMirror).then(finish)
    .expect(state.seen.outcome == Complete and not(state.seen.asked.bucket) and invariant)

  // fraktor-added: the mirror replaces a bucket that refuses every request.
  run refusingBucketTest = begin({ ...GAP, bucket: Refusing })
    .then(askProbe).then(askBucket).expect(state.seen.local == NONE and invariant)
    .then(askMirror).then(finish).expect(state.seen.outcome == Complete and invariant)

  // fraktor-added: without a bucket the mirror comes first.
  run noBucketTest = begin({ ...GAP, bucket: NoBucket })
    .then(askMirror).then(finish)
    .expect(state.seen.outcome == Complete and not(state.seen.asked.probe) and invariant)

  // fraktor-added: both sources are used up, and the second trace is still missing.
  run exhaustedTest = begin(EXHAUSTED)
    .then(askProbe).then(askBucket).then(askMirror)
    .then(finish).expect(state.seen.outcome == Missing and invariant)

  // fraktor-added: no source at all.
  run noSourceTest = begin({ ...GAP, bucket: NoBucket, mirror: NoMirror })
    .then(finish).expect(state.seen.outcome == Missing and invariant)

  // fraktor-added: the base has every trace that the newer manifests kept, and Quint does not run.
  run baseTest = begin({ ...NEWER, base: BaseSnapshot(ALL) })
    .then(askMirror).expect(state.seen.local == NONE and invariant)
    .then(askBase).expect(state.seen.local == ALL and invariant)
    .then(finish).expect(state.seen.outcome == Complete and not(state.seen.asked.quint) and invariant)

  // fraktor-added: Quint writes the one trace that is new.
  run generatedTest = begin(NEWER)
    .then(askMirror).then(askBase).expect(state.seen.local == FIRST and invariant)
    .then(runQuint).expect(state.seen.local == ALL and invariant)
    .then(finish).expect(state.seen.outcome == Complete and invariant)

  // fraktor-added: Quint needs no network.
  run offlineGeneratedTest = begin({ ...NEWER, offline: true })
    .then(runQuint).then(finish)
    .expect(state.seen.outcome == Complete and not(state.seen.asked.mirror) and invariant)

  // fraktor-added: other bytes than the manifest says are refused, and the trace stays missing.
  run rejectedTest = begin({ ...NEWER, quint: Unfaithful })
    .then(askMirror).then(askBase).then(runQuint)
    .expect(state.seen.local == FIRST and invariant)
    .then(finish).expect(state.seen.outcome == Rejected and invariant)

  // fraktor-added: a row for a trace that no manifest names is stale, also without the other traces.
  run strayRowTest = begin({ ...GAP, offline: true, strayRow: true })
    .then(finish).then(judgeRows).expect(state.seen.gate == StaleRow and invariant)

  // fraktor-added: the first negative control breaks the contract, at each of the two snapshots.
  run mutantSkipMirrorTest = begin(GAP)
    .then(askProbe).then(askBucket).then(mutantSkipMirror).expect(not(outcomeIsRight(state.seen)))
    .then(begin({ ...NEWER, quint: NotAllowed }))
    .then(askMirror).then(mutantSkipMirror).expect(not(outcomeIsRight(state.seen)))

  // fraktor-added: the second negative control breaks the contract without a source, after Quint wrote
  // other bytes, and with a row for a trace that no manifest names.
  run mutantAcceptMissingTest = begin(EXHAUSTED)
    .then(askProbe).then(askBucket).then(askMirror).then(mutantAcceptMissing)
    .expect(not(outcomeIsRight(state.seen)))
    .then(begin({ ...NEWER, offline: true, quint: Unfaithful }))
    .then(runQuint).then(mutantAcceptMissing).expect(not(outcomeIsRight(state.seen)))
    .then(begin({ ...GAP, offline: true, strayRow: true }))
    .then(finish).then(mutantAcceptMissing).expect(not(gateIsRight(state.seen)))

  // fraktor-added: the third negative control breaks the contract offline and with an altered trace.
  run mutantIgnoreOfflineTest = begin({ ...GAP, offline: true })
    .then(mutantIgnoreOffline).expect(not(requestsAreRight(state.seen)))
    .then(begin({ ...GAP, altered: true }))
    .then(mutantIgnoreOffline).expect(not(requestsAreRight(state.seen)))
}
