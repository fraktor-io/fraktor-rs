// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which sources `xtask itf-cache fetch` asks for the traces that a checkout lacks, and how it ends.
//
// The command looks at the local traces, asks the health probe of the S3 bucket, and then asks the
// bucket and the HTTPS mirror, each at most once and only for what is still missing. It succeeds
// when every trace is local and fails when no source is left. This is a model of its own, because
// the specs of `itf-cache-domain` describe the manifests and the traces at rest and have no source.
//
// The model has two traces. An object with other content than its manifest says is not in it: that
// stops the command at once, and `tests/itf_cache_remote.rs` covers it.
//
// Pekko: no counterpart.
module itf_cache_fetch_rules {
  // fraktor-added: the traces that the manifests name.
  type Trace = First | Second

  // fraktor-added: what the server of a source sees. The probe belongs to the bucket.
  type Request = Probe | Bucket | Mirror

  // fraktor-added: the bucket is not configured, fails its probe, refuses the key, or serves the
  // traces that it has.
  type BucketKind = NoBucket | Sick | Refusing | Serving(Set[Trace])

  // fraktor-added: the mirror is not configured, has no snapshot, or has one with these traces.
  type MirrorKind = NoMirror | NoSnapshot | Snapshot(Set[Trace])

  // fraktor-added: how the command ended.
  type Outcome = Running | Complete | Missing

  // fraktor-added: what surrounds one run of the command.
  type World = { before: Set[Trace], offline: bool, bucket: BucketKind, mirror: MirrorKind }

  // fraktor-added: one run, as the user and the servers see it.
  type Contract = { world: World, local: Set[Trace], asked: List[Request], outcome: Outcome }

  // fraktor-added: every trace.
  pure val TRACES: Set[Trace] = Set(First, Second)

  // fraktor-added: what the bucket gives out.
  pure def bucketHas(world: World): Set[Trace] = match world.bucket {
    | Serving(traces) => traces
    | _ => Set()
  }

  // fraktor-added: what the mirror gives out.
  pure def mirrorHas(world: World): Set[Trace] = match world.mirror {
    | Snapshot(traces) => traces
    | _ => Set()
  }

  // fraktor-added: a request has been sent.
  pure def has(c: Contract, request: Request): bool =
    c.asked.indices().exists(i => c.asked[i] == request)

  // fraktor-added: the command succeeds only with every trace, and fails only when one is missing
  // that no source could give, or when it may not ask.
  pure def outcomeIsRight(c: Contract): bool = match c.outcome {
    | Running => true
    | Complete => c.local == TRACES
    | Missing => and {
        c.local != TRACES,
        c.world.offline or
          bucketHas(c.world).union(mirrorHas(c.world)).subseteq(c.local),
      }
  }

  // fraktor-added: nothing is sent offline or for a complete checkout, no source is asked twice, and
  // the bucket comes before the mirror, which is asked only for what the bucket left open.
  pure def requestsAreRight(c: Contract): bool = and {
    c.world.offline or c.world.before == TRACES implies c.asked == [],
    Set([], [Probe], [Mirror], [Probe, Bucket], [Probe, Mirror], [Probe, Bucket, Mirror])
      .contains(c.asked),
    has(c, Mirror) implies c.world.before.union(bucketHas(c.world)) != TRACES,
    has(c, Bucket) implies c.world.bucket != Sick,
  }

  // fraktor-added: a run keeps what was local and adds only what an asked source has.
  pure def tracesAreRight(c: Contract): bool = and {
    c.world.before.subseteq(c.local),
    c.local.subseteq(c.world.before
      .union(if (has(c, Bucket)) bucketHas(c.world) else Set())
      .union(if (has(c, Mirror)) mirrorHas(c.world) else Set())),
  }

  // fraktor-added: what every run keeps to.
  pure def contractHolds(c: Contract): bool =
    and { outcomeIsRight(c), requestsAreRight(c), tracesAreRight(c) }
}

module itf_cache_fetch_boundary {
  import itf_cache_fetch_rules.*

  // fraktor-added: the bucket lacks a trace that the mirror has.
  pure val GAP: World =
    { before: Set(), offline: false, bucket: Serving(Set(First)), mirror: Snapshot(TRACES) }

  // fraktor-added: no source has the second trace.
  pure val EXHAUSTED: World = { ...GAP, mirror: Snapshot(Set(First)) }

  // fraktor-added: every kind of bucket.
  pure val BUCKETS: Set[BucketKind] =
    Set(NoBucket, Sick, Refusing).union(TRACES.powerset().map(traces => Serving(traces)))

  // fraktor-added: every kind of mirror.
  pure val MIRRORS: Set[MirrorKind] =
    Set(NoMirror, NoSnapshot).union(TRACES.powerset().map(traces => Snapshot(traces)))

  // fraktor-added: one record. `probed` says that the health probe is done or not needed, and the
  // other two which source the loop can still ask.
  type State = { seen: Contract, probed: bool, bucketLeft: bool, mirrorLeft: bool }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ world: World })
    | AskProbe
    | AskBucket
    | AskMirror
    | Finish
    | MutantSkipMirror
    | MutantAcceptMissing
    | MutantIgnoreOffline

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the command may use the network and has a reason to.
  pure def mayAsk(c: Contract): bool =
    and { c.outcome == Running, not(c.world.offline), c.local != TRACES }

  // fraktor-added: the command has looked at the local traces.
  pure def begun(world: World): State = {
    seen: { world: world, local: world.before, asked: [], outcome: Running },
    probed: world.offline or world.before == TRACES or world.bucket == NoBucket,
    bucketLeft: false,
    mirrorLeft: world.mirror != NoMirror,
  }

  // fraktor-added: the contract after `request` gave out `traces`.
  pure def answered(c: Contract, request: Request, traces: Set[Trace]): Contract =
    { ...c, local: c.local.union(traces), asked: c.asked.append(request) }

  // fraktor-added: the command starts in this world.
  action begin(world: World): bool = all {
    state' = begun(world),
    lastAction' = Begin({ world: world }),
  }

  // fraktor-added: any world.
  action beginAny: bool = {
    nondet before = TRACES.powerset().oneOf()
    nondet offline = Set(true, false).oneOf()
    nondet bucket = BUCKETS.oneOf()
    nondet mirror = MIRRORS.oneOf()
    begin({ before: before, offline: offline, bucket: bucket, mirror: mirror })
  }

  // fraktor-added: starts in any world.
  action init: bool = beginAny

  // fraktor-added: the health probe decides whether the bucket is asked at all.
  action askProbe: bool = all {
    not(state.probed),
    state' = {
      ...state,
      seen: answered(state.seen, Probe, Set()),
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
      seen: answered(state.seen, Bucket, bucketHas(state.seen.world)),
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
      seen: answered(state.seen, Mirror, mirrorHas(state.seen.world)),
      mirrorLeft: false,
    },
    lastAction' = AskMirror,
  }

  // fraktor-added: the command ends when nothing is missing or nothing is left to ask.
  action finish: bool = all {
    state.seen.outcome == Running,
    state.probed,
    not(mayAsk(state.seen)) or not(state.bucketLeft or state.mirrorLeft),
    state' = {
      ...state,
      seen: { ...state.seen, outcome: if (state.seen.local == TRACES) Complete else Missing },
    },
    lastAction' = Finish,
  }

  // fraktor-added: next-state relation of the model. A new run starts when one has ended.
  action step: bool = any {
    askProbe,
    askBucket,
    askMirror,
    finish,
    all { state.seen.outcome != Running, beginAny },
  }

  // fraktor-added: negative control, a loop that gives up after the bucket.
  action mutantSkipMirror: bool = all {
    state.mirrorLeft,
    state' = { ...state, seen: { ...state.seen, outcome: Missing } },
    lastAction' = MutantSkipMirror,
  }

  // fraktor-added: negative control, a loop that succeeds although a trace is missing.
  action mutantAcceptMissing: bool = all {
    state.seen.local != TRACES,
    state' = { ...state, seen: { ...state.seen, outcome: Complete } },
    lastAction' = MutantAcceptMissing,
  }

  // fraktor-added: negative control, a loop that does not know `--offline`.
  action mutantIgnoreOffline: bool = all {
    state.seen.world.offline,
    state' = { ...state, seen: answered(state.seen, Probe, Set()) },
    lastAction' = MutantIgnoreOffline,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a complete checkout asks nobody.
  run alreadyLocalTest = begin({ ...GAP, before: TRACES })
    .then(finish).expect(state.seen.outcome == Complete and state.seen.asked == [] and invariant)

  // fraktor-added: offline, an incomplete checkout fails without a request.
  run offlineTest = begin({ ...GAP, offline: true })
    .then(finish).expect(state.seen.outcome == Missing and state.seen.asked == [] and invariant)

  // fraktor-added: a bucket with everything makes the mirror needless.
  run fullBucketTest = begin({ ...GAP, bucket: Serving(TRACES) })
    .then(askProbe).then(askBucket).then(finish)
    .expect(state.seen.outcome == Complete and not(has(state.seen, Mirror)) and invariant)

  // fraktor-added: the mirror fills the gap of the bucket.
  run partialBucketTest = begin(GAP)
    .then(askProbe).then(askBucket).expect(state.seen.local == Set(First) and invariant)
    .then(askMirror).expect(state.seen.local == TRACES and invariant)
    .then(finish).expect(state.seen.outcome == Complete and invariant)

  // fraktor-added: the mirror replaces a bucket that fails its probe.
  run sickBucketTest = begin({ ...GAP, bucket: Sick })
    .then(askProbe).then(askMirror).then(finish)
    .expect(state.seen.outcome == Complete and not(has(state.seen, Bucket)) and invariant)

  // fraktor-added: the mirror replaces a bucket that refuses every request.
  run refusingBucketTest = begin({ ...GAP, bucket: Refusing })
    .then(askProbe).then(askBucket).expect(state.seen.local == Set() and invariant)
    .then(askMirror).then(finish).expect(state.seen.outcome == Complete and invariant)

  // fraktor-added: without a bucket the mirror comes first.
  run noBucketTest = begin({ ...GAP, bucket: NoBucket })
    .then(askMirror).then(finish)
    .expect(state.seen.outcome == Complete and state.seen.asked == [Mirror] and invariant)

  // fraktor-added: both sources are used up, and the second trace is still missing.
  run exhaustedTest = begin(EXHAUSTED)
    .then(askProbe).then(askBucket).then(askMirror)
    .then(finish).expect(state.seen.outcome == Missing and invariant)

  // fraktor-added: no source at all.
  run noSourceTest = begin({ ...GAP, bucket: NoBucket, mirror: NoMirror })
    .then(finish).expect(state.seen.outcome == Missing and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantSkipMirrorTest = begin(GAP)
    .then(askProbe).then(askBucket).then(mutantSkipMirror).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantAcceptMissingTest = begin(EXHAUSTED)
    .then(askProbe).then(askBucket).then(askMirror).then(mutantAcceptMissing)
    .expect(not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantIgnoreOfflineTest = begin({ ...GAP, offline: true })
    .then(mutantIgnoreOffline).expect(not(invariant))
}
