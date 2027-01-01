// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a supervisor hands the messages of a restart out one by one, and how a failure inside an unstash
// finds its way to the behavior that gets the signal.
//
// An unstash that a failure leaves puts one layer around it, with the behavior that the unstash ran. The
// supervisor looks for the type below one layer. If it is the one that it handles, it sends `PreRestart`
// to the behavior of the outermost layer, and only logs what that signal throws. Any other failure goes
// past it, and the adapter of the actor takes the outermost layer off and sends `PostStop` in the same
// way. What lies between the supervisor and the unstash, here an interceptor and a second supervisor,
// gets neither signal. It does get the signal of a failure without an unstash inside it.
//
// A guard, which is a supervisor inside an unstash, does the same with the layers that the failure has
// when it gets there. The unstash around the guard still runs then, and has put none around it. A
// behavior that answers the failure of its unstash with one of its own leaves the layer behind (#4063).
//
// A behavior may catch the failure of its unstash and unstash once more. Then it has two failures, each
// with the behavior of its own layer, and hands on either of them (#4063).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-423, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:161-257, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:636-710, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1202-1236
// Differences: none.
//
// Pekko keeps the behavior of a layer in the `UnstashException`. fraktor keeps it in the context of the
// actor, tied to that layer, once for each interceptor around the unstash, when the unstash puts the
// layer around the failure, and goes down to the one that the unstash ran for the signal. No step
// tells the two apart: `mutantSignalItself` is the choice of the one with the supervisor around it
// (#3973), `mutantPreRestartFromOutside` and `mutantPostStopFromOutside` of one with the interceptor
// around it (#3994), `mutantGuardMissesTheUnstash` of none while an outer unstash runs,
// `mutantInstallTheReplaced` of one whose failure is gone, and `mutantPickTheOther` of the one that
// belongs to the other failure of the turn (#4063).
//
// Left out:
// - The backoff itself, and the children that a restart stops, which `typed_supervision_contract.qnt` has.
module restart_stash_impl {
  import restart_stash_rules as contract from "../interface/restart_stash_contract"

  // fraktor-added: bound of the messages in one walk.
  pure val MAX_TOLD = 4

  // fraktor-added: every kind of message.
  pure val KINDS: Set[contract::Kind] = Set(
    contract::Work, contract::Become, contract::Decline, contract::Stop, contract::Fail, contract::Escape,
    contract::Nested, contract::Untidy, contract::Deep, contract::Guarded, contract::Replace, contract::Earlier,
    contract::Later,
  )

  // Where the turn of the actor is. `Running` runs a behavior with `current`, and `Failing` takes a
  // failure outwards. `CleanupFailed` is after a `PreRestart` that failed, and `Escaping` after a failure
  // that went past the supervisor. `Discarding` sends what is left to the dead letters. `Ending` still
  // owes the behavior its `PostStop`, and `Ended` only the end of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-423
  type Phase = Resting | HandingOut | Running | Failing | CleanupFailed | Escaping | Discarding | Ending | Ended

  // The setup of the restarted behavior answers with a behavior that runs, or with `stopped`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-248
  type Begin = Runs | StartsStopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-290
  type Input = { id: int, kind: contract::Kind }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:373-380
  type State = {
    phase: Phase,
    // The behavior of the actor, counted from its last start.
    behavior: int,
    // Whether the supervisor has a stash (`restartingInProgress`), and the messages in it.
    isRestarting: bool,
    stash: List[Input],
    // The message in this turn, whether it comes from that stash, and the behavior that takes it.
    current: Input,
    isHandedOut: bool,
    taker: int,
    // Whether the message has made a behavior fail.
    hasFailed: bool,
    // The behaviors that the unstashes which still run have started, the outermost one first.
    running: List[int],
    // The behaviors of the layers around the failure, the outermost one last.
    layers: List[int],
    // The behaviors of the failures that the behavior of the actor has caught to hand one of them on.
    caught: List[int],
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an actor that has started and that nobody has told anything.
  pure val initial: State = {
    phase: Resting, behavior: 1, isRestarting: false, stash: [], current: { id: 0, kind: contract::Work },
    isHandedOut: false, taker: 1, hasFailed: false, running: [], layers: [], caught: [],
    seen: contract::UNTOLD,
  }

  // How many of the unstashes that run belong to the behaviors, and not to the restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:167-190
  pure def ownRunning(s: State): int = s.running.length() - (if (s.isHandedOut) 1 else 0)

  // Whether the behavior of the actor has the message, and has not done anything with it yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:202-209
  pure def isUntouched(s: State): bool = s.phase == Running and ownRunning(s) == 0

  // How many unstashes of the behaviors a message goes through, also those that leave no layer around a
  // failure of the behavior of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  pure def unstashesOf(kind: contract::Kind): int =
    if (kind == contract::Guarded) 2
    else if (kind == contract::Replace) 1
    else contract::ownUnstashes(kind)

  // Whether a behavior still has to unstash the message further.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-209
  pure def mustUnstash(s: State): bool = ownRunning(s) < unstashesOf(s.current.kind)

  // The behavior that the next unstash runs. The one below a guard is the next one of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-209
  pure def unstashedNext(s: State): int =
    if (s.current.kind != contract::Guarded) -ownRunning(s) else if (ownRunning(s) == 0) s.behavior + 1 else 0

  // Whether the failure is at the guard, which the outer unstash runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  pure def isAtGuard(s: State): bool =
    s.phase == Failing and s.current.kind == contract::Guarded and ownRunning(s) == 1

  // Whether the behavior of the actor has the failure of its unstash, and answers with one of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  pure def mustReplace(s: State): bool =
    s.phase == Failing and s.current.kind == contract::Replace and ownRunning(s) == 0 and s.layers != []

  // Whether the behavior of the actor has a failure of one of its two unstashes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  pure def hasOneOfTwo(s: State): bool = and {
    s.phase == Failing,
    s.current.kind == contract::Earlier or s.current.kind == contract::Later,
    ownRunning(s) == 0,
  }

  // Whether the behavior of the actor still unstashes the message a second time.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  pure def mustUnstashAgain(s: State): bool = hasOneOfTwo(s) and s.caught == [] and s.layers != []

  // Whether the behavior of the actor has both failures, and has not handed one on yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  pure def mustPick(s: State): bool = hasOneOfTwo(s) and s.caught.length() == 1

  // Whether the behavior of the actor has caught the failure, which goes no further by itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  pure def isCaught(s: State): bool = mustReplace(s) or mustUnstashAgain(s) or mustPick(s)

  // Whether the failure is at the supervisor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  pure def isAtSupervisor(s: State): bool = s.phase == Failing and s.running == [] and not(isCaught(s))

  // The layers of the failure that the behavior of the actor hands on, the one of its first unstash if
  // `isFirst`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  pure def picked(s: State, isFirst: bool): State =
    { ...s, layers: if (isFirst) [s.caught[0]] else s.layers, caught: s.caught.append(failed(s)) }

  // The behavior that a signal goes to: the one of the outermost layer, or the one of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:330-333
  pure def failed(s: State): int = if (s.layers == []) s.behavior else s.layers[s.layers.length() - 1]

  // Whether the type below one layer is the one that the supervisor handles.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  pure def isMatched(s: State): bool = contract::isNamed(s.current.kind) and s.layers.length() <= 1

  // Where the turn goes on after a message that the behavior is alive after.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:223-224
  pure def goesOn(s: State): Phase = if (s.isHandedOut) HandingOut else Resting

  // Whether `handler` is a behavior that an unstash of a behavior runs, and not one of the actor. Each of
  // them fails at its last signal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  pure def isUnstashed(handler: int): bool = handler <= 0

  // `handler` gets the signal, where the contract knows which one was due. `isIntercepted` says whether
  // the interceptor around the behavior of the actor passes it on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:347-348
  pure def signalled(
    s: State, signal: contract::Signal, handler: int, isIntercepted: bool,
  ): contract::Contract = contract::signalled(
    s.seen,
    { signal: signal, to: handler, isIntercepted: isIntercepted },
    contract::signalDue(s.current.kind, s.isHandedOut, s.taker),
  )

  // The supervisor sends `PreRestart` and prepares the one restart. What waits stays in its stash.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:347-380
  pure def restarted(s: State, isIntercepted: bool): State = {
    ...s,
    phase: if (isUnstashed(failed(s))) CleanupFailed else Resting,
    isRestarting: true,
    seen: signalled(s, contract::PreRestart, failed(s), isIntercepted),
  }

  // The guard has signalled `handler`, and the message is done.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:346-355
  pure def guarded(s: State, handler: int): State = {
    ...s,
    phase: goesOn(s),
    behavior: s.running[s.running.length() - 1],
    hasFailed: false,
    running: [],
    layers: [],
    seen: contract::guardedOne(
      s.seen,
      { signal: contract::PreRestart, to: handler, isIntercepted: false },
      contract::signalDue(s.current.kind, s.isHandedOut, s.taker),
    ),
  }

  // fraktor-added: an actor that has started and that nobody has told anything.
  action init: bool = state' = initial

  // The supervisor gets a message. It stashes the message while the restart goes on, and hands it to the
  // behavior otherwise.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-296
  action receive(kind: contract::Kind): bool = all {
    state.phase == Resting,
    not(state.seen.seen.stopped),
    state.seen.told < MAX_TOLD,
    val input = { id: state.seen.told + 1, kind: kind }
    val seen = contract::toldOne(state.seen)
    state' = {
      if (state.isRestarting) { ...state, stash: state.stash.append(input), seen: seen }
      else {
        ...state, phase: Running, current: input, isHandedOut: false, taker: state.behavior, hasFailed: false,
        layers: [], caught: [], seen: seen,
      }
    },
  }

  // fraktor-added: picks what the behavior does with the message.
  action tell: bool = {
    nondet kind = KINDS.oneOf()
    receive(kind)
  }

  // The backoff ends, and the behavior starts again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-411
  action startAs(begin: Begin): bool = all {
    state.phase == Resting,
    state.isRestarting,
    state' = {
      ...state,
      phase: if (begin == Runs) HandingOut else Discarding,
      behavior: 1,
      hasFailed: false,
      layers: [],
      seen: contract::startedAgain(state.seen),
    },
  }

  // fraktor-added: picks how the behavior starts.
  action startAgain: bool = {
    nondet begin = Set(Runs, StartsStopped).oneOf()
    startAs(begin)
  }

  // The unstash of the restart takes the next message, and runs the behavior of the actor with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:197-209
  action handOut: bool = all {
    state.phase == HandingOut,
    state.stash != [],
    state' = {
      ...state,
      phase: Running,
      stash: state.stash.tail(),
      current: state.stash.head(),
      isHandedOut: true,
      taker: state.behavior,
      running: [state.behavior],
      caught: [],
    },
  }

  // Nothing waits any more. The supervisor gives its stash up.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:411-414
  action finishHandOut: bool = all {
    state.phase == HandingOut,
    state.stash == [],
    state' = { ...state, phase: Resting, isRestarting: false },
  }

  // The behavior of the actor does what the message says, without an unstash of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-228
  action interpret: bool = all {
    isUntouched(state),
    not(mustUnstash(state)),
    val kind = state.current.kind
    val fails = kind == contract::Fail or kind == contract::Escape
    val place = if (kind == contract::Decline) contract::Unhandled else contract::Handled
    state' = {
      ...state,
      behavior: if (kind == contract::Become) state.behavior + 1 else state.behavior,
      phase: {
        if (fails) Failing
        else if (kind == contract::Stop) { if (state.isHandedOut) Discarding else Ending }
        else goesOn(state)
      },
      hasFailed: fails,
      running: if (fails) state.running else [],
      seen: contract::endedOne(state.seen, state.current.id, place),
    },
  }

  // The innermost behavior unstashes the message into one more behavior.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:197-209
  action unstash: bool = all {
    state.phase == Running,
    mustUnstash(state),
    state' = {
      ...state,
      running: state.running.append(unstashedNext(state)),
      seen: if (isUntouched(state)) contract::endedOne(state.seen, state.current.id, contract::Handled) else state.seen,
    },
  }

  // The behavior inside the unstashes of the behaviors fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-210
  action failInside: bool = all {
    state.phase == Running,
    ownRunning(state) > 0,
    not(mustUnstash(state)),
    state' = { ...state, phase: Failing, hasFailed: true },
  }

  // The failure leaves the innermost unstash, which puts its layer around it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  action leaveUnstash: bool = all {
    state.phase == Failing,
    state.running != [],
    not(isAtGuard(state)),
    not(isCaught(state)),
    val last = state.running.length() - 1
    state' = { ...state, running: state.running.slice(0, last), layers: state.layers.append(state.running[last]) },
  }

  // The guard sends `PreRestart` to the behavior of the layer, and logs what that signal throws. It starts
  // the behavior below itself again at once, and the outer unstash goes on with that one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-355
  action guard: bool = all {
    isAtGuard(state),
    state' = guarded(state, failed(state)),
  }

  // The behavior of the actor catches the failure of its unstash and fails with another one, which has no
  // layer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  action replaceFailure: bool = all {
    mustReplace(state),
    state' = { ...state, layers: [] },
  }

  // The behavior of the actor catches the failure of its unstash, and unstashes the message into a second
  // behavior.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  action unstashAgain: bool = all {
    mustUnstashAgain(state),
    state' = { ...state, phase: Running, running: state.running.append(-1), layers: [], caught: [failed(state)] },
  }

  // The behavior of the actor has two failures, and hands one of them on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  action pickFailure: bool = all {
    mustPick(state),
    state' = picked(state, state.current.kind == contract::Earlier),
  }

  // The failure reaches the supervisor, and has the type that it handles.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  action supervise: bool = all {
    isAtSupervisor(state),
    isMatched(state),
    state' = restarted(state, not(isUnstashed(failed(state)))),
  }

  // `PreRestart` has failed. The supervisor logs that, and the one restart goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:349-353
  action logCleanupFailure: bool = all {
    state.phase == CleanupFailed,
    state' = { ...state, phase: Resting },
  }

  // The failure reaches the supervisor, which does not handle what it sees below one layer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:337
  action passOn: bool = all {
    isAtSupervisor(state),
    not(isMatched(state)),
    state' = { ...state, phase: Escaping },
  }

  // The adapter installs the behavior of the outermost layer, and takes that layer off.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  action takeLayerOff: bool = all {
    state.phase == Escaping,
    state' = {
      ...state,
      phase: Ending,
      behavior: failed(state),
      layers: if (state.layers == []) [] else state.layers.slice(0, state.layers.length() - 1),
    },
  }

  // The adapter sends `PostStop` to the behavior that it has. What that signal throws starts nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
  action postStop: bool = all {
    state.phase == Ending,
    state' = {
      ...state,
      phase: Ended,
      seen: signalled(state, contract::PostStop, state.behavior, not(isUnstashed(state.behavior))),
    },
  }

  // The unstash of the restart sends the next message to the dead letters.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:251-257
  action discard: bool = all {
    state.phase == Discarding,
    state.stash != [],
    state' = {
      ...state,
      stash: state.stash.tail(),
      seen: contract::endedOne(state.seen, state.stash.head().id, contract::Dead),
    },
  }

  // The stash is empty. The placeholder of the actor takes no `PostStop`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:225-227
  action finishDiscard: bool = all {
    state.phase == Discarding,
    state.stash == [],
    state' = { ...state, phase: Ended, isRestarting: false },
  }

  // The actor ends, and its parent hears why.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
  action end: bool = all {
    state.phase == Ended,
    val cause = if (state.layers == []) contract::OwnFailure else contract::UnstashLayer
    state' = {
      ...state,
      phase: Resting,
      isRestarting: false,
      stash: [],
      seen: {
        if (state.hasFailed) contract::gaveUp(state.seen, cause, contract::causeDue(state.current.kind, state.isHandedOut))
        else contract::stopped(state.seen)
      },
    },
  }

  // The actor has stopped, and nothing happens any more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
  action rest: bool = all {
    state.phase == Resting,
    state.seen.seen.stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    tell,
    startAgain,
    handOut,
    finishHandOut,
    interpret,
    unstash,
    failInside,
    leaveUnstash,
    guard,
    replaceFailure,
    unstashAgain,
    pickFailure,
    supervise,
    logCleanupFailure,
    passOn,
    takeLayerOff,
    postStop,
    discard,
    finishDiscard,
    end,
    rest,
  }

  // fraktor-added: negative control, the defect of #3973: the supervisor gets the signal itself, and
  // handles what the signal throws as a new failure.
  action mutantSignalItself: bool = all {
    state.phase == CleanupFailed,
    state.current.kind == contract::Untidy,
    state' = { ...restarted(state, false), phase: Resting },
  }

  // fraktor-added: next-state relation with `mutantSignalItself`.
  action mutantStepSignalItself: bool = any { step, mutantSignalItself }

  // fraktor-added: negative control, a defect of #3994: `PreRestart` passes what is around the unstash.
  action mutantPreRestartFromOutside: bool = all {
    isAtSupervisor(state),
    isMatched(state),
    isUnstashed(failed(state)),
    state' = restarted(state, true),
  }

  // fraktor-added: next-state relation with `mutantPreRestartFromOutside`.
  action mutantStepPreRestartFromOutside: bool = any { step, mutantPreRestartFromOutside }

  // fraktor-added: negative control, a defect of #3994: `PostStop` passes what is around the unstash.
  action mutantPostStopFromOutside: bool = all {
    state.phase == Ending,
    isUnstashed(state.behavior),
    state' = { ...state, phase: Ended, seen: signalled(state, contract::PostStop, state.behavior, true) },
  }

  // fraktor-added: next-state relation with `mutantPostStopFromOutside`.
  action mutantStepPostStopFromOutside: bool = any { step, mutantPostStopFromOutside }

  // fraktor-added: negative control, the defect of #2441: the supervisor looks below every layer.
  action mutantMatchEveryLayer: bool = all {
    isAtSupervisor(state),
    contract::isNamed(state.current.kind) and state.layers.length() > 1,
    state' = restarted(state, not(isUnstashed(failed(state)))),
  }

  // fraktor-added: next-state relation with `mutantMatchEveryLayer`.
  action mutantStepMatchEveryLayer: bool = any { step, mutantMatchEveryLayer }

  // fraktor-added: negative control, a defect of #2414: the adapter installs the innermost behavior.
  action mutantInstallInnermost: bool = all {
    state.phase == Escaping,
    state.layers.length() > 1,
    state' = { ...state, phase: Ending, behavior: state.layers[0], layers: state.layers.tail() },
  }

  // fraktor-added: next-state relation with `mutantInstallInnermost`.
  action mutantStepInstallInnermost: bool = any { step, mutantInstallInnermost }

  // fraktor-added: negative control, a behavior's own unstash that puts no layer around a failure.
  action mutantLeaveWithoutLayer: bool = all {
    state.phase == Failing,
    ownRunning(state) > 0,
    contract::ownUnstashes(state.current.kind) > 0,
    state' = { ...state, running: state.running.slice(0, state.running.length() - 1) },
  }

  // fraktor-added: next-state relation with `mutantLeaveWithoutLayer`.
  action mutantStepLeaveWithoutLayer: bool = any { step, mutantLeaveWithoutLayer }

  // fraktor-added: negative control, a defect of #4063: the guard does not find the layer, because the
  // unstash around it runs, and signals the behavior that this one runs.
  action mutantGuardMissesTheUnstash: bool = all {
    isAtGuard(state),
    state' = guarded(state, state.running[state.running.length() - 1]),
  }

  // fraktor-added: next-state relation with `mutantGuardMissesTheUnstash`.
  action mutantStepGuardMissesTheUnstash: bool = any { step, mutantGuardMissesTheUnstash }

  // fraktor-added: negative control, a defect of #4063: the adapter installs the behavior of a failure
  // that another one has replaced.
  action mutantInstallTheReplaced: bool = all {
    state.phase == Escaping,
    state.current.kind == contract::Replace,
    state.layers == [],
    state' = { ...state, phase: Ending, behavior: 0 },
  }

  // fraktor-added: next-state relation with `mutantInstallTheReplaced`.
  action mutantStepInstallTheReplaced: bool = any { step, mutantInstallTheReplaced }

  // fraktor-added: negative control, a defect of #4063: the behavior that the context gives the supervisor
  // belongs to the other failure of the turn.
  action mutantPickTheOther: bool = all {
    mustPick(state),
    state' = picked(state, state.current.kind == contract::Later),
  }

  // fraktor-added: next-state relation with `mutantPickTheOther`.
  action mutantStepPickTheOther: bool = any { step, mutantPickTheOther }

  // fraktor-added: negative control, a defect of #2414: what is left of the stash just goes away.
  action mutantDropStash: bool = all {
    state.phase == Discarding,
    state.stash != [],
    state' = { ...state, stash: [], seen: { ...state.seen, waiting: 0, lost: state.seen.waiting } },
  }

  // fraktor-added: next-state relation with `mutantDropStash`.
  action mutantStepDropStash: bool = any { step, mutantDropStash }

  // Every message that waits is in the stash of the supervisor, or about to be taken.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-290
  val whatWaitsHasAPlace: bool =
    state.seen.waiting == state.stash.length() + (if (isUntouched(state)) 1 else 0)

  // The supervisor has a stash only from a failure to the end of the restart, and owes a restart only then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:373-414
  val onlyARestartStashes: bool = not(state.isRestarting) implies state.stash == [] and not(state.seen.due)

  // The supervisor and the adapter get a failure once it has left every unstash.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  val aFailureLeavesEveryUnstash: bool =
    state.phase == Running or state.phase == Failing or state.running == []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-423
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.phase == Resting),
    whatWaitsHasAPlace,
    onlyARestartStashes,
    aFailureLeavesEveryUnstash,
  }

  // One failure causes one `PreRestart` and one restart, also when that signal fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:346-355
  run failedPreRestartIsNoNewFailureTest = init
    .then(receive(contract::Untidy)).then(unstash)
    .expect(state.running == [0] and invariant)
    .then(failInside).then(leaveUnstash)
    .expect(state.layers == [0] and invariant)
    .then(supervise)
    .expect(and {
      state.phase == CleanupFailed,
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: 0, isIntercepted: false }],
      invariant,
    })
    .then(logCleanupFailure).then(startAs(Runs)).then(finishHandOut)
    .expect(state.seen.seen.starts == 2 and state.seen.seen.signals.length() == 1 and invariant)

  // The `PostStop` of a behavior inside an unstash passes nothing around the unstash, and a failure at it
  // starts nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
  run failedPostStopStartsNothingTest = init
    .then(receive(contract::Deep)).then(unstash).then(unstash).then(failInside).then(leaveUnstash).then(leaveUnstash)
    .then(passOn).then(takeLayerOff).then(postStop)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PostStop, to: 0, isIntercepted: false }],
      state.phase == Ended and invariant,
    })
    .then(end)
    .expect(state.seen.seen.stopped and state.seen.seen.starts == 1 and invariant)

  // The unstash around the guard still runs when the guard signals. The actor goes on with the behavior
  // below the guard, and its own restart is not due.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-355
  run aGuardSignalsTheUnstashBelowItselfTest = init
    .then(receive(contract::Guarded)).then(unstash).then(unstash)
    .expect(state.running == [2, 0] and invariant)
    .then(failInside).then(leaveUnstash)
    .expect(state.running == [2] and state.layers == [0] and invariant)
    .then(guard)
    .expect(and {
      state.phase == Resting and state.behavior == 2 and not(state.isRestarting),
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: 0, isIntercepted: false }],
      state.seen.seen.starts == 1 and not(state.seen.seen.stopped),
      invariant,
    })

  // A failure without a layer leaves the adapter with the behavior of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  run aReplacedFailureSignalsTheBehaviorOfTheActorTest = init
    .then(receive(contract::Replace)).then(unstash).then(failInside).then(leaveUnstash)
    .expect(state.layers == [0] and invariant)
    .then(replaceFailure).then(passOn).then(takeLayerOff).then(postStop)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PostStop, to: 1, isIntercepted: true }],
      invariant,
    })
    .then(end)
    .expect(state.seen.seen.cause == contract::OwnFailure and invariant)

  // Each of two failures keeps its own behavior, whichever of them goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  run theEarlierOfTwoFailuresKeepsItsBehaviorTest = init
    .then(receive(contract::Earlier)).then(unstash).then(failInside).then(leaveUnstash).then(unstashAgain)
    .expect(state.running == [-1] and state.caught == [0] and invariant)
    .then(failInside).then(leaveUnstash)
    .expect(state.layers == [-1] and state.caught == [0] and invariant)
    .then(pickFailure)
    .expect(state.layers == [0] and invariant)
    .then(supervise)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: 0, isIntercepted: false }],
      invariant,
    })

  // The hand-out of a restart puts its layer around the failure that goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-422
  run theLaterOfTwoFailuresKeepsItsBehaviorTest = init
    .then(receive(contract::Later)).then(unstash).then(failInside).then(leaveUnstash).then(unstashAgain)
    .then(failInside).then(leaveUnstash).then(pickFailure).then(supervise).then(logCleanupFailure)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: -1, isIntercepted: false }],
      invariant,
    })
    .then(receive(contract::Later)).then(startAs(Runs)).then(handOut).then(unstash).then(failInside)
    .then(leaveUnstash).then(unstashAgain)
    .expect(state.running == [1, -1] and invariant)
    .then(failInside).then(leaveUnstash).then(pickFailure).then(leaveUnstash)
    .expect(state.layers == [-1, 1] and invariant)
    .then(passOn).then(takeLayerOff).then(postStop)
    .expect(and {
      state.seen.seen.signals[1] == { signal: contract::PostStop, to: 1, isIntercepted: true },
      invariant,
    })

  // The messages behind a failure wait for the next restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1202-1236
  run failureKeepsTheRestTest = init
    .then(receive(contract::Fail)).then(interpret).then(supervise)
    .then(receive(contract::Fail)).then(receive(contract::Work)).then(startAs(Runs))
    .then(handOut).then(interpret).then(leaveUnstash).then(supervise)
    .expect(state.stash == [{ id: 3, kind: contract::Work }] and state.seen.due and invariant)
    .then(startAs(Runs)).then(handOut).then(interpret).then(finishHandOut)
    .expect(state.seen.seen.ends.length() == 3 and state.seen.seen.starts == 3 and invariant)

  // "deal with stop", for a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:688-710
  run stopDiscardsTheRestTest = init
    .then(receive(contract::Fail)).then(interpret).then(supervise)
    .then(receive(contract::Stop)).then(receive(contract::Work)).then(startAs(Runs))
    .then(handOut).then(interpret).then(discard).then(finishDiscard).then(end).then(rest)
    .expect(and {
      state.seen.seen.ends[2] == { id: 3, at: contract::Dead },
      state.seen.seen.stopped and state.seen.seen.signals.length() == 1,
      invariant,
    })

  // The setup answers `stopped`, and nothing waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-248
  run stoppedStartDiscardsTest = init
    .then(receive(contract::Fail)).then(interpret).then(supervise)
    .then(startAs(StartsStopped)).then(finishDiscard).then(end)
    .expect(state.seen.seen.stopped and state.seen.seen.cause == contract::NotHeard and invariant)

  // Two layers hide the type. The adapter takes one of them off, and the parent sees the other one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  run twoLayersHideTheFailureTest = init
    .then(receive(contract::Fail)).then(interpret).then(supervise)
    .then(receive(contract::Nested)).then(startAs(Runs)).then(handOut).then(unstash)
    .expect(state.running == [1, 0] and invariant)
    .then(failInside).then(leaveUnstash).then(leaveUnstash)
    .expect(state.layers == [0, 1] and invariant)
    .then(passOn).then(takeLayerOff).then(postStop)
    .expect(and {
      state.behavior == 1,
      state.seen.seen.signals[1] == { signal: contract::PostStop, to: 1, isIntercepted: true },
      invariant,
    })
    .then(end)
    .expect(state.seen.seen.cause == contract::UnstashLayer and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalItselfTest = init
    .then(receive(contract::Untidy)).then(unstash).then(failInside).then(leaveUnstash).then(supervise)
    .then(mutantSignalItself)
    .expect(state.seen.seen.signals.length() == 2 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPreRestartFromOutsideTest = init
    .then(receive(contract::Nested)).then(unstash).then(failInside).then(leaveUnstash)
    .then(mutantPreRestartFromOutside)
    .expect(state.seen.seen.signals.length() == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPostStopFromOutsideTest = init
    .then(receive(contract::Deep)).then(unstash).then(unstash).then(failInside).then(leaveUnstash).then(leaveUnstash)
    .then(passOn).then(takeLayerOff).then(mutantPostStopFromOutside)
    .expect(state.seen.seen.signals.length() == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantMatchEveryLayerTest = init
    .then(receive(contract::Deep)).then(unstash).then(unstash).then(failInside).then(leaveUnstash).then(leaveUnstash)
    .then(mutantMatchEveryLayer)
    .expect(state.seen.due and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInstallInnermostTest = init
    .then(receive(contract::Deep)).then(unstash).then(unstash).then(failInside).then(leaveUnstash).then(leaveUnstash)
    .then(passOn).then(mutantInstallInnermost).then(postStop)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PostStop, to: -1, isIntercepted: false }],
      not(invariant),
    })

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeaveWithoutLayerTest = init
    .then(receive(contract::Nested)).then(unstash).then(failInside).then(mutantLeaveWithoutLayer).then(supervise)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: 1, isIntercepted: true }],
      not(invariant),
    })

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropStashTest = init
    .then(receive(contract::Fail)).then(interpret).then(supervise)
    .then(receive(contract::Work)).then(startAs(StartsStopped)).then(mutantDropStash)
    .expect(state.seen.lost == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantGuardMissesTheUnstashTest = init
    .then(receive(contract::Guarded)).then(unstash).then(unstash).then(failInside).then(leaveUnstash)
    .then(mutantGuardMissesTheUnstash)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: 2, isIntercepted: false }],
      not(invariant),
    })

  // fraktor-added: the negative control breaks the invariant.
  run mutantInstallTheReplacedTest = init
    .then(receive(contract::Replace)).then(unstash).then(failInside).then(leaveUnstash).then(replaceFailure)
    .then(passOn).then(mutantInstallTheReplaced).then(postStop)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PostStop, to: 0, isIntercepted: false }],
      not(invariant),
    })

  // fraktor-added: the negative control breaks the invariant.
  run mutantPickTheOtherTest = init
    .then(receive(contract::Earlier)).then(unstash).then(failInside).then(leaveUnstash).then(unstashAgain)
    .then(failInside).then(leaveUnstash).then(mutantPickTheOther).then(supervise)
    .expect(and {
      state.seen.seen.signals == [{ signal: contract::PreRestart, to: -1, isIntercepted: false }],
      not(invariant),
    })
}
