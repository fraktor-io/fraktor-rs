// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What becomes of the messages that wait for the backoff restart of a supervised typed actor, and
// which behavior hears of a failure among them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-423, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:192-257, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:636-710, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1202-1236
// Differences: none.
//
// Each step is something that a user does: they tell the actor a message, or they let the backoff
// end. `restart_stash_rules` holds what they see of it, and what it promises them.
// `restart_stash_impl.qnt` keeps the same promises, with the steps inside one turn of the actor.
//
// A behavior may hand a message from a stash of its own to another behavior, which fails at it. Each
// such unstash adds one layer to the failure, and so does the hand-out of a restart. The supervisor
// and the parent look below one layer, so two of them hide the failure from both.
//
// Around the behavior of the actor are an interceptor and, around that, a second supervisor, which
// handles another type and restarts at once. No message fails with that type. The behaviors that a
// message is unstashed into fail with it at their last signal, and nobody handles that failure: the
// signal goes past everything around the unstash.
//
// A behavior may also unstash a message into one that has a supervisor of its own, a guard, which
// handles a third type and restarts at once. The behavior below the guard unstashes the message
// further, and the failure of that second unstash ends at the guard. And a behavior may answer the
// failure of its unstash with one of its own, which then has no layer (#4063).
//
// A behavior may also unstash a message twice in one turn, and hand on either of the two failures. Each
// of them has a layer with its own behavior, which gets the signal (#4063).
//
// Left out:
// - A stash that overflows, which `typed_supervision_contract.qnt` has.
// - The log of a failure, which `restart_signal_log_order_contract.qnt` has.
module restart_stash_rules {
  // fraktor-added: an actor that has started and that nobody has told anything.
  pure val UNTOLD: Contract = {
    seen: { ends: [], signals: [], starts: 1, stopped: false, cause: NotHeard },
    told: 0, waiting: 0, lost: 0, guarded: 0, due: false, asDue: true,
  }

  // What the behavior does with a message. `Fail` fails with the type that the supervisor handles, and
  // `Escape` with another one. `Nested` unstashes into a behavior that fails as `Fail` does, and at its
  // last signal with the type of the second supervisor. `Untidy` unstashes into one that fails as `Fail`
  // does at both. `Deep` unstashes into a behavior that does what `Nested` does, and that fails at its
  // last signal as well. `Guarded` unstashes into the next behavior of the actor, which has a guard
  // around it, and that one into a behavior that fails with the type of the guard, and at its last
  // signal as `Nested` does. `Replace` unstashes into a behavior that fails as that of `Nested` does, and
  // answers the failure with one as that of `Escape`. `Earlier` and `Later` unstash into one behavior,
  // catch its failure, and unstash into a second one. Each of the two does what that of `Nested` does.
  // `Earlier` then hands on the failure of the first one, and `Later` that of the second one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:192-230
  type Kind = Work | Become | Decline | Stop | Fail | Escape | Nested | Untidy | Deep | Guarded | Replace
    | Earlier | Later

  // Where a message ends: a behavior took it, also one that stopped or failed at it, it was published
  // as unhandled, or it went to the dead letters.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-227
  type Place = Handled | Unhandled | Dead

  // fraktor-added: the messages have the numbers 1, 2 and so on, in the order in which they were told.
  type End = { id: int, at: Place }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:320-324
  type Signal = PreRestart | PostStop

  // `to` counts the behaviors of one start from 1. The behavior that a message is unstashed into is 0,
  // and the one of a second unstash, inside the first one or after it, is -1. `isIntercepted` says that
  // the interceptor around the behavior of the actor saw the signal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:320-324
  type Sent = { signal: Signal, to: int, isIntercepted: bool }

  // What the parent hears: nothing, the failure of the behavior, the layer of an unstash around it, or
  // a text without the failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  type Cause = NotHeard | OwnFailure | UnstashLayer | OnlyText

  // fraktor-added: everything that a user sees.
  type Observation = { ends: List[End], signals: List[Sent], starts: int, stopped: bool, cause: Cause }

  // What the past of the actor says about its future.
  // fraktor-added: numbers and flags beside what a user sees.
  type Contract = {
    seen: Observation,
    // How many messages were told, how many of them wait, and how many are gone without a trace.
    told: int,
    waiting: int,
    lost: int,
    // How many failures ended at a guard. Each has a `PreRestart`, and the actor itself does not restart.
    guarded: int,
    // Whether the actor owes a restart.
    due: bool,
    // Whether every message so far ended in its turn, and every signal and every cause was the one that
    // `signalDue` and `causeDue` name.
    asDue: bool,
  }

  // How many unstashes the behaviors themselves put around a failure that leaves the behavior of the
  // actor. That of `Guarded` ends below it, and that of `Replace` takes the place of one with a layer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  pure def ownUnstashes(kind: Kind): int =
    match kind {
      | Deep => 2
      | Nested => 1
      | Untidy => 1
      | Earlier => 1
      | Later => 1
      | _ => 0
    }

  // The behavior of the outermost layer that the behaviors themselves put around a failure. Each of two
  // failures in one turn has its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  pure def unstashedBy(kind: Kind): int = if (kind == Later) -1 else 0

  // The layers around a failure. The hand-out of a restart adds one as well.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-411
  pure def layersOf(kind: Kind, isHandedOut: bool): int = ownUnstashes(kind) + (if (isHandedOut) 1 else 0)

  // Whether the failure has the type that the supervisor handles.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  pure def isNamed(kind: Kind): bool = kind == Fail or ownUnstashes(kind) > 0

  // Whether the behavior of the actor fails with a type that no supervisor handles.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  pure def isOther(kind: Kind): bool = kind == Escape or kind == Replace

  // Whether the actor restarts after a failure. The supervisor looks below one layer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  pure def isRestartDue(kind: Kind, isHandedOut: bool): bool = isNamed(kind) and layersOf(kind, isHandedOut) <= 1

  // The signal after a failure, or after a stop. It goes to the behavior that the outermost unstash
  // ran, and without an unstash to the behavior `current` of the actor. An unstash of a behavior is
  // inside the interceptor, so the signal does not pass it. The hand-out of a restart is outside. A
  // guard signals the behavior of the unstash below itself, whatever is around the guard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  pure def signalDue(kind: Kind, isHandedOut: bool, current: int): Sent = {
    val isInside = kind == Guarded or (ownUnstashes(kind) > 0 and not(isHandedOut))
    {
      signal: if (kind == Guarded or isRestartDue(kind, isHandedOut)) PreRestart else PostStop,
      to: if (isInside) unstashedBy(kind) else current,
      isIntercepted: not(isInside),
    }
  }

  // The parent looks below one layer, too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  pure def causeDue(kind: Kind, isHandedOut: bool): Cause =
    if (layersOf(kind, isHandedOut) > 1) UnstashLayer else OwnFailure

  // Somebody tells the actor a message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-296
  pure def toldOne(c: Contract): Contract = { ...c, told: c.told + 1, waiting: c.waiting + 1 }

  // A message ends at `place`. The messages end in the order in which they were told.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-227
  pure def endedOne(c: Contract, id: int, place: Place): Contract = {
    ...c,
    waiting: c.waiting - 1,
    asDue: c.asDue and id == c.seen.ends.length() + 1,
    seen: { ...c.seen, ends: c.seen.ends.append({ id: id, at: place }) },
  }

  // A behavior gets a signal, where `expected` was due. `PreRestart` announces a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:347-354
  pure def signalled(c: Contract, sent: Sent, expected: Sent): Contract = {
    ...c,
    due: c.due or sent.signal == PreRestart,
    asDue: c.asDue and sent == expected,
    seen: { ...c.seen, signals: c.seen.signals.append(sent) },
  }

  // A guard handles a failure, where `expected` was due. The actor itself does not restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-355
  pure def guardedOne(c: Contract, sent: Sent, expected: Sent): Contract = {
    ...c,
    guarded: c.guarded + 1,
    asDue: c.asDue and sent == expected,
    seen: { ...c.seen, signals: c.seen.signals.append(sent) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-408
  pure def startedAgain(c: Contract): Contract =
    { ...c, due: false, seen: { ...c.seen, starts: c.seen.starts + 1 } }

  // The actor stops by itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-339
  pure def stopped(c: Contract): Contract = { ...c, seen: { ...c.seen, stopped: true } }

  // The actor stops with a failure, where `expected` was due. Nothing hands out the messages that wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  pure def gaveUp(c: Contract, cause: Cause, expected: Cause): Contract = {
    ...c,
    waiting: 0,
    lost: c.waiting,
    asDue: c.asDue and cause == expected,
    seen: { ...c.seen, stopped: true, cause: cause },
  }

  // `isAtRest` says that the actor is not inside a turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:347-423
  pure def contractHolds(c: Contract, isAtRest: bool): bool = {
    // One restart for each `PreRestart` that no guard sent, and one of them for each start but the first.
    val restarts = c.seen.starts - 1 + (if (c.due) 1 else 0)
    val signals = c.seen.signals.length() - c.guarded
    and {
      c.asDue,
      c.told == c.seen.ends.length() + c.waiting + c.lost,
      // Only a failure that goes past the supervisor costs messages.
      c.lost > 0 implies c.seen.cause != NotHeard,
      // A message waits only for a restart.
      isAtRest and c.waiting > 0 implies c.due,
      restarts <= signals and signals <= restarts + 1,
      isAtRest and signals > restarts implies c.seen.stopped,
      c.seen.cause != NotHeard implies c.seen.stopped and signals > restarts,
    }
  }
}

module restart_stash_contract {
  import restart_stash_rules.*

  // fraktor-added: bound of the messages in one walk.
  pure val MAX_TOLD = 5

  // fraktor-added: one kind for each way in which a message ends. Apalache needs more time for each kind.
  pure val DISTINCT_KINDS: Set[Kind] =
    Set(Work, Become, Decline, Stop, Fail, Escape, Nested, Deep, Guarded, Replace, Later)

  // fraktor-added: the kinds that end as `Nested` does, unless a mutant breaks a rule.
  // `someKindsEndAsNestedTest` compares them.
  pure val LIKE_NESTED: Set[Kind] = Set(Untidy, Earlier)

  // fraktor-added: every kind of message.
  pure val KINDS: Set[Kind] = DISTINCT_KINDS.union(LIKE_NESTED)

  // The setup of the restarted behavior answers with a behavior that runs, or with `stopped`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-248
  type Begin = Runs | StartsStopped

  // fraktor-added: the rules of Pekko, and each rule that a mutant breaks.
  type Rule = AsPekko | DropsTheRest | SilentUnhandled | ForgetsTheFailedBehavior | SignalsTheInnermost
    | LosesTheType | SeesEveryLayer | KeepsTheLayer | SignalsThroughItself | SignalsFromOutside
    | MissesTheUnstash | SignalsTheReplaced | SignalsTheOther

  // How a turn goes on after a message. `Failed` is a failure below the supervisor, and `Escaped` one
  // past it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  type Outcome = Alive | Ended | Failed | Escaped

  // A message, which waits in the order in which it came.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-290
  type Input = { id: int, kind: Kind }

  // One turn of the actor. `rest` has the messages behind one that failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:192-230
  type Turn = { behavior: int, outcome: Outcome, rest: List[Input], contract: Contract }

  // `behavior` counts the behaviors since the last start.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-290
  type State = { behavior: int, stash: List[Input], contract: Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an actor that has started and that nobody has told anything.
  pure val initial: State = { behavior: 1, stash: [], contract: UNTOLD }

  // What `input` does in a turn. `isHandedOut` says that it waited for a restart. Each field is
  // decided on its own: a choice between whole turns makes Apalache merge every list once for each
  // kind of input.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:192-230
  pure def afterInput(turn: Turn, input: Input, isHandedOut: bool, rule: Rule): Turn = {
    val kind = input.kind
    val c = turn.contract
    val isAlive = turn.outcome == Alive
    val isTaken = isAlive and kind != Decline
    val isPublished = isAlive and kind == Decline and not(isHandedOut and rule == SilentUnhandled)
    val isDeadLetter = turn.outcome == Ended and rule != DropsTheRest
    val hasEnded = isTaken or isPublished or isDeadLetter
    val waits = turn.outcome == Failed
    val own = ownUnstashes(kind)
    val layers = layersOf(kind, isHandedOut)
    val isGuarded = isTaken and kind == Guarded
    val fails = isTaken and (isNamed(kind) or isOther(kind))
    val losesTheType = rule == LosesTheType and own == 1
    val isHidden = layers > 1 and rule != SeesEveryLayer
    val isRestarted = fails and not(isOther(kind)) and not(isHidden) and not(losesTheType)
    val escapes = fails and not(isRestarted)
    // While a stash is handed out, the behavior of the actor is a placeholder. A stop then signals no one.
    val isSignalDue = fails or isGuarded or (isTaken and kind == Stop and not(isHandedOut))
    val isSignalled = isSignalDue and not(kind == Escape and isHandedOut and rule == ForgetsTheFailedBehavior)
    val expected = signalDue(kind, isHandedOut, turn.behavior)
    val isFromOutside = own > 0 and not(isHandedOut) and rule == SignalsFromOutside
    val target = {
      if (rule == SignalsTheInnermost and own > 0) unstashedBy(kind) + 1 - own
      else if (rule == SignalsTheOther and (kind == Earlier or kind == Later) and not(isHandedOut)) -1 - expected.to
      else if (rule == MissesTheUnstash and kind == Guarded) turn.behavior + 1
      else if (rule == SignalsTheReplaced and kind == Replace and not(isHandedOut)) 0
      else expected.to
    }
    val sent = {
      signal: if (isRestarted or isGuarded) PreRestart else PostStop,
      to: target,
      isIntercepted: isFromOutside or (target > 0 and kind != Guarded),
    }
    // A supervisor that gets the signal itself handles a failure at it as a new failure. The second
    // supervisor then starts the behavior again at once.
    val isHandledInside = isFromOutside and kind != Untidy
    val isSignalledTwice = isHandledInside or (isRestarted and kind == Untidy and rule == SignalsThroughItself)
    val once = if (isSignalled) c.seen.signals.append(sent) else c.seen.signals
    val cause = {
      if (losesTheType) OnlyText
      else if (isHidden or (rule == KeepsTheLayer and layers == 1)) UnstashLayer
      else OwnFailure
    }
    {
      behavior: if (isGuarded or (isTaken and kind == Become)) turn.behavior + 1 else turn.behavior,
      outcome:
        if (not(isTaken)) turn.outcome
        else if (kind == Stop) Ended
        else if (escapes) Escaped
        else if (isRestarted) Failed
        else Alive,
      rest: if (waits) turn.rest.append(input) else turn.rest,
      contract: {
        ...c,
        waiting: if (waits) c.waiting else c.waiting - 1,
        lost: if (hasEnded or waits) c.lost else c.lost + 1,
        guarded: if (isGuarded) c.guarded + 1 else c.guarded,
        asDue: c.asDue and not(isSignalledTwice) and isSignalled == isSignalDue
          and (hasEnded implies input.id == c.seen.ends.length() + 1)
          and (isSignalled implies sent == expected)
          and (escapes implies cause == causeDue(kind, isHandedOut)),
        seen: {
          ...c.seen,
          ends:
            if (hasEnded)
              c.seen.ends.append({ id: input.id, at: if (isTaken) Handled else if (isPublished) Unhandled else Dead })
            else c.seen.ends,
          signals: if (isSignalledTwice) once.append({ ...sent, signal: PreRestart }) else once,
          starts: if (isHandledInside) c.seen.starts + 1 else c.seen.starts,
          cause: if (escapes) cause else c.seen.cause,
        },
      },
    }
  }

  // The actor at the end of a turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:357-394
  pure def settled(turn: Turn): State = {
    behavior: turn.behavior,
    stash: turn.rest,
    contract: {
      ...turn.contract,
      due: turn.outcome == Failed,
      seen: { ...turn.contract.seen, stopped: turn.outcome == Ended or turn.outcome == Escaped },
    },
  }

  // fraktor-added: the next message has the next number.
  pure def nextInput(s: State, kind: Kind): Input = { id: s.contract.told + 1, kind: kind }

  // A message waits while a restart is due.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-290
  pure def afterStashed(s: State, kind: Kind): State =
    { ...s, stash: s.stash.append(nextInput(s, kind)), contract: toldOne(s.contract) }

  // A message goes to the behavior.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:292-296
  pure def afterTaken(s: State, kind: Kind, rule: Rule): State = settled(afterInput(
    { behavior: s.behavior, outcome: Alive, rest: [], contract: toldOne(s.contract) },
    nextInput(s, kind),
    false,
    rule,
  ))

  // The behavior starts again and takes the messages that wait, one after another.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  pure def afterStart(s: State, rule: Rule): State = {
    val turn = { behavior: 1, outcome: Alive, rest: [], contract: startedAgain(s.contract) }
    settled(s.stash.foldl(turn, (t, input) => afterInput(t, input, true, rule)))
  }

  // The behavior starts as stopped, and all the messages that wait go to the dead letters.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-257
  pure def afterStoppedStart(s: State): State = {
    val started = startedAgain(s.contract)
    settled({
      behavior: 1, outcome: Ended, rest: [],
      contract: s.stash.foldl(started, (c, input) => endedOne(c, input.id, Dead)),
    })
  }

  // fraktor-added: what a mutant makes of a start.
  pure def afterRestart(s: State, begin: Begin, rule: Rule): State = {
    val started = startedAgain(s.contract)
    if (begin == Runs) afterStart(s, rule)
    else if (rule != DropsTheRest) afterStoppedStart(s)
    else settled({
      behavior: 1, outcome: Ended, rest: [], contract: { ...started, waiting: 0, lost: started.waiting },
    })
  }

  // fraktor-added: an actor that has started and that nobody has told anything.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-296
  action tellBy(kind: Kind, rule: Rule): bool = all {
    not(state.contract.seen.stopped),
    state.contract.told < MAX_TOLD,
    if (state.contract.due) state' = afterStashed(state, kind) else state' = afterTaken(state, kind, rule),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  action restartBy(begin: Begin, rule: Rule): bool = all {
    state.contract.due,
    state' = afterRestart(state, begin, rule),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-215
  action tellWork: bool = tellBy(Work, AsPekko)

  // The behavior moves on to another one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:219-224
  action tellBecome: bool = tellBy(Become, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:216-218
  action tellDecline: bool = tellBy(Decline, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:225-227
  action tellStop: bool = tellBy(Stop, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  action tellFail: bool = tellBy(Fail, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  action tellEscape: bool = tellBy(Escape, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  action tellNested: bool = tellBy(Nested, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:346-355
  action tellUntidy: bool = tellBy(Untidy, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:210-212
  action tellDeep: bool = tellBy(Deep, AsPekko)

  // The behavior below the guard gets `PreRestart`, and not the one that the outer unstash runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  action tellGuarded: bool = tellBy(Guarded, AsPekko)

  // Only an `UnstashException` brings a behavior along.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  action tellReplace: bool = tellBy(Replace, AsPekko)

  // The behavior of the first unstash gets the signal, also if a second one has failed since then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  action tellEarlier: bool = tellBy(Earlier, AsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  action tellLater: bool = tellBy(Later, AsPekko)

  // The backoff ends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  action restart: bool = all {
    state.contract.due,
    state' = afterStart(state, AsPekko),
  }

  // The backoff ends, and the behavior starts as stopped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-248
  action restartStopped: bool = all {
    state.contract.due,
    state' = afterStoppedStart(state),
  }

  // fraktor-added: picks what the behavior does with the message. `walk` takes the other kinds as well.
  action tell: bool = {
    nondet kind = DISTINCT_KINDS.oneOf()
    tellBy(kind, AsPekko)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    tell,
    restart,
    restartStopped,
  }

  // fraktor-added: `step` with one action for each kind of message, for the walks of the replays: more
  // messages wait for a restart than after `step`. Apalache does better with the few actions of `step`.
  action walk: bool = any {
    tellWork,
    tellBecome,
    tellDecline,
    tellStop,
    tellFail,
    tellEscape,
    tellNested,
    tellUntidy,
    tellDeep,
    tellGuarded,
    tellReplace,
    tellEarlier,
    tellLater,
    restart,
    restartStopped,
  }

  // fraktor-added: negative control, a message for which a user sees that `rule` is not the one of Pekko.
  action mutantTell(rule: Rule): bool = {
    nondet kindOfMutant = KINDS.oneOf()
    all {
      not(state.contract.due),
      afterTaken(state, kindOfMutant, rule).contract.seen != afterTaken(state, kindOfMutant, AsPekko).contract.seen,
      tellBy(kindOfMutant, rule),
    }
  }

  // fraktor-added: negative control, a restart for which a user sees that `rule` is not the one of Pekko.
  action mutantRestart(rule: Rule): bool = {
    nondet beginOfMutant = Set(Runs, StartsStopped).oneOf()
    all {
      afterRestart(state, beginOfMutant, rule).contract.seen != afterRestart(state, beginOfMutant, AsPekko).contract.seen,
      restartBy(beginOfMutant, rule),
    }
  }

  // fraktor-added: next-state relation of a restart that drops the messages behind a stop (#2414).
  action mutantStepDropsTheRest: bool = any { walk, mutantTell(DropsTheRest), mutantRestart(DropsTheRest) }

  // fraktor-added: next-state relation of a restart that publishes no `UnhandledMessage` (#2414).
  action mutantStepSilentUnhandled: bool = any { walk, mutantTell(SilentUnhandled), mutantRestart(SilentUnhandled) }

  // fraktor-added: next-state relation of a restart whose failed behavior gets no `PostStop` (#2414).
  action mutantStepForgetsTheFailedBehavior: bool =
    any { walk, mutantTell(ForgetsTheFailedBehavior), mutantRestart(ForgetsTheFailedBehavior) }

  // fraktor-added: next-state relation of a signal to the behavior of the innermost unstash (#2414).
  action mutantStepSignalsTheInnermost: bool =
    any { walk, mutantTell(SignalsTheInnermost), mutantRestart(SignalsTheInnermost) }

  // fraktor-added: next-state relation of an unstash that turns a failure into text (#2415).
  action mutantStepLosesTheType: bool = any { walk, mutantTell(LosesTheType), mutantRestart(LosesTheType) }

  // fraktor-added: next-state relation of a supervisor that looks below every layer (#2441).
  action mutantStepSeesEveryLayer: bool = any { walk, mutantTell(SeesEveryLayer), mutantRestart(SeesEveryLayer) }

  // fraktor-added: next-state relation of an adapter that hands the parent the one layer (#2441).
  action mutantStepKeepsTheLayer: bool = any { walk, mutantTell(KeepsTheLayer), mutantRestart(KeepsTheLayer) }

  // fraktor-added: next-state relation of a supervisor that sends `PreRestart` through itself (#3973).
  action mutantStepSignalsThroughItself: bool =
    any { walk, mutantTell(SignalsThroughItself), mutantRestart(SignalsThroughItself) }

  // fraktor-added: next-state relation of a signal that passes what is around the unstash (#3994).
  action mutantStepSignalsFromOutside: bool =
    any { walk, mutantTell(SignalsFromOutside), mutantRestart(SignalsFromOutside) }

  // fraktor-added: next-state relation of a guard that does not find the unstash below itself (#4063).
  action mutantStepMissesTheUnstash: bool =
    any { walk, mutantTell(MissesTheUnstash), mutantRestart(MissesTheUnstash) }

  // fraktor-added: next-state relation of a `PostStop` to the behavior of a failure that another one
  // has replaced (#4063).
  action mutantStepSignalsTheReplaced: bool =
    any { walk, mutantTell(SignalsTheReplaced), mutantRestart(SignalsTheReplaced) }

  // fraktor-added: next-state relation of a signal to the behavior of the one of two failures that the
  // behavior has not handed on (#4063).
  action mutantStepSignalsTheOther: bool =
    any { walk, mutantTell(SignalsTheOther), mutantRestart(SignalsTheOther) }

  // The messages that wait are those that a user has told the actor and has not seen again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-296
  val whatWaitsIsInTheStash: bool = state.stash.length() == state.contract.waiting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-423
  val invariant: bool = and { contractHolds(state.contract, true), whatWaitsIsInTheStash }

  // "deal with stop", for a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:688-710
  run stopSendsTheRestToDeadLettersTest = init
    .then(tellFail).then(tellWork).then(tellStop).then(tellWork).then(tellWork).then(restart)
    .expect(and {
      state.contract.seen.ends.foldl([], (places, end) => places.append(end.at)) == [Handled, Handled, Handled, Dead, Dead],
      state.contract.seen.stopped,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:243-248
  run stoppedStartSendsTheStashToDeadLettersTest = init
    .then(tellFail).then(tellWork).then(tellDecline).then(restartStopped)
    .expect(and {
      state.contract.seen.ends == [{ id: 1, at: Handled }, { id: 2, at: Dead }, { id: 3, at: Dead }],
      state.contract.seen.stopped,
      invariant,
    })

  // "deal with unhandled the same way as normal unhandled", for a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:636-671
  run unhandledIsPublishedTest = init
    .then(tellFail).then(tellDecline).then(tellWork).then(restart)
    .expect(and {
      state.contract.seen.ends == [{ id: 1, at: Handled }, { id: 2, at: Unhandled }, { id: 3, at: Handled }],
      not(state.contract.seen.stopped),
      invariant,
    })

  // "ensure unhandled message retention during unstash exception": the messages behind the failure wait
  // for the next restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1202-1236
  run failureKeepsTheRestTest = init
    .then(tellFail).then(tellBecome).then(tellFail).then(tellWork).then(restart)
    .expect(and {
      state.contract.seen.ends.length() == 3 and state.contract.waiting == 1,
      state.contract.seen.signals[1] == { signal: PreRestart, to: 2, isIntercepted: true },
      invariant,
    })
    .then(restart)
    .expect(and {
      state.contract.seen.ends[3] == { id: 4, at: Handled },
      state.contract.seen.starts == 3 and state.behavior == 1,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  run escapeSignalsTheFailedBehaviorTest = init
    .then(tellFail).then(tellBecome).then(tellEscape).then(tellWork).then(restart)
    .expect(and {
      state.contract.seen.signals[1] == { signal: PostStop, to: 2, isIntercepted: true },
      state.contract.seen.stopped and state.contract.seen.ends.length() == 3 and state.contract.lost == 1,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  run nestedFailureTest = init
    .then(tellNested)
    .expect(and {
      state.contract.due,
      state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: false }],
      invariant,
    })
    .then(tellBecome).then(tellNested).then(restart)
    .expect(and {
      state.contract.seen.stopped and state.contract.seen.cause == UnstashLayer,
      state.contract.seen.signals[1] == { signal: PostStop, to: 2, isIntercepted: true },
      invariant,
    })

  // One failure causes one `PreRestart` and one restart, also when that signal fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:346-355
  run failedPreRestartIsNoNewFailureTest = init
    .then(tellUntidy)
    .expect(and {
      state.contract.due,
      state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: false }],
      invariant,
    })
    .then(tellWork).then(restart)
    .expect(and {
      state.contract.seen.ends.length() == 2 and state.contract.seen.starts == 2,
      not(state.contract.due) and state.contract.seen.signals.length() == 1,
      invariant,
    })

  // A second supervisor does not get the signal either, and starts nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:317-334
  run aFailureAtPreRestartReachesNoSecondSupervisorTest = init
    .then(tellNested).then(restart)
    .expect(state.contract.seen.starts == 2 and state.contract.seen.signals.length() == 1 and invariant)

  // Without an unstash inside it, the interceptor sees the signal of a failure, also in a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  run theInterceptorSeesOtherSignalsTest = init
    .then(tellFail).then(tellNested).then(restart)
    .expect(and {
      state.contract.seen.signals == [
        { signal: PreRestart, to: 1, isIntercepted: true }, { signal: PostStop, to: 1, isIntercepted: true },
      ],
      invariant,
    })

  // Below the layer of the restart the supervisor does not see the type. So no `PreRestart` comes that
  // could fail.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-422
  run untidyFailureOfAStashedMessageTest = init
    .then(tellFail).then(tellUntidy).then(restart)
    .expect(and {
      state.contract.seen.stopped and state.contract.seen.cause == UnstashLayer,
      state.contract.seen.signals[1] == { signal: PostStop, to: 1, isIntercepted: true },
      invariant,
    })

  // The supervisor of a named type gives up on a failure two unstashes deep. No supervisor gets the
  // `PostStop` that fails then (`ActorAdapter.scala:329-339`), so the behavior does not start again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:78-79
  run deepFailureTest = init
    .then(tellDeep)
    .expect(and {
      state.contract.seen.stopped and state.contract.seen.starts == 1,
      state.contract.seen.cause == UnstashLayer,
      state.contract.seen.signals == [{ signal: PostStop, to: 0, isIntercepted: false }],
      invariant,
    })

  // A guard inside an unstash signals the behavior of the unstash below itself. The actor goes on with
  // the behavior below the guard, which has started again, and its later signals are its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  run aGuardSignalsTheUnstashBelowItselfTest = init
    .then(tellGuarded)
    .expect(and {
      state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: false }],
      state.contract.seen.starts == 1 and not(state.contract.due) and state.behavior == 2,
      invariant,
    })
    .then(tellEscape)
    .expect(and {
      state.contract.seen.signals[1] == { signal: PostStop, to: 2, isIntercepted: true },
      state.contract.seen.stopped,
      invariant,
    })

  // The hand-out of a restart is one more unstash around the guard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-422
  run aGuardInAHandedOutMessageTest = init
    .then(tellFail).then(tellGuarded).then(tellFail).then(restart)
    .expect(and {
      state.contract.seen.signals == [
        { signal: PreRestart, to: 1, isIntercepted: true }, { signal: PreRestart, to: 0, isIntercepted: false },
        { signal: PreRestart, to: 2, isIntercepted: true },
      ],
      state.contract.due and state.contract.guarded == 1,
      invariant,
    })

  // A failure that takes the place of that of an unstash has no behavior with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  run aReplacedFailureSignalsTheBehaviorOfTheActorTest = init
    .then(tellBecome).then(tellReplace)
    .expect(and {
      state.contract.seen.signals == [{ signal: PostStop, to: 2, isIntercepted: true }],
      state.contract.seen.stopped and state.contract.seen.cause == OwnFailure,
      invariant,
    })

  // Two unstashes of one turn fail. The signal goes to the behavior of the failure that goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-334
  run eitherOfTwoFailuresSignalsItsOwnBehaviorTest = init
    .then(tellEarlier)
    .expect(and {
      state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: false }],
      state.contract.due,
      invariant,
    })
    .then(restart).then(tellLater)
    .expect(and {
      state.contract.seen.signals[1] == { signal: PreRestart, to: -1, isIntercepted: false },
      state.contract.due,
      invariant,
    })

  // The hand-out of a restart is one more unstash around either failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-422
  run oneOfTwoFailuresInAHandedOutMessageTest = init
    .then(tellFail).then(tellLater).then(restart)
    .expect(and {
      state.contract.seen.signals[1] == { signal: PostStop, to: 1, isIntercepted: true },
      state.contract.seen.stopped and state.contract.seen.cause == UnstashLayer,
      invariant,
    })

  // fraktor-added: `tell` may leave these kinds out.
  run someKindsEndAsNestedTest = init
    .then(tellBecome)
    .expect(LIKE_NESTED.forall(kind => Set(false, true).forall(isHandedOut => {
      val turn = { behavior: state.behavior, outcome: Alive, rest: [], contract: toldOne(state.contract) }
      afterInput(turn, nextInput(state, kind), isHandedOut, AsPekko)
        == afterInput(turn, nextInput(state, Nested), isHandedOut, AsPekko)
    })))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:156-166
  run oneLayerShowsTheParentTheFailureTest = init
    .then(tellFail).then(tellEscape).then(restart)
    .expect(state.contract.seen.stopped and state.contract.seen.cause == OwnFailure and invariant)

  // The parent hears nothing of a failure that ends in a restart.
  //
  // CI compiles this file with `restart_stash_impl.qnt`, which imports the rules as `contract`. Quint
  // 0.35.0 then drops a rule that only other rules name (QNT404), as they do `NotHeard` and
  // `isRestartDue`, unless a definition here names it, as this run does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:346-355
  run aRestartIsNotHeardTest = init
    .then(tellNested)
    .expect(isRestartDue(Nested, false) and state.contract.due and state.contract.seen.cause == NotHeard and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropsTheRestTest = init
    .then(tellFail).then(tellStop).then(tellWork).then(restartBy(Runs, DropsTheRest))
    .expect(state.contract.seen.ends.length() == 2 and state.contract.lost == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropsAStoppedStartTest = init
    .then(tellFail).then(tellWork).then(restartBy(StartsStopped, DropsTheRest))
    .expect(state.contract.seen.ends.length() == 1 and state.contract.lost == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSilentUnhandledTest = init
    .then(tellFail).then(tellDecline).then(restartBy(Runs, SilentUnhandled))
    .expect(state.contract.seen.ends.length() == 1 and state.contract.lost == 1 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgetsTheFailedBehaviorTest = init
    .then(tellFail).then(tellEscape).then(restartBy(Runs, ForgetsTheFailedBehavior))
    .expect(state.contract.seen.signals.length() == 1 and state.contract.seen.stopped and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsTheInnermostTest = init
    .then(tellFail).then(tellNested).then(restartBy(Runs, SignalsTheInnermost))
    .expect(state.contract.seen.signals[1] == { signal: PostStop, to: 0, isIntercepted: false } and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLosesTheTypeTest = init
    .then(tellBy(Nested, LosesTheType))
    .expect(state.contract.seen.stopped and state.contract.seen.cause == OnlyText and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSeesEveryLayerTest = init
    .then(tellBy(Deep, SeesEveryLayer))
    .expect(state.contract.due and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsTheLayerTest = init
    .then(tellFail).then(tellEscape).then(restartBy(Runs, KeepsTheLayer))
    .expect(state.contract.seen.cause == UnstashLayer and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsThroughItselfTest = init
    .then(tellBy(Untidy, SignalsThroughItself))
    .expect(state.contract.seen.signals.length() == 2 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsFromOutsideTest = init
    .then(tellBy(Nested, SignalsFromOutside))
    .expect(state.contract.seen.signals.length() == 2 and state.contract.seen.starts == 2 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStartsAStoppedActorTest = init
    .then(tellBy(Deep, SignalsFromOutside))
    .expect(state.contract.seen.stopped and state.contract.seen.starts == 2 and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantShowsTheInterceptorASignalTest = init
    .then(tellBy(Untidy, SignalsFromOutside))
    .expect(state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: true }] and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantMissesTheUnstashTest = init
    .then(tellBy(Guarded, MissesTheUnstash))
    .expect(state.contract.seen.signals == [{ signal: PreRestart, to: 2, isIntercepted: false }] and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsTheReplacedTest = init
    .then(tellBy(Replace, SignalsTheReplaced))
    .expect(state.contract.seen.signals == [{ signal: PostStop, to: 0, isIntercepted: false }] and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsTheOtherForTheEarlierTest = init
    .then(tellBy(Earlier, SignalsTheOther))
    .expect(state.contract.seen.signals == [{ signal: PreRestart, to: -1, isIntercepted: false }] and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSignalsTheOtherForTheLaterTest = init
    .then(tellBy(Later, SignalsTheOther))
    .expect(state.contract.seen.signals == [{ signal: PreRestart, to: 0, isIntercepted: false }] and not(invariant))
}
