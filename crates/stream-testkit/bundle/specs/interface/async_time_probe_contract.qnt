// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a test may rely on when it drives a stream with `AsyncTimeProbe` (#1267). The stream is
// `TestSource.probe ~> operators ~> TestSink.probe`, or `Source(elements)` in place of the first probe.
//
// Timers and waits read one clock, as the scheduler and the test kit of Pekko do. `advance` is time that passes
// while the test makes no call. When a timer is due exactly as a wait ends, Pekko leaves the order to its threads.
// Here the wait gets the signal, and `expectNoMessage` leaves it in the queue.
//
// The elements are numbered in the order in which the source gets them, so a queue is the range between two
// counters. Time is in seconds. The one timer is that of `initialDelay`. A chain of two operators has a second
// `initialDelay` of zero, which changes nothing.
//
// `async_time_publisher_contract.qnt` has the other half, the demand that the publisher probe gets and the calls
// that take it. So this contract leaves out an error that is sent while elements wait in the input buffer,
// `receiveWithin` that gets as far as the terminal signal, `sendNext` without demand, and a list with a publisher
// probe behind it. It also leaves out what the test sends after the end of the stream.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-344, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:384-632, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:772-775, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1030-1057, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:736-863, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:245, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:99-103, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-318, stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:210-232, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:48-75
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInitialDelaySpec.scala:44-54
// Differences: none.
module async_time_probe_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1052
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:423-448
  // What the probe owes to its test: the elements that the test asked for, those that arrived and those that
  // it took, and each broken promise.
  type Contract = {
    asked: int,
    arrived: int,
    taken: int,
    missed: bool,
    misjudged: bool,
    overtaken: bool,
    misheard: bool,
  }

  // fraktor-added: a probe that the test has not used yet.
  pure val FRESH: Contract = {
    asked: 0,
    arrived: 0,
    taken: 0,
    missed: false,
    misjudged: false,
    overtaken: false,
    misheard: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1043
  pure def ask(c: Contract, amount: int): Contract = { ...c, asked: c.asked + amount }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1011
  pure def arrive(c: Contract, amount: int): Contract = { ...c, arrived: c.arrived + amount }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  pure def take(c: Contract, amount: int): Contract = { ...c, taken: c.taken + amount }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // A wait gave a signal (`found`), and one was there or became due in the time of the wait (`due`).
  pure def wait(c: Contract, found: bool, due: bool): Contract = { ...c, missed: c.missed or found != due }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
  // An assertion passed (`accepted`), and it got what it wants (`wanted`).
  pure def judge(c: Contract, accepted: bool, wanted: bool): Contract =
    { ...c, misjudged: c.misjudged or accepted != wanted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // The publisher probe completed the stream while `waiting` elements were on their way.
  pure def complete(c: Contract, waiting: int): Contract = { ...c, overtaken: c.overtaken or waiting > 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-238
  // The test cancelled a running stream. The source has heard of it or not (`heard`), and it was still `open` or not.
  pure def stop(c: Contract, heard: bool, open: bool): Contract = { ...c, misheard: c.misheard or heard != open }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:423-448
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:241-283
  pure def contractHolds(c: Contract): bool = and {
    c.taken <= c.arrived,
    c.arrived <= c.asked,
    not(c.missed),
    not(c.misjudged),
    not(c.overtaken),
    not(c.misheard),
  }
}

module async_time_probe_contract {
  import async_time_probe_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/resources/reference.conf:22
  // How long a call without a duration waits for a signal.
  pure val DEFAULT_WAIT: int = 3

  // fraktor-added: the delay of `initialDelay` in the streams that have one. It is longer than the default wait.
  pure val DELAY: int = 4

  // fraktor-added: the most elements that the source gets. It bounds the model.
  pure val MAX_ELEMENTS: int = 5

  // fraktor-added: the most elements that are asked for and not delivered. It bounds the model.
  pure val MAX_DEMAND: int = 4

  // fraktor-added: one element, and several at once.
  pure val AMOUNTS: Set[int] = Set(1, 3)

  // fraktor-added: a duration that ends before the delay, and one that ends with it.
  pure val DURATIONS: Set[int] = Set(1, 4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/TestSource.scala:33-36
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/TestSink.scala:34-37
  // The streams of the test. `ManualProbe`, `SmallBuffer`, `LateStart` and `ManualVia` have a publisher probe,
  // and `ListVia`, `ListOnly` and `FailingList` have a list.
  type Setup = ManualProbe | SmallBuffer | LateStart | ManualVia | ListOnly | FailingList | ListVia

  // fraktor-added: what a stream is made of. The publisher probe may send `ahead` elements more than have
  // arrived. `initialDelay` lets elements through when `opensAt` seconds have passed on the clock.
  type Config = { ahead: int, listed: int, operators: int, startsAt: int, opensAt: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  // What follows the last element of the source. A list fails only when the stream asks it for more.
  type Rest = Unknown | ThenCompletion | ThenFailureOnPull

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:387-388
  type Phase = Running | Completed | Failed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:386-388
  type Signal = Element(int) | Completion | Failure

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
  // What the last call gave to the test. `Collected` has the number of elements, which come in order.
  type Verdict = NotAsked | Got(Signal) | GotNothing | Collected(int) | Passed | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-222
  // The time that is left until the timer fires.
  type Timer = NoTimer | DueIn(int)

  // fraktor-added: one record for the stream and what the test sees of it. The source has got `sent` elements.
  type State = {
    setup: Setup,
    config: Config,
    phase: Phase,
    rest: Rest,
    sent: int,
    endTaken: bool,
    cancelHeard: bool,
    elapsed: int,
    timer: Timer,
    verdict: Verdict,
    seen: Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a stream without operators.
  pure def plain(ahead: int, listed: int): Config =
    { ahead: ahead, listed: listed, operators: 0, startsAt: 0, opensAt: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-222
  // The timer starts with the stages, not with their creation.
  pure def delayed(ahead: int, listed: int, operators: int, startsAt: int): Config =
    { ahead: ahead, listed: listed, operators: operators, startsAt: startsAt, opensAt: startsAt + DELAY }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:18
  // The input buffers, lists and delays of the replay. The first one has the default buffer of Pekko.
  pure def configOf(setup: Setup): Config = match setup {
    | ManualProbe => plain(16, 0)
    | SmallBuffer => plain(1, 0)
    | LateStart => delayed(2, 0, 2, 1)
    | ManualVia => delayed(2, 0, 1, 0)
    | ListOnly => delayed(0, 3, 1, 0)
    | FailingList => plain(0, 2)
    | ListVia => delayed(0, 3, 1, 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:48-75
  pure def restOf(setup: Setup): Rest = match setup {
    | ListOnly => ThenCompletion
    | ListVia => ThenCompletion
    | FailingList => ThenFailureOnPull
    | _ => Unknown
  }

  // fraktor-added: the elements that the source has and that have not arrived.
  pure def waiting(s: State): int = s.sent - s.seen.arrived

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:226-231
  pure def isOpen(s: State): bool = s.config.opensAt <= s.elapsed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  // The timer goes with its stage.
  pure def timerQueued(s: State): bool = not(isOpen(s)) and s.phase == Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:387-388
  pure def endWaits(s: State): bool = (s.phase == Completed or s.phase == Failed) and not(s.endTaken)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  pure def signalWaits(s: State): bool = s.seen.taken < s.seen.arrived or endWaits(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:228-231
  // The timer brings an element when it fires.
  pure def timerBringsSignal(s: State): bool =
    timerQueued(s) and s.seen.arrived < s.seen.asked and waiting(s) > 0

  // fraktor-added: the end of a call. It notes what the test sees.
  pure def after(s: State, verdict: Verdict): State =
    { ...s, timer: if (timerQueued(s)) DueIn(s.config.opensAt - s.elapsed) else NoTimer, verdict: verdict }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:226-231
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  // Whatever is there and asked for arrives. The completion comes with the last element, and the error of a list
  // with the demand for more.
  pure def flowing(s: State): State = {
    pure val wanted = s.seen.asked - s.seen.arrived
    pure val open = isOpen(s) and s.phase == Running and wanted > 0
    pure val moved = if (not(open)) 0 else if (wanted < waiting(s)) wanted else waiting(s)
    pure val ends = open and moved == waiting(s) and s.rest == ThenCompletion
    pure val fails = open and wanted > waiting(s) and s.rest == ThenFailureOnPull
    { ...s, phase: if (ends) Completed else if (fails) Failed else s.phase, seen: arrive(s.seen, moved) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:99-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:245
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-231
  // The one clock stands at `time`. A timer that was due by then has fired at its own time.
  pure def movedTo(s: State, time: int): State = flowing({ ...s, elapsed: time })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // Whether a wait until `limit` finds a signal. Pekko leaves it open for a timer that is due at `limit` itself.
  // fraktor-added: such a signal counts as found.
  pure def isDue(s: State, limit: int): bool =
    signalWaits(s) or (timerBringsSignal(s) and s.config.opensAt <= limit)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // A wait until `limit`. It ends early with a signal.
  pure def waited(s: State, limit: int): State = {
    pure val end =
      if (signalWaits(s)) s.elapsed
      else if (isDue(s, limit)) s.config.opensAt
      else limit
    movedTo(s, end)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // The signal at the head of the queue.
  pure def firstSignal(s: State): Verdict =
    if (s.seen.taken < s.seen.arrived) Got(Element(s.seen.taken + 1))
    else if (not(endWaits(s))) GotNothing
    else if (s.phase == Failed) Got(Failure)
    else Got(Completion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // The signal at the head leaves the queue.
  pure def withoutHead(s: State): State =
    if (s.seen.taken < s.seen.arrived) { ...s, seen: take(s.seen, 1) }
    else { ...s, endTaken: s.endTaken or endWaits(s) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // The signal at the head after a wait, whatever it is. `due` says that the wait had to find one.
  pure def taking(w: State, due: bool): State = {
    pure val left = withoutHead(w)
    pure val noted = { ...left, seen: wait(left.seen, signalWaits(w), due) }
    after(noted, firstSignal(w))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
  // An assertion on the signal at the head after a wait. It takes the signal, also the wrong one.
  pure def judging(w: State, wanted: Verdict): State = {
    pure val left = withoutHead(w)
    pure val passes = firstSignal(w) == wanted
    pure val noted = { ...left, seen: judge(left.seen, passes, passes) }
    after(noted, if (passes) Passed else Refused)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-222
  // The stages have started, and nothing is asked for.
  pure def opened(setup: Setup): State = {
    pure val config = configOf(setup)
    pure val started = {
      setup: setup,
      config: config,
      phase: Running,
      rest: restOf(setup),
      sent: config.listed,
      endTaken: false,
      cancelHeard: false,
      elapsed: config.startsAt,
      timer: NoTimer,
      verdict: NotAsked,
      seen: FRESH,
    }
    after(started, NotAsked)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1043
  pure def asked(s: State, amount: int): State = flowing({ ...s, seen: ask(s.seen, amount) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // A publisher probe that has completed gets no signal of a cancellation, also while its elements wait. A list is
  // open until the stream has ended.
  pure def sourceIsOpen(s: State): bool = s.config.listed > 0 or s.rest == Unknown

  // fraktor-added: the contract covers what the publisher probe sends until the stream ends.
  pure def maySend(s: State): bool = s.config.listed == 0 and s.phase == Running and s.rest == Unknown

  // fraktor-added: start of the model, with each stream.
  action init: bool = {
    nondet setup = Set(ManualProbe, SmallBuffer, LateStart, ManualVia, ListOnly, FailingList, ListVia).oneOf()
    state' = opened(setup)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1043
  action request: bool = {
    nondet amount = AMOUNTS.oneOf()
    val s = asked(state, amount)
    all {
      state.seen.asked - state.seen.arrived + amount <= MAX_DEMAND,
      state' = after(s, NotAsked),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-329
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:241-248
  // The stream has demand for the element, if only for its input buffer.
  action sendNext: bool = {
    val s = flowing({ ...state, sent: state.sent + 1 })
    all {
      maySend(state),
      waiting(state) < state.config.ahead,
      state.sent < MAX_ELEMENTS,
      state' = after(s, Passed),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:336-339
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // The completion waits for the elements before it.
  action sendComplete: bool = {
    val s =
      if (waiting(state) > 0) { ...state, rest: ThenCompletion }
      else { ...state, phase: Completed, seen: complete(state.seen, 0) }
    all {
      maySend(state),
      state' = after(s, NotAsked),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:341-344
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  // No element is on its way. `async_time_publisher_contract.qnt` has an error that overtakes elements.
  action sendError: bool = {
    val s = { ...state, phase: Failed }
    all {
      maySend(state),
      waiting(state) == 0,
      state' = after(s, NotAsked),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1054-1057
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-238
  action cancel: bool = {
    val heard = sourceIsOpen(state)
    val s =
      if (state.phase != Running) state
      else { ...state, phase: Cancelled, cancelHeard: heard, seen: stop(state.seen, heard, sourceIsOpen(state)) }
    state' = after(s, NotAsked)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  // A callback runs in the stage of the source. It completes the stage, or fails and fails the stage with it. What
  // waits there is lost.
  action invoke: bool = {
    nondet fails = Set(true, false).oneOf()
    val s = { ...state, phase: if (fails) Failed else Completed }
    all {
      state.phase == Running,
      state' = after(s, NotAsked),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:99-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:245
  // Time passes, and the test makes no call.
  action advance: bool = {
    nondet duration = DURATIONS.oneOf()
    val s = movedTo(state, state.elapsed + duration)
    state' = after(s, NotAsked)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:99-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:245
  // Three seconds pass in steps of 2, so that the last step is shorter.
  action advanceInSteps: bool = {
    val s = movedTo(state, state.elapsed + 3)
    state' = after(s, NotAsked)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-231
  // Time passes until the timer fires, if there is one.
  action advanceToNextTimer: bool = {
    val queued = timerQueued(state)
    val s = if (queued) movedTo(state, state.config.opensAt) else state
    state' = after(s, if (queued) Passed else Refused)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:441-442
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  action nextSignal: bool = {
    val limit = state.elapsed + DEFAULT_WAIT
    val w = waited(state, limit)
    val due = isDue(state, limit)
    state' = taking(w, due)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:447-448
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // A duration of zero asks for a signal that is there.
  action nextSignalWithin: bool = {
    nondet duration = Set(0, 1, 4).oneOf()
    val limit = state.elapsed + duration
    val w = waited(state, limit)
    val due = isDue(state, limit)
    state' = taking(w, due)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:500-503
  // The test expects the next element, or a later one.
  action expectNext: bool = {
    nondet element = Set(state.seen.taken + 1, state.seen.taken + 2).oneOf()
    val w = waited(state, state.elapsed + DEFAULT_WAIT)
    state' = judging(w, Got(Element(element)))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1048-1052
  action requestNext: bool = {
    nondet element = Set(state.seen.taken + 1, state.seen.taken + 2).oneOf()
    val s = asked(state, 1)
    val w = waited(s, s.elapsed + DEFAULT_WAIT)
    all {
      state.seen.asked - state.seen.arrived < MAX_DEMAND,
      state' = judging(w, Got(Element(element))),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:562-565
  // Two elements, and the second one is the next after the first or a later one. The call ends with the
  // signal that it does not want.
  action expectNextN: bool = {
    nondet second = Set(state.seen.taken + 2, state.seen.taken + 3).oneOf()
    val w = waited(state, state.elapsed + DEFAULT_WAIT)
    val first = judging(w, Got(Element(state.seen.taken + 1)))
    val v = waited(first, first.elapsed + DEFAULT_WAIT)
    val both = judging(v, Got(Element(second)))
    state' = if (first.verdict == Refused) first else both
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:609-612
  action expectComplete: bool = {
    val w = waited(state, state.elapsed + DEFAULT_WAIT)
    state' = judging(w, Got(Completion))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:617
  action expectError: bool = {
    val w = waited(state, state.elapsed + DEFAULT_WAIT)
    state' = judging(w, Got(Failure))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:772-775
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:736-765
  // The call takes the message that it does not want. A message that comes as the time ends is left.
  action expectNoMessage: bool = {
    nondet duration = DURATIONS.oneOf()
    val limit = state.elapsed + duration
    val disturbed = isDue(state, limit - 1)
    val w = waited(state, limit)
    val s = if (disturbed) withoutHead(w) else movedTo(state, limit)
    state' = after(s, if (disturbed) Refused else Passed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // The call ends with the last element that it may take, or with the time. `async_time_publisher_contract.qnt` has
  // a call that gets as far as the terminal signal.
  action receiveWithin: bool = {
    nondet duration = DURATIONS.oneOf()
    nondet max = AMOUNTS.oneOf()
    val limit = state.elapsed + duration
    val w = waited(state, limit)
    val there = w.seen.arrived - w.seen.taken
    val count = if (there < max) there else max
    val s = { ...w, elapsed: if (count == max) w.elapsed else limit, seen: take(w.seen, count) }
    all {
      count == max or not(endWaits(w)),
      state' = after(s, Collected(count)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-850
  // The test takes the elements that are there, without a wait.
  action receivedElements: bool = {
    val count = state.seen.arrived - state.seen.taken
    val s = { ...state, seen: take(state.seen, count) }
    state' = after(s, Collected(count))
  }

  // fraktor-added: each call that a test can make. The groups give the walks of the replay time to use a stream
  // before it ends.
  action call: bool = any {
    request,
    sendNext,
    any { requestNext, expectNext, expectNextN },
    any { nextSignal, nextSignalWithin, receiveWithin, receivedElements },
    any { expectComplete, expectError, expectNoMessage },
    any {
      any { advance, advanceInSteps, advanceToNextTimer },
      any { sendComplete, sendError, cancel, invoke },
    },
  }

  // fraktor-added: next-state relation of the model. A call starts only where the invariant holds. This hides no
  // violation: `init` satisfies the invariant, and each state is checked before a call starts from it. It lets the
  // solver use what it has shown for the last state, instead of showing it again from `init`.
  action step: bool = all { invariant, call }

  // fraktor-added: the walks of the replay that cancel behind a completion. The publisher probe sends an element and
  // completes, and then the test cancels without having asked for anything. A list is cancelled at once.
  action cancelBehindCompletionStep: bool = any {
    all { maySend(state), state.sent == 0, sendNext },
    all { maySend(state), state.sent > 0, sendComplete },
    all { not(maySend(state)), cancel },
  }

  // fraktor-added: negative control, the default wait ends as the timer fires, without the signal that it brings.
  action mutantMissTimer: bool = {
    val s = movedTo(state, state.config.opensAt)
    val noted = { ...s, seen: wait(s.seen, false, true) }
    all {
      not(signalWaits(state)),
      timerBringsSignal(state),
      state.config.opensAt <= state.elapsed + DEFAULT_WAIT,
      state' = after(noted, GotNothing),
    }
  }

  // fraktor-added: negative control, `expectNoMessage` takes a signal that is due as its time ends.
  action mutantCloseWindow: bool = {
    nondet duration = DURATIONS.oneOf()
    val moved = movedTo(state, state.config.opensAt)
    val s = withoutHead(moved)
    val noted = { ...s, seen: judge(s.seen, false, true) }
    all {
      not(signalWaits(state)),
      timerBringsSignal(state),
      state.config.opensAt == state.elapsed + duration,
      state' = after(noted, Refused),
    }
  }

  // fraktor-added: negative control, `expectComplete` passes with the failure of the stream.
  action mutantForgiveFailure: bool = all {
    firstSignal(state) == Got(Failure),
    val s = withoutHead(state)
    state' = after({ ...s, seen: judge(s.seen, true, false) }, Passed),
  }

  // fraktor-added: negative control, a completion overtakes the elements in the input buffer.
  action mutantOvertake: bool = all {
    maySend(state),
    isOpen(state),
    waiting(state) > 0,
    state' = after({ ...state, phase: Completed, seen: complete(state.seen, waiting(state)) }, NotAsked),
  }

  // fraktor-added: negative control, an open source does not hear of the cancellation.
  action mutantLoseCancel: bool = all {
    state.phase == Running,
    sourceIsOpen(state),
    state' = after({ ...state, phase: Cancelled, seen: stop(state.seen, false, true) }, NotAsked),
  }

  // fraktor-added: negative control, an element arrives that nobody has asked for, and the test gets it.
  action mutantPushUnasked: bool = all {
    state.phase == Running,
    isOpen(state),
    waiting(state) > 0,
    state.seen.taken == state.seen.arrived,
    state' = after({ ...state, seen: take(arrive(state.seen, 1), 1) }, Collected(1)),
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantMissTimerStep: bool = any { call, mutantMissTimer }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantCloseWindowStep: bool = any { call, mutantCloseWindow }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantForgiveFailureStep: bool = any { call, mutantForgiveFailure }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantOvertakeStep: bool = any { call, mutantOvertake }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantLoseCancelStep: bool = any { call, mutantLoseCancel }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantPushUnaskedStep: bool = any { call, mutantPushUnasked }

  // fraktor-added: start of a scenario, with its stream.
  action openedAs(setup: Setup): bool = state' = opened(setup)

  // fraktor-added: a request of a scenario, with its amount.
  action requestOf(amount: int): bool = state' = after(asked(state, amount), NotAsked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1052
  // The counters follow each other: taken, arrived, sent. The elements of a list are there from the start.
  val queuesAreInOrder: bool = and {
    0 <= state.seen.taken,
    state.seen.arrived <= state.sent,
    state.config.listed <= state.sent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:241-248
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  // A running stream keeps no element back that the test has asked for.
  val demandIsServed: bool = (state.phase == Running and isOpen(state)) implies or {
    state.seen.arrived == state.seen.asked,
    state.seen.arrived == state.sent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:226-231
  // Nothing passes the operators before the timer has fired.
  val timerHoldsElementsBack: bool = not(isOpen(state)) implies state.seen.arrived == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  // A stream that runs to its completion still has an element to deliver, because it completes with the last one.
  // A list that fails does so with the first demand that it has no element for.
  val endComesWithTheLastElement: bool = and {
    (state.phase == Running and state.rest == ThenCompletion) implies waiting(state) > 0,
    (state.phase == Running and state.rest == ThenFailureOnPull) implies and {
      isOpen(state),
      state.seen.asked <= state.sent,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  // The source hears of each cancellation of the stream while it is open, and of nothing else.
  val cancellationReachesAnOpenSource: bool =
    state.cancelHeard == (state.phase == Cancelled and sourceIsOpen(state))

  // fraktor-added: conjunction of the guarantees.
  val invariant: bool = and {
    contractHolds(state.seen),
    queuesAreInOrder,
    demandIsServed,
    timerHoldsElementsBack,
    endComesWithTheLastElement,
    cancellationReachesAnOpenSource,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInitialDelaySpec.scala:44-54
  // The timer fires while nothing is asked for, and the elements come with the demand.
  run timerWithoutDemandTest = openedAs(ListOnly)
    .then(expectNoMessage).expect(state.verdict == Passed and invariant)
    .then(advanceInSteps).then(advanceInSteps)
    .expect(state.seen.arrived == 0 and state.timer == NoTimer and invariant)
    .then(requestOf(3)).expect(state.seen.arrived == 3 and state.phase == Completed and invariant)
    .then(nextSignal).expect(state.verdict == Got(Element(1)) and invariant)
    .then(receivedElements).expect(state.verdict == Collected(2) and invariant)
    .then(expectComplete).expect(state.verdict == Passed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // The default wait ends before the timer fires, and the next one ends with it.
  run waitFollowsTheTimerTest = openedAs(ManualVia)
    .then(sendNext).then(sendNext).expect(state.verdict == Passed and state.sent == 2 and invariant)
    .then(sendComplete).then(requestOf(3))
    .then(nextSignal).expect(state.verdict == GotNothing and state.elapsed == 3 and invariant)
    .then(nextSignal).expect(state.verdict == Got(Element(1)) and state.elapsed == 4 and invariant)
    .then(expectError).expect(state.verdict == Refused and state.seen.taken == 2 and invariant)
    .then(nextSignal).expect(state.verdict == Got(Completion) and state.elapsed == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:219-222
  run delayStartsWithTheStagesTest = openedAs(LateStart)
    .then(advanceToNextTimer).expect(state.verdict == Passed and state.elapsed == 5 and invariant)
    .then(advanceToNextTimer).expect(state.verdict == Refused and state.elapsed == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  // The error comes behind the elements that have arrived.
  run errorFollowsTheElementsTest = openedAs(ManualProbe)
    .then(requestOf(1)).then(sendNext).then(sendError)
    .then(receivedElements).expect(state.verdict == Collected(1) and invariant)
    .then(nextSignal).expect(state.verdict == Got(Failure) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:48-75
  // A list fails when it is asked for more than it has, and not with its last element.
  run listFailsWhenAskedForMoreTest = openedAs(FailingList)
    .then(requestOf(1)).then(requestOf(1)).expect(state.seen.arrived == 2 and state.phase == Running and invariant)
    .then(requestOf(1)).expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-238
  // What has arrived before the cancellation stays there, and no terminal signal follows.
  run cancelKeepsWhatHasArrivedTest = openedAs(SmallBuffer)
    .then(requestOf(1)).then(sendNext).then(cancel).expect(state.cancelHeard and invariant)
    .then(nextSignal).expect(state.verdict == Got(Element(1)) and invariant)
    .then(nextSignal).expect(state.verdict == GotNothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // The element still waits, so the stream runs, but the publisher probe has completed.
  run cancelBehindCompletionTest = openedAs(ManualProbe)
    .then(sendNext).then(sendComplete).expect(state.phase == Running and invariant)
    .then(cancel).expect(state.phase == Cancelled and not(state.cancelHeard) and invariant)
    .then(nextSignal).expect(state.verdict == GotNothing and invariant)

  // fraktor-added: the contract refuses a wait that misses the timer.
  run mutantMissTimerTest = openedAs(ListVia)
    .then(requestOf(1)).then(state' = after(movedTo(state, 1), NotAsked)).then(mutantMissTimer)
    .expect(state.seen.missed and not(contractHolds(state.seen)))

  // fraktor-added: the contract refuses a signal that `expectNoMessage` takes too early.
  run mutantCloseWindowTest = openedAs(ListVia)
    .then(requestOf(1)).then(advanceInSteps).then(mutantCloseWindow)
    .expect(state.seen.misjudged and not(contractHolds(state.seen)))

  // fraktor-added: the contract refuses a failure that passes for a completion.
  run mutantForgiveFailureTest = openedAs(ManualProbe)
    .then(sendError).then(mutantForgiveFailure)
    .expect(state.seen.misjudged and not(contractHolds(state.seen)))

  // fraktor-added: the contract refuses a completion that overtakes an element.
  run mutantOvertakeTest = openedAs(ManualProbe)
    .then(sendNext).then(mutantOvertake)
    .expect(state.seen.overtaken and not(contractHolds(state.seen)))

  // fraktor-added: the contract refuses a cancellation that is lost.
  run mutantLoseCancelTest = openedAs(ListOnly)
    .then(mutantLoseCancel)
    .expect(state.seen.misheard and not(contractHolds(state.seen)))

  // fraktor-added: the contract refuses an element that nobody has asked for.
  run mutantPushUnaskedTest = openedAs(FailingList)
    .then(mutantPushUnasked)
    .expect(state.seen.arrived > state.seen.asked and not(contractHolds(state.seen)))
}
