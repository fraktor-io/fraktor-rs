// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: ActorCell.scala:641-702 binds context before construction.
// Children.scala:313-351 reserves the name before starting the child.
// FaultHandling.scala:158-178,180-212,247-303 waits for child termination
// before retrying creation or closing the parent. A normal restart uses
// Actor.scala:627-647 to stop the old children and call preStart again.
module constructor_children {
  type Start = { duplicate: bool, retry: bool }
  type Phase = Empty | Pending(Start) | Running(int) | Stopped
  type Mode = Fixed | RejectFirstChild | SkipStopCleanup | RetryBeforeCleanup | RunHooksOnFailedConstructor
  type Event = Factory(int) | ChildRegistered(int) | DuplicateRejected(int)
    | ChildStopped(int) | PreStarted(int) | PostRestarted(int)
  type Observation = {
    parentAlive: bool,
    childPresent: bool,
    lifecycle: List[Event],
    parentStops: List[int],
    replies: List[int],
  }

  var phase: Phase
  var obs: Observation

  action init = all {
    phase' = Empty,
    obs' = { parentAlive: false, childPresent: false, lifecycle: [], parentStops: [], replies: [] },
  }

  // One supervised actor and one child name. Each action after reservation
  // drains the selected input through supervision to quiescence.
  action reserveWith(duplicate: bool, retry: bool): bool = all {
    phase == Empty,
    phase' = Pending({ duplicate: duplicate, retry: retry }),
    obs' = { ...obs, parentAlive: true },
  }

  action reserve = {
    nondet duplicate = Set(false, true).oneOf()
    nondet retry = Set(false, true).oneOf()
    reserveWith(duplicate, retry)
  }

  pure def running(x: Observation, attempt: int, restarting: bool): Observation = {
    val built = x.lifecycle.concat([Factory(attempt), ChildRegistered(attempt)])
    val hooked = if (restarting) built.append(PostRestarted(attempt)) else built
    { ...x, childPresent: true, lifecycle: hooked.append(PreStarted(attempt)) }
  }

  pure def failed(x: Observation): Observation =
    { ...x, childPresent: true,
      lifecycle: x.lifecycle.concat([Factory(1), ChildRegistered(1), DuplicateRejected(1)]) }

  pure def closeChild(x: Observation, attempt: int): Observation =
    { ...x, childPresent: false, lifecycle: x.lifecycle.append(ChildStopped(attempt)) }

  action completeUsing(mode: Mode): bool = match phase {
    | Pending(input) =>
      if (mode == RejectFirstChild) all {
        phase' = Stopped,
        obs' = { ...obs, parentAlive: false, lifecycle: [Factory(1)] },
      } else if (not(input.duplicate)) all {
        phase' = Running(1),
        obs' = running(obs, 1, false),
      } else if (input.retry) all {
        phase' = if (mode == RetryBeforeCleanup) phase else Running(2),
        val partial = failed(obs)
        obs' = if (mode == RetryBeforeCleanup)
          { ...partial, lifecycle: partial.lifecycle.concat([Factory(2), DuplicateRejected(2)]) }
          else running(closeChild(partial, 1), 2, false),
      } else all {
        phase' = Stopped,
        val stopped = if (mode == SkipStopCleanup) failed(obs)
          else if (mode == RunHooksOnFailedConstructor) {
            val cleaned = closeChild(failed(obs), 1)
            { ...cleaned, lifecycle: cleaned.lifecycle.append(PreStarted(1)), parentStops: cleaned.parentStops.append(1) }
          }
          else closeChild(failed(obs), 1)
        obs' = { ...stopped, parentAlive: false },
      }
    | _ => all { false, phase' = phase, obs' = obs }
  }

  action complete = completeUsing(Fixed)

  action ping = match phase {
    | Running(attempt) => all {
      obs.replies.length() < 2,
      phase' = phase,
      obs' = { ...obs, replies: obs.replies.append(attempt) },
    }
    | _ => all { false, phase' = phase, obs' = obs }
  }

  action crash = match phase {
    | Running(attempt) => all {
      obs.parentStops == [],
      phase' = Running(attempt + 1),
      obs' = running({ ...closeChild(obs, attempt), parentStops: [attempt] }, attempt + 1, true),
    }
    | _ => all { false, phase' = phase, obs' = obs }
  }

  action stop = match phase {
    | Running(attempt) => all {
      phase' = Stopped,
      obs' = { ...closeChild(obs, attempt), parentAlive: false, parentStops: obs.parentStops.append(attempt) },
    }
    | _ => all { false, phase' = phase, obs' = obs }
  }

  // A stopped parent stays as it is.
  action idle = all { phase == Stopped, phase' = phase, obs' = obs }

  action step = any { reserve, complete, ping, crash, stop, idle }

  val constructorCanRegisterChild = 1.to(3).forall(attempt => {
    val started = obs.lifecycle.select(event => event == Factory(attempt))
    obs.lifecycle.select(event => event == ChildRegistered(attempt)).length() == started.length()
  })

  val failedConstructorSkipsHooks = obs.lifecycle.select(event => event == DuplicateRejected(1)) == [] or
    (obs.lifecycle.select(event => event == PreStarted(1)) == [] and
      obs.parentStops.select(attempt => attempt == 1) == [])

  val stopsWithoutOrphan = obs.parentAlive or not(obs.childPresent)

  val stopsBeforeReusingName = 1.to(2).forall(attempt => {
    val nextFactory = Factory(attempt + 1)
    val ended = ChildStopped(attempt)
    val order = obs.lifecycle.select(event => event == ended or event == nextFactory)
    order.select(event => event == nextFactory) == [] or order == [ended, nextFactory]
  })

  val invariant = all {
    constructorCanRegisterChild, failedConstructorSkipsHooks, stopsWithoutOrphan, stopsBeforeReusingName,
  }

  action rejectFirstChildStep = any { reserve, completeUsing(RejectFirstChild) }
  action skipStopCleanupStep = any { reserve, completeUsing(SkipStopCleanup) }
  action retryBeforeCleanupStep = any { reserve, completeUsing(RetryBeforeCleanup) }
  action runHooksOnFailedConstructorStep = any { reserve, completeUsing(RunHooksOnFailedConstructor) }

  run childAvailableBeforePreStartTest = init.then(reserveWith(false, false)).then(complete).then(ping)
    .expect(invariant and obs.lifecycle == [Factory(1), ChildRegistered(1), PreStarted(1)] and obs.replies == [1])

  run stopAfterDuplicateTest = init.then(reserveWith(true, false)).then(complete)
    .expect(invariant and obs.lifecycle == [Factory(1), ChildRegistered(1), DuplicateRejected(1), ChildStopped(1)]
      and not(obs.parentAlive) and obs.parentStops == [])

  run retryAfterDuplicateThenRestartTest = init.then(reserveWith(true, true)).then(complete)
    .then(ping).then(crash).then(ping).then(stop)
    .expect(invariant and obs.replies == [2, 3] and obs.parentStops == [2, 3] and not(obs.parentAlive))

  run rejectFirstChildBreaksInvariantTest = init.then(reserveWith(false, false))
    .then(rejectFirstChildStep)
    .expect(not(constructorCanRegisterChild) and not(invariant))

  run skipStopCleanupBreaksInvariantTest = init.then(reserveWith(true, false))
    .then(skipStopCleanupStep)
    .expect(not(stopsWithoutOrphan) and not(invariant))

  run retryBeforeCleanupBreaksInvariantTest = init.then(reserveWith(true, true))
    .then(retryBeforeCleanupStep)
    .expect(not(stopsBeforeReusingName) and not(invariant))

  run runHooksOnFailedConstructorBreaksInvariantTest = init.then(reserveWith(true, false))
    .then(runHooksOnFailedConstructorStep)
    .expect(not(failedConstructorSkipsHooks) and not(invariant))
}
