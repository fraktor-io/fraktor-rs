// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the workers of one `SelectionHandler` see of their channels, their notifications and the capacity.
//
// A command starts a worker that opens one channel. Workers and channels have the number of their start.
// A readiness is told once for each time that its interest was enabled. A full handler gives a command
// back to its parent, and refuses it when no retry is left. The worker gives its place back when it ends.
//
// Pekko lets an operating system thread and the garbage collector end channels. Here the host is a port,
// so the contract also covers refused channels and interest changes, closure and late readiness.
// A worker that ends without closing its channel closes it, as
// `TcpConnection.postStop` does. A place at the selector is used again, so `places` says how many exist.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:36-385
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
// spec: actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala:28-49
// Differences: none.
module io_selection_contract {
  // fraktor-added: bound of the workers in one run of the model.
  pure val MAX_WORKERS = 4

  // fraktor-added: bound of the commands that wait for another try at one time.
  pure val MAX_WAITING = 2

  // fraktor-added: the numbers of the workers.
  pure val WORKERS = 1.to(MAX_WORKERS)

  // fraktor-added: an interest that was never enabled.
  pure val IDLE: Wait = { enabled: false, balance: 0 }

  // fraktor-added: each start takes the next unused slot, even if the host refuses the channel.
  pure val UNUSED: Channel = { alive: false, phase: Unused, read: IDLE, write: IDLE, andThen: NoThunk }

  // How many workers a handler has at most.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:36-54
  type Limit = Unlimited | Limited(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:106-109
  type Interest = Read | Write

  // The balance counts enables minus notifications. Disabling leaves the balance alone.
  // A duplicate notification can make it negative even after the interest was cleared.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  type Wait = { enabled: bool, balance: int }

  // `Refused`: the host opened no channel. `Closing`: the channel was cancelled, and the host is at it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-267
  type Phase = Unused | Refused | Open | Closing | Closed

  // What the worker wants to be run once its channel is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:74-81
  type AndThen = NoThunk | Waiting | Ran

  // fraktor-added: the worker can outlive its channel, or end while the channel is still closing.
  type Channel = { alive: bool, phase: Phase, read: Wait, write: Wait, andThen: AndThen }

  // fraktor-added: the four slots in start order. A tuple keeps their positions fixed across steps.
  type Channels = (Channel, Channel, Channel, Channel)

  // `waiting` has the retries that are left for each command that the parent has. `told` has the
  // readiness that the last step told, in the order of telling.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:320-325
  type State = {
    limit: Limit,
    retries: int,
    started: int,
    channels: Channels,
    waiting: List[int],
    refusals: int,
    places: int,
    told: List[{ worker: int, interest: Interest }],
    isStopped: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:320-325
  pure def created(limit: Limit, retries: int): State = {
    limit: limit,
    retries: retries,
    started: 0,
    channels: (UNUSED, UNUSED, UNUSED, UNUSED),
    waiting: List(),
    refusals: 0,
    places: 0,
    told: List(),
    isStopped: false,
  }

  // fraktor-added: whether the host has something of the channel.
  pure def isRegistered(channel: Channel): bool = channel.phase == Open or channel.phase == Closing

  // fraktor-added: workers are numbered from one.
  pure def channelOf(s: State, worker: int): Channel =
    if (worker == 1) s.channels._1
    else if (worker == 2) s.channels._2
    else if (worker == 3) s.channels._3
    else s.channels._4

  // fraktor-added: bind the changed channel once so Apalache need not inline its update in every slot.
  pure def replacing(s: State, worker: int, channel: Channel): Channels = {
    pure val replacement = channel
    (
      if (worker == 1) replacement else s.channels._1,
      if (worker == 2) replacement else s.channels._2,
      if (worker == 3) replacement else s.channels._3,
      if (worker == 4) replacement else s.channels._4,
    )
  }

  // fraktor-added: apply the same operation to all four slots on shutdown.
  pure def eachChannel(c: Channels, change: Channel => Channel): Channels =
    (change(c._1), change(c._2), change(c._3), change(c._4))

  // fraktor-added: check each slot without looking up its worker number.
  pure def allChannels(c: Channels, holds: Channel => bool): bool =
    and { holds(c._1), holds(c._2), holds(c._3), holds(c._4) }

  // fraktor-added: count slots directly, without constructing a set of worker IDs.
  pure def countSlots(c: Channels, matches: Channel => bool): int =
    (if (matches(c._1)) 1 else 0) + (if (matches(c._2)) 1 else 0)
      + (if (matches(c._3)) 1 else 0) + (if (matches(c._4)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def workerCount(s: State): int = countSlots(s.channels, c => c.alive)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  pure def hasPlace(s: State): bool = match s.limit {
    | Unlimited => true
    | Limited(limit) => workerCount(s) < limit
  }

  // fraktor-added: count occupied slots directly, including those still closing after a worker ends.
  pure def registrations(s: State): int = countSlots(s.channels, isRegistered)

  // fraktor-added: the larger number.
  pure def larger(a: int, b: int): int = if (a > b) a else b

  // A worker whose channel the host refuses ends at once and leaves its place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:370-376
  pure def withStarted(s: State, hostOpens: bool): State = {
    pure val worker = s.started + 1
    pure val channel = { ...UNUSED, alive: hostOpens, phase: if (hostOpens) Open else Refused }
    pure val occupied = registrations(s) + 1
    {
      ...s,
      started: worker,
      channels: replacing(s, worker, channel),
      places: if (hostOpens) larger(s.places, occupied) else s.places,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:367-385
  pure def withCommand(s: State, retriesLeft: int, hostOpens: bool): State =
    if (hasPlace(s)) withStarted(s, hostOpens)
    else if (retriesLeft >= 1) { ...s, waiting: s.waiting.append(retriesLeft - 1) }
    else { ...s, refusals: s.refusals + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  pure def enabledWait(w: Wait): Wait =
    if (w.enabled) w else { enabled: true, balance: w.balance + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
  pure def disabledWait(w: Wait): Wait = { ...w, enabled: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172
  pure def toldWait(w: Wait): Wait = { enabled: false, balance: w.balance - 1 }

  // fraktor-added: the channel with a changed interest.
  pure def withWait(channel: Channel, interest: Interest, change: Wait => Wait): Channel = match interest {
    | Read => { ...channel, read: change(channel.read) }
    | Write => { ...channel, write: change(channel.write) }
  }

  // fraktor-added: the state with a changed interest.
  pure def withChange(s: State, worker: int, interest: Interest, change: Wait => Wait): State = {
    pure val channel = channelOf(s, worker)
    { ...s, channels: replacing(s, worker, withWait(channel, interest, change)) }
  }

  // The readiness for writing is told before the one for reading.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  pure def toldInOrder(worker: int, channel: Channel): List[{ worker: int, interest: Interest }] = {
    pure val writing = { worker: worker, interest: Write }
    pure val reading = { worker: worker, interest: Read }
    if (channel.write.enabled) {
      if (channel.read.enabled) [writing, reading] else [writing]
    } else if (channel.read.enabled) [reading] else []
  }

  // Everything that is enabled is ready.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  pure def withAllReady(s: State, worker: int): State = {
    pure val channel = channelOf(s, worker)
    pure val read = if (channel.read.enabled) toldWait(channel.read) else channel.read
    pure val write = if (channel.write.enabled) toldWait(channel.write) else channel.write
    {
      ...s,
      channels: replacing(s, worker, { ...channel, read: read, write: write }),
      told: toldInOrder(worker, channel),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  pure def withReady(s: State, worker: int, interest: Interest): State =
    { ...withChange(s, worker, interest, toldWait), told: List({ worker: worker, interest: interest }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-273
  pure def cancelled(channel: Channel, andThen: AndThen): Channel =
    if (channel.phase == Open)
      { ...channel, phase: Closing, read: disabledWait(channel.read), write: disabledWait(channel.write), andThen: andThen }
    else channel

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:275-278
  pure def closedChannel(channel: Channel): Channel =
    if (isRegistered(channel))
      {
        ...channel,
        phase: Closed,
        read: disabledWait(channel.read),
        write: disabledWait(channel.write),
        andThen: if (channel.andThen == Waiting) Ran else channel.andThen,
      }
    else channel

  // The place of a worker is free when the worker has ended, also while the host still closes its channel.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def ended(channel: Channel): Channel = { ...channel, alive: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  pure def withEnded(s: State, worker: int): State = {
    pure val channel = channelOf(s, worker)
    { ...s, channels: replacing(s, worker, ended(cancelled(channel, NoThunk))) }
  }

  // fraktor-added: the host discarded the channel without posting Closed. The worker fails on the error.
  pure def withRefusedInterest(s: State, worker: int): State = {
    pure val channel = channelOf(s, worker)
    { ...s, channels: replacing(s, worker, ended(closedChannel(channel))) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-239
  pure def withStopped(s: State): State = {
    ...s,
    channels: eachChannel(s.channels, c => ended(closedChannel(c))),
    isStopped: true,
  }

  // fraktor-added: nothing was told in a step that is not about readiness.
  pure def quiet(s: State): State = { ...s, told: List() }

  // fraktor-added: only the choice of a worker needs the slot numbers.
  pure def matching(s: State, accepts: Channel => bool): Set[int] = WORKERS.filter(w => {
    pure val channel = channelOf(s, w)
    accepts(channel)
  })

  // fraktor-added: the IDs of the workers that have not ended.
  pure def workers(s: State): Set[int] = matching(s, c => c.alive)

  // fraktor-added: the workers that have an open channel.
  pure def openWorkers(s: State): Set[int] = matching(s, c => c.alive and c.phase == Open)

  // fraktor-added: the wait for one interest.
  pure def waitOf(channel: Channel, interest: Interest): Wait = match interest {
    | Read => channel.read
    | Write => channel.write
  }

  // fraktor-added: a state with `n` open channels and no limit.
  pure def opened(n: int): State = 1.to(n).fold(created(Unlimited, 0), (s, _) => withStarted(s, true))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:36-54
  action init: bool = {
    nondet limit = Set(Unlimited, Limited(1), Limited(2)).oneOf()
    nondet retries = 0.to(2).oneOf()
    state' = created(limit, retries)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:328
  action command: bool = {
    nondet hostOpens = Set(true, false).oneOf()
    all {
      not(state.isStopped),
      state.started < MAX_WORKERS,
      state.waiting.length() < MAX_WAITING,
      state' = quiet(withCommand(state, state.retries, hostOpens)),
    }
  }

  // The parent gives a command back to the handler.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:330
  action retry: bool = {
    nondet hostOpens = Set(true, false).oneOf()
    all {
      not(state.isStopped),
      state.started < MAX_WORKERS,
      state.waiting.length() > 0,
      state' = {
        val dequeued = { ...state, waiting: state.waiting.tail() }
        quiet(withCommand(dequeued, state.waiting.head(), hostOpens))
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  action enable: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    state' = quiet(withChange(state, worker, interest, enabledWait))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
  action disable: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    state' = quiet(withChange(state, worker, interest, disabledWait))
  }

  // fraktor-added: only a new request to enable an interest reaches the host.
  action refuseEnable: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    all {
      not(waitOf(channelOf(state, worker), interest).enabled),
      state' = quiet(withRefusedInterest(state, worker)),
    }
  }

  // fraktor-added: only an outstanding request can be withdrawn at the host.
  action refuseDisable: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    all {
      waitOf(channelOf(state, worker), interest).enabled,
      state' = quiet(withRefusedInterest(state, worker)),
    }
  }

  // The host finds everything ready that is enabled, perhaps nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:165-179
  action ready: bool = {
    nondet worker = openWorkers(state).oneOf()
    state' = withAllReady(state, worker)
  }

  // The host saw the readiness before the worker disabled the interest, and tells it afterwards.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  action lateReady: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    all {
      waitOf(channelOf(state, worker), interest).enabled,
      state' = withReady(state, worker, interest),
    }
  }

  // The host tells a readiness of a channel that is no longer open. Nobody hears of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:183-186
  action staleReady: bool = {
    nondet worker = matching(state, c => c.phase == Closing or c.phase == Closed).oneOf()
    state' = quiet(state)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:252-278
  action cancel: bool = {
    nondet worker = openWorkers(state).oneOf()
    val channel = channelOf(state, worker)
    state' = {
      ...quiet(state),
      channels: replacing(state, worker, cancelled(channel, Waiting)),
    }
  }

  // The host has closed the channel.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:275-278
  action closed: bool = {
    nondet worker = matching(state, c => c.phase == Closing).oneOf()
    val channel = channelOf(state, worker)
    state' = {
      ...quiet(state),
      channels: replacing(state, worker, closedChannel(channel)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  action stopWorker: bool = {
    nondet worker = workers(state).oneOf()
    state' = quiet(withEnded(state, worker))
  }

  // The supervisor stops a worker that fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:339-344
  action failWorker: bool = {
    nondet worker = workers(state).oneOf()
    state' = quiet(withEnded(state, worker))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:337
  action stopHandler: bool = all { not(state.isStopped), state' = quiet(withStopped(state)) }

  // fraktor-added: after the stop, nothing of the handler is left to act.
  action rest: bool = all { state.isStopped, state' = quiet(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    command,
    retry,
    enable,
    disable,
    refuseEnable,
    refuseDisable,
    ready,
    lateReady,
    staleReady,
    cancel,
    closed,
    stopWorker,
    failWorker,
    stopHandler,
    rest,
  }

  // fraktor-added: the steps of a handler that stops only when it can start no more workers.
  action busyStep: bool = any {
    command,
    retry,
    enable,
    disable,
    ready,
    lateReady,
    staleReady,
    cancel,
    closed,
    stopWorker,
    failWorker,
    all { state.started == MAX_WORKERS, workerCount(state) == 0, stopHandler },
    rest,
  }

  // fraktor-added: the steps of workers that keep their channels open.
  action interestStep: bool = any {
    command,
    enable,
    disable,
    ready,
    lateReady,
    all { state.started == MAX_WORKERS, workerCount(state) == 0, stopHandler },
    rest,
  }

  // fraktor-added: negative control, a readiness is told though its interest was disabled.
  action mutantIgnoreDisable: bool = {
    nondet worker = openWorkers(state).oneOf()
    val read = channelOf(state, worker).read
    all {
      not(read.enabled),
      read.balance > 0,
      state' = withReady(state, worker, Read),
    }
  }

  // fraktor-added: negative control, a readiness is told twice.
  action mutantTellTwice: bool = {
    nondet worker = openWorkers(state).oneOf()
    all {
      channelOf(state, worker).read.enabled,
      state' = {
        val once = withReady(state, worker, Read)
        val notice = { worker: worker, interest: Read }
        { ...withReady(once, worker, Read), told: [notice, notice] }
      },
    }
  }

  // fraktor-added: negative control, the place of a worker that has ended is not given back.
  action mutantKeepPlace: bool = {
    nondet worker = openWorkers(state).oneOf()
    val channel = channelOf(state, worker)
    state' = { ...quiet(state), channels: replacing(state, worker, cancelled(channel, NoThunk)) }
  }

  // fraktor-added: negative control, a refused interest leaves the slot waiting for Closed.
  action mutantWaitForClosed: bool = {
    nondet worker = openWorkers(state).oneOf()
    nondet interest = Set(Read, Write).oneOf()
    all {
      not(waitOf(channelOf(state, worker), interest).enabled),
      state' = quiet(withEnded(state, worker)),
    }
  }

  // fraktor-added: negative control, a stop leaves an open channel at the host.
  action mutantStopLeavesChannel: bool = all {
    not(state.isStopped),
    registrations(state) > 0,
    state' = { ...quiet(state), channels: eachChannel(state.channels, ended), isStopped: true },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoreDisable: bool = any { interestStep, mutantIgnoreDisable }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepTellTwice: bool = any { interestStep, mutantTellTwice }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeepPlace: bool = any { busyStep, mutantKeepPlace }

  // fraktor-added: the walks that refuse an interest but keep the registration.
  action mutantStepWaitForClosed: bool = any { interestStep, retry, mutantWaitForClosed }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepStopLeavesChannel: bool = any { busyStep, mutantStopLeavesChannel }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  val capacityIsKept: bool = match state.limit {
    | Unlimited => true
    | Limited(limit) => workerCount(state) <= limit
  }

  // An interest that is enabled has one more telling to come.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  val toldOncePerEnable: bool = allChannels(state.channels, channel => and {
    channel.read.balance >= (if (channel.read.enabled) 1 else 0),
    channel.write.balance >= (if (channel.write.enabled) 1 else 0),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-239
  val stoppedKeepsNothing: bool = state.isStopped implies registrations(state) == 0 and workerCount(state) == 0

  // fraktor-added: a channel that is not open waits for nothing, and its worker may have ended.
  val onlyOpenChannelsWait: bool =
    allChannels(state.channels, c => c.phase == Open or not(c.read.enabled or c.write.enabled))

  // Every worker that has ended has asked the host to close its channel.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  val endedWorkersLeaveNoOpenChannel: bool =
    allChannels(state.channels, c => c.phase == Open implies c.alive)

  // fraktor-added: places are used again, so there are never more than workers were started.
  val placesAreReused: bool = registrations(state) <= state.places and state.places <= state.started

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    capacityIsKept,
    toldOncePerEnable,
    stoppedKeepsNothing,
    onlyOpenChannelsWait,
    endedWorkersLeaveNoOpenChannel,
    placesAreReused,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala:28-49
  run fullHandlerRefusesTest = (state' = withStarted(created(Limited(1), 0), true))
    .then(command).expect(state.refusals == 1 and state.started == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:377-382
  run retriesRunOutTest = (state' = withStarted(created(Limited(1), 2), true))
    .then(command).expect(state.waiting == [1] and invariant)
    .then(retry).expect(state.waiting == [0] and invariant)
    .then(retry).expect(state.waiting == [] and state.refusals == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:330-334
  run retryFindsFreedPlaceTest = (state' = withStarted(created(Limited(1), 1), true))
    .then(command).then(stopWorker).then(state' = withCommand({ ...state, waiting: [] }, 0, true))
    .expect(workers(state) == Set(2) and state.places == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:170-179
  run readinessIsToldOnceTest = (state' = withChange(opened(1), 1, Read, enabledWait))
    .then(state' = withChange(state, 1, Write, enabledWait)).then(ready)
    .expect(state.told == [{ worker: 1, interest: Write }, { worker: 1, interest: Read }] and invariant)
    .then(ready).expect(state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
  run disabledInterestIsNotToldTest = (state' = withChange(opened(1), 1, Read, enabledWait))
    .then(state' = withChange(state, 1, Read, disabledWait)).then(ready)
    .expect(state.told == [] and invariant)

  // fraktor-added: a refusal releases the slot before the next worker starts.
  run refusedEnableReleasesSlotTest = (state' = opened(1))
    .then(refuseEnable).expect(registrations(state) == 0 and invariant)
    .then(state' = withStarted(state, true)).expect(state.places == 1 and invariant)

  // fraktor-added: losing one interest closes the channel and cancels the other interest too.
  run refusedDisableClosesChannelTest = (state' = withChange(opened(1), 1, Read, enabledWait))
    .then(state' = withChange(state, 1, Write, enabledWait))
    .then(refuseDisable).expect(registrations(state) == 0 and invariant)
    .then(staleReady).expect(state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-278
  run closedChannelRunsThunkOnceTest = (state' = opened(1))
    .then(cancel).expect(channelOf(state, 1).andThen == Waiting and invariant)
    .then(closed).expect(channelOf(state, 1).andThen == Ran and invariant)
    .then(staleReady).expect(state.told == [] and invariant)

  // fraktor-added: the place of a closed channel is used again.
  run placeIsReusedTest = (state' = opened(1))
    .then(cancel).then(closed).then(state' = withStarted(state, true))
    .expect(state.places == 1 and workers(state) == Set(1, 2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-239
  run stopClosesEverythingTest = (state' = opened(3))
    .then(cancel).then(stopHandler)
    .expect(registrations(state) == 0 and WORKERS.exists(w => channelOf(state, w).andThen == Ran) and invariant)

  // fraktor-added: the negative control breaks no invariant here, and the replay shows the readiness.
  run mutantIgnoreDisableTest = (state' = withChange(opened(1), 1, Read, enabledWait))
    .then(state' = withChange(state, 1, Read, disabledWait)).then(mutantIgnoreDisable)
    .expect(state.told == [{ worker: 1, interest: Read }])

  // fraktor-added: the negative control breaks the invariant.
  run mutantTellTwiceTest = (state' = withChange(opened(1), 1, Read, enabledWait))
    .then(mutantTellTwice).expect(not(toldOncePerEnable))

  // fraktor-added: the negative control breaks the capacity as soon as the ended worker counts no more.
  run mutantKeepPlaceTest = (state' = withStarted(created(Limited(1), 0), true))
    .then(mutantKeepPlace).then(command).expect(state.refusals == 1)

  // fraktor-added: the replay detects the slot that remains occupied after the failure.
  run mutantWaitForClosedTest = (state' = opened(1))
    .then(mutantWaitForClosed).expect(registrations(state) == 1 and workers(state) == Set())

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopLeavesChannelTest = (state' = opened(1))
    .then(mutantStopLeavesChannel).expect(not(stoppedKeepsNothing))
}
