// Receive timeout of one actor cell (issue #200).
//
// The model of the design docs/design/issue-200-receive-timeout.md,
// section 7, after Pekko v2.0.0's `dungeon.ReceiveTimeout` and the order
// `ActorCell.invoke` calls it in: before a message that influences the
// timeout is handled, the task is cancelled; after any message, the
// timeout is checked again, rescheduling when the message influences it
// or the handler changed the setting, and scheduling anyway when no task
// is set. A firing task leaves the cell in the fired state and puts one
// `ReceiveTimeout` in the mailbox; once there it is an ordinary message
// and stays there until it is handled or the actor stops, whatever the
// setting has become (I1). The invariants are safety properties: they
// check that no enqueued `ReceiveTimeout` is lost, not that one is
// eventually delivered, since `step` may keep handling other messages
// forever. Eventual delivery is checked by the tests, against the
// reference model (design section 6, P3).
//
// The wheel phase is modelled in executor_timer_deadline.qnt.
// Time is not modelled here: `deadlineComes` is the scheduled deadline being
// reached. `Finite` represents a positive duration. Two startup actions
// cover the zero-delay cases in #312 and end when the mailbox is idle.
// A message other than `ReceiveTimeout` is handled in one action; the handled
// `ReceiveTimeout` messages are a separate action, so other messages can
// be handled while one waits in the mailbox. A handler that changes the
// setting is `setTimeout`; whether the message influences the timeout
// does not change the result then, because a changed setting is checked
// with `reschedule = true` either way.
//
// A child's stop reaches the parent as the system message
// `DeathWatchNotification` (`ActorCell.systemInvoke`, line 531), and the
// parent's `SupervisorStrategy.handleChildTerminated` runs there, outside
// `invoke` (`FaultHandling.handleChildTerminated`, lines 327-351). The hook
// may set the timeout, which only changes the setting and the version
// (`setReceiveTimeout`); nothing cancels or checks the task until the next
// message (I5). The `ReceiveTimeout` is sent by `scheduleOnce` with
// `Actor.noSender` (`ReceiveTimeout.scala` line 76, `Scheduler.scala`
// lines 355-359), so its sender is none (I6).
//
// Pekko keeps `receiveTimeoutData` in the cell (`ReceiveTimeout.scala`
// line 34), so `invoke` reaches no shared table for an actor that never set
// a timeout. The executor of #2322 keeps the state in its table and records
// in the cell, as `armed`, that the actor set a timeout: the record is made
// by `setReceiveTimeout` wherever it runs (a handler, `preStart`, a
// child-terminated hook), survives a restart, and is never cleared while
// the actor lives. A message of an actor that is not armed is neither
// cancelled nor checked (I7). A handler that sets the timeout for the
// first time finds the actor armed after it ran, though not before: the
// check after the handler then compares the version against the 0 of an
// actor without state, so the change reschedules even for a
// `NotInfluenceReceiveTimeout` message (I3). The Rust-specific transitions:
// the record is made inside the handler, between the cancel and the check
// (in flight, a re-entry into the executor from the callback); a handler
// that panics leaves the record, which the restart keeps; a stopped actor
// drops its cell with the record.
module receive_timeout {
  type Setting = Undefined | Infinite | Finite
  type Task = Empty | Scheduled | Fired
  // The sender a firing puts on its `ReceiveTimeout`.
  type Sender = NoSender | SelfSender
  type StartupDelivery = StateTimeout | ReceiveTimeoutZero
  type PoisonPillSends = { before: int, after: int }
  type Action =
    Init | SetTimeout({ s: Setting }) | SetTimeoutNotInfluencing({ s: Setting })
    | ProcessInfluencing | ProcessNotInfluencing
    | DeadlineComes | ProcessReceiveTimeout | Stop | Restart
    | ChildTerminated({ change: bool, hookSetting: Setting })
    | PoisonPillAtZeroTimeout | FsmWithZeroTimeouts

  var setting: Setting
  var task: Task
  // `ReceiveTimeout` messages in the mailbox, delivered, and dropped
  // with the mailbox when the actor stopped.
  var queued: int
  var delivered: int
  var dropped: int
  // Firings, and positive-delay schedulings. A scheduling is the identity
  // of one deadline.
  var fires: int
  var epoch: int
  // Firings of the current deadline: back to 0 when a scheduling makes a
  // new one.
  var firesThisEpoch: int
  var alive: bool
  var restarts: int
  // The last action, and the task and epoch before it, so the I2
  // invariant can compare across one action.
  var lastAction: Action
  var prevTask: Task
  var prevEpoch: int
  // Whether a child-terminated hook changed the setting since the last
  // check: the task may then still be the one the old setting scheduled.
  var settingUnchecked: bool
  // The senders of the `ReceiveTimeout` messages fired so far.
  var fireSenders: Set[Sender]
  var startupDeliveries: List[StartupDelivery]
  var poisonPillSends: PoisonPillSends
  // Whether the cell records that the actor set a timeout.
  var armed: bool

  // `checkReceiveTimeout(reschedule)`: the task after the check, and how
  // many schedulings it made.
  pure def checked(s: Setting, t: Task, reschedule: bool): (Task, int) =
    match s {
      | Finite => if (reschedule or t == Empty) (Scheduled, 1) else (t, 0)
      | Undefined => (Empty, 0)
      | Infinite => (Empty, 0)
    }

  // `checkReceiveTimeoutIfNeeded` after a message that left the setting
  // alone, gated on the cell's record: an actor that is not armed has no
  // state, so nothing is cancelled or checked.
  pure def gatedCheck(on: bool, s: Setting, t: Task, reschedule: bool): (Task, int) =
    if (on) checked(s, if (reschedule) Empty else t, reschedule) else (t, 0)

  action init = all {
    setting' = Undefined,
    task' = Empty,
    queued' = 0,
    delivered' = 0,
    dropped' = 0,
    fires' = 0,
    epoch' = 0,
    firesThisEpoch' = 0,
    alive' = true,
    restarts' = 0,
    lastAction' = Init,
    prevTask' = Empty,
    prevEpoch' = 0,
    settingUnchecked' = false,
    fireSenders' = Set(),
    startupDeliveries' = List(),
    poisonPillSends' = { before: 0, after: 0 },
    armed' = false,
  }

  action remember(actionTaken: Action): bool = all {
    lastAction' = actionTaken,
    prevTask' = task,
    prevEpoch' = epoch,
  }

  // Every action but a firing and a child-terminated hook checks the
  // setting, and none of them fires.
  action checkedAndRemember(actionTaken: Action): bool = all {
    settingUnchecked' = false,
    fireSenders' = fireSenders,
    startupDeliveries' = startupDeliveries,
    poisonPillSends' = poisonPillSends,
    remember(actionTaken),
  }

  // A handler sets the timeout to `s`: the version changes, so the check
  // after the message reschedules a finite setting and cancels any other.
  action setTimeout(s: Setting): bool = setTimeoutIn(s, true, SetTimeout({ s: s }))

  // A `NotInfluenceReceiveTimeout` handler sets the timeout to `s`: nothing
  // is cancelled before, and the changed version makes the check after
  // reschedule.
  action setTimeoutNotInfluencing(s: Setting): bool =
    setTimeoutIn(s, false, SetTimeoutNotInfluencing({ s: s }))

  // A handler of a message that `influences` the timeout or not sets it to
  // `s`. The record is read before the handler for the cancel and after it
  // for the check; a version that changed reschedules either way.
  action setTimeoutIn(s: Setting, influences: bool, actionTaken: Action): bool = {
    val cancelled = if (armed and influences) Empty else task
    val after = checked(s, cancelled, true)
    all {
      alive,
      setting' = s,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      armed' = true,
      checkedAndRemember(actionTaken),
    }
  }

  // A message that influences the timeout and leaves the setting alone:
  // cancel before, then `checkReceiveTimeout(reschedule = true)`.
  action processInfluencing: bool = {
    val after = gatedCheck(armed, setting, task, true)
    all {
      armed' = armed,
      alive,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessInfluencing),
    }
  }

  // A `NotInfluenceReceiveTimeout` message that leaves the setting alone:
  // nothing is cancelled, and the check schedules only when no task is set.
  action processNotInfluencing: bool = {
    val after = gatedCheck(armed, setting, task, false)
    all {
      armed' = armed,
      alive,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessNotInfluencing),
    }
  }

  // The scheduled deadline is reached: the task fires once, and its
  // `ReceiveTimeout` goes into the mailbox.
  action deadlineComes: bool = fireWith(NoSender)

  action fireWith(sender: Sender): bool = all {
    alive,
    task == Scheduled,
    task' = Fired,
    queued' = queued + 1,
    fires' = fires + 1,
    firesThisEpoch' = firesThisEpoch + 1,
    setting' = setting, epoch' = epoch,
    delivered' = delivered, dropped' = dropped, alive' = alive, restarts' = restarts,
    settingUnchecked' = settingUnchecked,
    fireSenders' = fireSenders.union(Set(sender)),
    startupDeliveries' = startupDeliveries,
    poisonPillSends' = poisonPillSends,
    armed' = armed,
    remember(DeadlineComes),
  }

  // A child's stop runs the parent's child-terminated hook, which may set
  // the timeout to `s` or leave it (`change = false`). The task, the
  // deadline, and the mailbox are untouched.
  action childTerminated(change: bool, s: Setting): bool = {
    val newSetting = if (change) s else setting
    all {
      alive,
      setting' = newSetting,
      settingUnchecked' = (settingUnchecked or newSetting != setting),
      armed' = (armed or change),
      task' = task, epoch' = epoch, firesThisEpoch' = firesThisEpoch,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      fireSenders' = fireSenders,
      startupDeliveries' = startupDeliveries,
      poisonPillSends' = poisonPillSends,
      remember(ChildTerminated({ change: change, hookSetting: s })),
    }
  }

  // A `ReceiveTimeout` in the mailbox is handled: it is delivered as an
  // ordinary message that influences the timeout.
  action processReceiveTimeout: bool = {
    val after = gatedCheck(armed, setting, task, true)
    all {
      armed' = armed,
      alive,
      queued > 0,
      queued' = queued - 1,
      delivered' = delivered + 1,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting, dropped' = dropped, fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessReceiveTimeout),
    }
  }

  // `terminate`: `cancelReceiveTimeout()` and `cancelReceiveTimeoutTask()`.
  // The mailbox, with any `ReceiveTimeout` in it, goes to dead letters.
  action stop: bool = all {
    alive,
    alive' = false,
    setting' = Undefined,
    task' = Empty,
    queued' = 0,
    dropped' = dropped + queued,
    delivered' = delivered, fires' = fires, epoch' = epoch, firesThisEpoch' = firesThisEpoch,
    restarts' = restarts,
    armed' = false,
    checkedAndRemember(Stop),
  }

  // PoisonPill is already queued when preStart sets the timeout to zero.
  // Create sends the first timeout after preStart. The check after PoisonPill
  // sends the second before Terminate closes the mailbox. Zero-delay sends
  // cannot be cancelled (ActorCell.scala:568-595, 671-673 and
  // LightArrayRevolverScheduler.scala:223-227).
  action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(1, 1)

  action stopAfterZeroTimeouts(before: int, after: int): bool = all {
    lastAction == Init,
    alive' = false,
    setting' = Undefined,
    task' = Empty,
    queued' = 0,
    delivered' = 0,
    dropped' = before + after,
    fires' = before + after,
    epoch' = 0,
    firesThisEpoch' = 0,
    restarts' = 0,
    settingUnchecked' = false,
    fireSenders' = Set(NoSender),
    startupDeliveries' = List(),
    poisonPillSends' = { before: before, after: after },
    armed' = false,
    remember(PoisonPillAtZeroTimeout),
  }

  // FSM.initialize sends the zero-delay state timeout marker before Create
  // checks the zero receive timeout (FSM.scala:700-702, 901-913). The handler
  // leaves the timed state and turns the receive timeout off on the first
  // delivery. A zero-delay message that was already sent is still delivered.
  action fsmWithZeroTimeouts: bool = deliverStartupTimeouts(List(StateTimeout, ReceiveTimeoutZero))

  action deliverStartupTimeouts(order: List[StartupDelivery]): bool = all {
    lastAction == Init,
    alive' = true,
    setting' = Undefined,
    task' = Empty,
    queued' = 0,
    delivered' = 1,
    dropped' = 0,
    fires' = 1,
    epoch' = 0,
    firesThisEpoch' = 0,
    restarts' = 0,
    settingUnchecked' = false,
    fireSenders' = Set(NoSender),
    startupDeliveries' = order,
    poisonPillSends' = poisonPillSends,
    armed' = true,
    remember(FsmWithZeroTimeouts),
  }

  // A failing message that influences the timeout, then the restart:
  // the failed message is checked as usual, and `finishRecreate` runs
  // `checkReceiveTimeout(reschedule = true)`. The setting survives the
  // restart, and so does the mailbox.
  action restart: bool = restartKeeping(armed)

  action restartKeeping(record: bool): bool = {
    val failed = gatedCheck(armed, setting, task, true)
    val recreated = checked(setting, failed._1, true)
    all {
      alive,
      armed' = record,
      task' = recreated._1,
      epoch' = epoch + failed._2 + recreated._2,
      firesThisEpoch' = if (failed._2 + recreated._2 > 0) 0 else firesThisEpoch,
      restarts' = restarts + 1,
      setting' = setting,
      queued' = queued, delivered' = delivered, dropped' = dropped, fires' = fires, alive' = alive,
      checkedAndRemember(Restart),
    }
  }

  // Negative control for I1: the `ReceiveTimeout` is dropped on receipt
  // when the setting is no longer finite.
  action processReceiveTimeoutBugDiscards: bool = {
    val after = checked(setting, Empty, true)
    all {
      alive,
      queued > 0,
      queued' = queued - 1,
      delivered' = if (setting == Finite) delivered + 1 else delivered,
      armed' = armed,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting, dropped' = dropped, fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessReceiveTimeout),
    }
  }

  // Negative control for I4: firing does not clear the deadline.
  action deadlineComesBugKeeps: bool = all {
    alive,
    task == Scheduled,
    task' = Scheduled,
    queued' = queued + 1,
    fires' = fires + 1,
    firesThisEpoch' = firesThisEpoch + 1,
    setting' = setting, epoch' = epoch,
    delivered' = delivered, dropped' = dropped, alive' = alive, restarts' = restarts,
    settingUnchecked' = settingUnchecked,
    fireSenders' = fireSenders.union(Set(NoSender)),
    startupDeliveries' = startupDeliveries,
    poisonPillSends' = poisonPillSends,
    armed' = armed,
    remember(DeadlineComes),
  }

  // Negative control for I5, after the executor of #283
  // (`run_child_terminated_hook`): the hook is handled like a message
  // that influences the timeout, cancelled before and checked after, and
  // a setting that is not finite cancels the task at once.
  action childTerminatedBugChecks(change: bool, s: Setting): bool = {
    val newSetting = if (change) s else setting
    val after = checked(newSetting, Empty, true)
    all {
      alive,
      armed' = (armed or change),
      setting' = newSetting,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ChildTerminated({ change: change, hookSetting: s })),
    }
  }

  // Negative control for I6, after the executor of #283
  // (`fire_due_receive_timeouts`): the firing names the actor itself as
  // the sender.
  action deadlineComesBugSelfSender: bool = fireWith(SelfSender)

  // Negative control for I2: a message that does not influence the
  // timeout cancels and reschedules like one that does.
  action processNotInfluencingBugCancels: bool = {
    val after = checked(setting, Empty, true)
    all {
      alive,
      armed' = armed,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessNotInfluencing),
    }
  }

  // Negative control for I3, after #1803: setting a finite timeout
  // schedules nothing, so the timeout never fires.
  action setTimeoutBugSkips(s: Setting): bool = all {
    alive,
    armed' = true,
    setting' = s,
    task' = Empty,
    epoch' = epoch,
    firesThisEpoch' = firesThisEpoch,
    queued' = queued, delivered' = delivered, dropped' = dropped,
    fires' = fires, alive' = alive, restarts' = restarts,
    checkedAndRemember(SetTimeout({ s: s })),
  }

  // Negative control for I2, after #1802: a message that influences the
  // timeout is checked with `reschedule = false`, so it neither cancels
  // nor moves the deadline.
  action processInfluencingBugKeeps: bool = {
    val after = checked(setting, task, false)
    all {
      alive,
      armed' = armed,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      setting' = setting,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      checkedAndRemember(ProcessInfluencing),
    }
  }

  // Negative control for I3 under the record of #2322: the check after a
  // `NotInfluenceReceiveTimeout` handler does not compare the version, so
  // a setting the handler changed reschedules only when no task is set.
  action setTimeoutNotInfluencingBugIgnoresVersion(s: Setting): bool = {
    val after = checked(s, task, false)
    all {
      alive,
      setting' = s,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      armed' = true,
      checkedAndRemember(SetTimeoutNotInfluencing({ s: s })),
    }
  }

  // Negative control for I3 under the record of #2322: the record is read
  // only before the handler, so a handler that sets the timeout for the
  // first time is not checked after it.
  action setTimeoutBugGateBefore(s: Setting): bool = {
    val after = if (armed) checked(s, Empty, true) else (task, 0)
    all {
      alive,
      setting' = s,
      task' = after._1,
      epoch' = epoch + after._2,
      firesThisEpoch' = if (after._2 > 0) 0 else firesThisEpoch,
      queued' = queued, delivered' = delivered, dropped' = dropped,
      fires' = fires, alive' = alive, restarts' = restarts,
      armed' = true,
      checkedAndRemember(SetTimeout({ s: s })),
    }
  }

  // The startup actions each run a fresh actor through one scenario.
  action step = all {
    lastAction != FsmWithZeroTimeouts,
    any {
      nondet s = Set(Undefined, Infinite, Finite).oneOf()
      setTimeout(s),
      nondet quiet = Set(Undefined, Infinite, Finite).oneOf()
      setTimeoutNotInfluencing(quiet),
      processInfluencing,
      processNotInfluencing,
      deadlineComes,
      processReceiveTimeout,
      stop,
      restart,
      nondet change = Bool.oneOf()
      nondet hookSetting = Set(Undefined, Infinite, Finite).oneOf()
      childTerminated(change, hookSetting),
      poisonPillAtZeroTimeout,
      fsmWithZeroTimeouts,
    },
  }

  // I1: a deadline exists only under a finite setting, so a firing
  // enqueues a `ReceiveTimeout` only then; every enqueued one is either
  // delivered or still queued, and is lost only with the mailbox of a
  // stopped actor. This is conservation, not eventual delivery. A
  // child-terminated hook that turned the timeout off leaves the deadline
  // the finite setting scheduled until the next check (I5).
  val scheduledOnlyWhenFinite = task == Scheduled implies (setting == Finite or settingUnchecked)
  val firedAreDeliveredOrQueued = delivered + queued + dropped == fires
  val droppedOnlyWhenStopped = alive or queued == 0
  val liveActorDropsNothing = alive implies dropped == 0
  // I4: one firing per scheduling, so one `ReceiveTimeout` per firing.
  // Counted per deadline: a total `fires <= epoch` lets a deadline that
  // fired twice hide behind one that never fired.
  val oneMessagePerFiring = firesThisEpoch <= 1
  // I2: a message that does not influence the timeout and leaves the
  // setting alone does not move a deadline and does not rearm a fired
  // task, while the setting is finite. (A setting a child-terminated hook
  // turned off is cancelled by that message's check.)
  val notInfluencingKeepsDeadline =
    (lastAction == ProcessNotInfluencing and prevTask != Empty and setting == Finite)
      implies (task == prevTask and epoch == prevEpoch)
  // I2: a message that influences the timeout and leaves a finite
  // setting alone makes a new deadline (`checkReceiveTimeoutIfNeeded`
  // with `reschedule = true`, ReceiveTimeout.scala:50-78; "reschedule
  // timeout after regular receive", ReceiveTimeoutSpec.scala:122-142).
  val influencingReschedules =
    (lastAction == ProcessInfluencing and setting == Finite)
      implies (task == Scheduled and epoch == prevEpoch + 1)
  // I3: setting the timeout changes the version, so the check after the
  // handler makes a new deadline for a finite setting and cancels any
  // other (ReceiveTimeout.scala:39-78; "get timeout" and "be able to turn
  // on timeout in NotInfluenceReceiveTimeout message handler",
  // ReceiveTimeoutSpec.scala:90-103, 244-258).
  val setTimeoutMatchesTask = match lastAction {
    | SetTimeout(a) =>
      if (a.s == Finite) task == Scheduled and epoch == prevEpoch + 1 else task == Empty
    | SetTimeoutNotInfluencing(a) =>
      if (a.s == Finite) task == Scheduled and epoch == prevEpoch + 1 else task == Empty
    | _ => true
  }
  // I7: an actor the cell does not record as having set a timeout has no
  // setting and no task, so skipping its cancel and check changes nothing.
  val unarmedHasNoState = not(armed) implies (setting == Undefined and task == Empty and not(settingUnchecked))
  // A stopped actor has no deadline.
  val stoppedHasNoDeadline = alive or task == Empty
  // I5: a child's stop does not touch the parent's timeout: the hook
  // neither cancels, nor schedules, nor fires.
  val childTerminatedKeepsTask = match lastAction {
    | ChildTerminated(_) => task == prevTask and epoch == prevEpoch
    | _ => true
  }
  // I6: every `ReceiveTimeout` is sent without a sender.
  val receiveTimeoutHasNoSender = fireSenders.subseteq(Set(NoSender))
  val poisonPillDropsBothZeroTimeouts =
    lastAction == PoisonPillAtZeroTimeout implies
      (not(alive) and delivered == 0 and dropped == 2 and poisonPillSends == { before: 1, after: 1 })
  val fsmStartupStateTimeoutFirst =
    lastAction == FsmWithZeroTimeouts implies startupDeliveries == List(StateTimeout, ReceiveTimeoutZero)

  val invariant = scheduledOnlyWhenFinite
    and firedAreDeliveredOrQueued
    and droppedOnlyWhenStopped
    and liveActorDropsNothing
    and oneMessagePerFiring
    and notInfluencingKeepsDeadline
    and influencingReschedules
    and setTimeoutMatchesTask
    and stoppedHasNoDeadline
    and childTerminatedKeepsTask
    and receiveTimeoutHasNoSender
    and poisonPillDropsBothZeroTimeouts
    and fsmStartupStateTimeoutFirst
    and unarmedHasNoState

  run deadlineHasNoSenderTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .expect(task == Fired and fireSenders == Set(NoSender) and invariant)

  run childStopKeepsDeadlineTest =
    init
      .then(setTimeout(Finite))
      .then(childTerminated(false, Finite))
      .expect(task == Scheduled and epoch == 1 and invariant)

  run poisonPillAtZeroTimeoutTest =
    init
      .then(poisonPillAtZeroTimeout)
      .expect(invariant)

  run fsmWithZeroTimeoutsTest =
    init
      .then(fsmWithZeroTimeouts)
      .expect(invariant)

  // Pekko delivers a `ReceiveTimeout` that was enqueued before the timeout
  // was turned off.
  run firedIsDeliveredAfterTurnOffTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .then(setTimeout(Undefined))
      .expect(task == Empty and queued == 1)
      .then(processReceiveTimeout)
      .expect(delivered == 1 and task == Empty and invariant)

  // A message that does not influence the timeout does not rearm a fired
  // task, and the `ReceiveTimeout` then rearms it.
  run notInfluencingDoesNotRearmFiredTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .then(processNotInfluencing)
      .expect(task == Fired and invariant)
      .then(processReceiveTimeout)
      .expect(task == Scheduled and delivered == 1)

  // A setting changed while a `ReceiveTimeout` waits schedules a new
  // deadline; two `ReceiveTimeout` messages can then be delivered, as in
  // Pekko.
  run twoDeliveriesAreAllowedTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .expect(queued == 2 and invariant)
      .then(processReceiveTimeout)
      .then(processReceiveTimeout)
      .expect(delivered == 2 and invariant)

  // The setting survives a restart, and the timeout is scheduled again.
  run restartKeepsTheSettingTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .then(restart)
      .expect(setting == Finite and task == Scheduled and queued == 1 and invariant)

  // A stopped actor never fires.
  run stopCancelsTheTimeoutTest =
    init
      .then(setTimeout(Finite))
      .then(stop)
      .expect(task == Empty and invariant)
      .then(deadlineComes)
      .fail()

  // A hook that turns the timeout off leaves the deadline the old setting
  // scheduled; it fires, its `ReceiveTimeout` is delivered, and the check
  // after it cancels the timeout.
  run hookTurnOffKeepsDeadlineTest =
    init
      .then(setTimeout(Finite))
      .then(childTerminated(true, Undefined))
      .expect(task == Scheduled and setting == Undefined and invariant)

  run hookTurnOffStillFiresTest =
    hookTurnOffKeepsDeadlineTest
      .then(deadlineComes)
      .expect(queued == 1 and invariant)
      .then(processReceiveTimeout)
      .expect(delivered == 1 and task == Empty and invariant)

  // A hook that sets a finite timeout on an actor without one schedules
  // nothing; the next message does, even one that does not influence the
  // timeout, because no task is set.
  run hookSetIsScheduledByTheNextMessageTest =
    init
      .then(childTerminated(true, Finite))
      .expect(task == Empty and invariant)
      .then(deadlineComes)
      .fail()

  run hookSetIsScheduledByANotInfluencingMessageTest =
    init
      .then(childTerminated(true, Finite))
      .then(processNotInfluencing)
      .expect(task == Scheduled and invariant)

  // A hook that turns the timeout off, then a message that does not
  // influence it: the check cancels the old deadline.
  run hookTurnOffIsCancelledByANotInfluencingMessageTest =
    init
      .then(setTimeout(Finite))
      .then(childTerminated(true, Infinite))
      .then(processNotInfluencing)
      .expect(task == Empty and invariant)

  // Negative control for I5: the executor of #283 reschedules on a hook
  // that leaves the setting alone, so the child's stop moves the deadline.
  run bugHookReschedulesTest =
    init
      .then(setTimeout(Finite))
      .then(childTerminatedBugChecks(false, Finite))
      .expect(task == Scheduled and not(childTerminatedKeepsTask))

  // Negative control for I5: the executor of #283 cancels at once a
  // deadline that a hook turned off, so it never fires.
  run bugHookCancelsTest =
    init
      .then(setTimeout(Finite))
      .then(childTerminatedBugChecks(true, Undefined))
      .expect(task == Empty and not(childTerminatedKeepsTask))

  // Negative control for I6: the executor of #283 sends the
  // `ReceiveTimeout` from the actor itself.
  run bugSelfSenderTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComesBugSelfSender)
      .expect(not(receiveTimeoutHasNoSender))

  // Before #331, the check after PoisonPill replaced the pending startup
  // deadline in the same slot, so only one timeout reached dead letters.
  run bugPoisonPillDropsOneTimeoutTest =
    init
      .then(stopAfterZeroTimeouts(0, 1))
      .expect(not(poisonPillDropsBothZeroTimeouts))

  run bugBothTimeoutsAreSentBeforePoisonPillTest =
    init
      .then(stopAfterZeroTimeouts(2, 0))
      .expect(not(poisonPillDropsBothZeroTimeouts))

  // With immediate receive timeouts and a deferred zero-delay state timer,
  // the receive timeout left the timed state before the marker was handled.
  run bugFsmLosesStateTimeoutTest =
    init
      .then(deliverStartupTimeouts(List(ReceiveTimeoutZero)))
      .expect(not(fsmStartupStateTimeoutFirst))

  // Negative control for I1.
  run bugDiscardsOnReceiptTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComes)
      .then(setTimeout(Undefined))
      .then(processReceiveTimeoutBugDiscards)
      .expect(not(firedAreDeliveredOrQueued))

  // Negative control for I4.
  run bugKeepsTheDeadlineOnFireTest =
    init
      .then(setTimeout(Finite))
      .then(deadlineComesBugKeeps)
      .then(deadlineComesBugKeeps)
      .expect(not(oneMessagePerFiring))

  // Negative control for I4: the deadline is rescheduled once without
  // firing, then the current one fires twice. Firings and schedulings
  // are both 2, so only the count per deadline catches it.
  run bugFiresTheCurrentDeadlineTwiceTest =
    init
      .then(setTimeout(Finite))
      .then(setTimeout(Finite))
      .then(deadlineComesBugKeeps)
      .then(deadlineComesBugKeeps)
      .expect(fires == epoch and not(oneMessagePerFiring))

  // Setting a finite timeout schedules it, and turning it off cancels it.
  run setTimeoutMatchesTheSettingTest =
    init
      .then(setTimeout(Finite))
      .expect(task == Scheduled and epoch == 1 and invariant)
      .then(setTimeout(Infinite))
      .expect(task == Empty and invariant)

  // A message that influences the timeout moves the deadline.
  run influencingReschedulesTest =
    init
      .then(setTimeout(Finite))
      .then(processInfluencing)
      .expect(task == Scheduled and epoch == 2 and invariant)

  // Negative control for I2 (#1802).
  run bugInfluencingKeepsTheDeadlineTest =
    init
      .then(setTimeout(Finite))
      .then(processInfluencingBugKeeps)
      .expect(task == Scheduled and epoch == 1 and not(influencingReschedules) and not(invariant))

  // Negative control for I3 (#1803).
  run bugSetTimeoutSkipsSchedulingTest =
    init
      .then(setTimeoutBugSkips(Finite))
      .expect(task == Empty and not(setTimeoutMatchesTask) and not(invariant))

  // A `NotInfluenceReceiveTimeout` handler that sets the timeout moves the
  // deadline ("be able to turn on timeout in NotInfluenceReceiveTimeout
  // message handler", ReceiveTimeoutSpec.scala:244-258).
  run notInfluencingSetReschedulesTest =
    init
      .then(setTimeout(Finite))
      .then(setTimeoutNotInfluencing(Finite))
      .expect(task == Scheduled and epoch == 2 and invariant)

  // The first setting, made by a `NotInfluenceReceiveTimeout` handler,
  // arms the cell and is scheduled by the check after it.
  run firstSetInNotInfluencingTest =
    init
      .then(setTimeoutNotInfluencing(Finite))
      .expect(armed and task == Scheduled and epoch == 1 and invariant)

  // The record survives a restart, so the next message reschedules.
  run restartKeepsTheRecordTest =
    init
      .then(setTimeout(Finite))
      .then(restart)
      .expect(armed and invariant)
      .then(processInfluencing)
      .expect(task == Scheduled and epoch == 4 and invariant)

  // Negative control for I3 (#2322): no version comparison.
  run bugIgnoresTheVersionTest =
    init
      .then(setTimeout(Finite))
      .then(setTimeoutNotInfluencingBugIgnoresVersion(Finite))
      .expect(task == Scheduled and epoch == 1 and not(setTimeoutMatchesTask))

  // Negative control for I3 (#2322): the record is read only before.
  run bugGateBeforeTest =
    init
      .then(setTimeoutBugGateBefore(Finite))
      .expect(armed and task == Empty and not(setTimeoutMatchesTask))

  // Negative control for I7 (#2322): the restart drops the record.
  run bugRestartForgetsTheRecordTest =
    init
      .then(setTimeout(Finite))
      .then(restartKeeping(false))
      .expect(not(unarmedHasNoState))

  // Negative control for I2.
  run bugNotInfluencingCancelsTest =
    init
      .then(setTimeout(Finite))
      .then(processNotInfluencingBugCancels)
      .expect(not(notInfluencingKeepsDeadline))
}
