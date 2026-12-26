// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Each input before Drain is one delivery turn, except TellChild, StopChild
// and StopUser, which are calls from outside the actors, and a Kill to a
// guardian that is down already. A `/` that fails is stopped in the same turn
// (ActorRefProvider.scala:485-488), and it stops its children and suspends its
// mailbox until they have ended (dungeon/FaultHandling.scala:187-203). So such
// a Kill gets no turn. It waits in the mailbox and goes to the dead letters
// when the guardian has ended (Mailbox.scala:354-368). The child is a
// top-level actor that is already running. Drain abstracts the remaining
// shutdown. A down guardian can still receive an envelope while the system's
// delivery boundary is open. A `/` that has failed stops everybody, but the
// system does not terminate then (ActorRefProvider.scala:462, :482-491).
module guardian_delivery {
  // What happens at a step, for the replay (`mbt::actionTaken` as a sum type).
  type Input =
    // The system runs. If `/user` is hooked, its strategy looks at each child
    // that has ended, and the child has failed and been resumed before.
    | Ready({ hooked: bool })
    | KillUserDirect
    | PoisonUserSelected
    | KillRootSelected
    | KillSystemSelected
    | KillRootDirect
    | TellChild
    | StopUser
    | StopChild
    | RunChild
    | Drain

  type State = {
    remaining: List[Input],
    input: Input,
    userStopping: bool,
    rootDown: bool,
    systemDown: bool,
    childStopped: bool,
    systemTerminated: bool,
    childQueue: List[str],
    childTerminate: bool,
    stopChildQueued: bool,
    childLetters: List[str],
    pendingHookSenders: List[str],
    hookSenders: List[str],
    // What `/` logs once it has its turn.
    pendingErrors: List[(str, str, str)],
    errors: List[(str, str, str)],
    // What the mailbox of the failed `/` holds until its children have ended.
    heldRootKills: List[(str, str)],
    rootKillLetters: List[(str, str)],
  }

  pure val rootFailure = ("ActorKilledException", "LocalActorRefProvider", "guardian Actor[fraktor://Stop/] failed, shutting down!")
  // `/` logs the failure of `/user` or `/system`, and its strategy logs the
  // cause (ActorRefProvider.scala:525-529, FaultHandling.scala:381-383). The
  // failed guardian only sends `/` a system message (dungeon/FaultHandling.scala:230-233),
  // so both come in a later turn, the one of `/` (ActorCell.scala:530).
  pure def failureOf(guardian: str): List[(str, str, str)] = [
    ("ActorKilledException", "LocalActorRefProvider", "guardian failed, shutting down system"),
    ("ActorKilledException", guardian, "Kill"),
  ]
  pure val userFailure = failureOf("fraktor://Stop/user")
  pure val systemFailure = failureOf("fraktor://Stop/system")

  var state: State

  action start(hooked: bool, inputs: List[Input]): bool = state' = {
    remaining: inputs, input: Ready({ hooked: hooked }),
    userStopping: false, rootDown: false, systemDown: false,
    childStopped: false, systemTerminated: false,
    childQueue: [], childTerminate: false, stopChildQueued: false, childLetters: [],
    pendingHookSenders: [], hookSenders: [], pendingErrors: [], errors: [],
    heldRootKills: [], rootKillLetters: [],
  }

  action initDirect = start(true, [KillUserDirect, Drain])
  action initOverlap = start(false, [PoisonUserSelected, KillRootSelected, KillSystemSelected, Drain])
  action initRepeat = start(false, [KillRootSelected, KillRootDirect, Drain])
  action initUserStop = start(false, [StopUser, Drain])
  action initTopLevelStop = start(false, [TellChild, StopChild, RunChild, Drain])
  action init = any { initDirect, initOverlap, initRepeat, initUserStop, initTopLevelStop }

  pure def receiveRoot(s: State, sender: str): State =
    if (s.rootDown) { ...s, heldRootKills: s.heldRootKills.append((sender, "root")) }
    else { ...s, rootDown: true, systemDown: true, userStopping: true, errors: s.errors.append(rootFailure) }

  pure def receiveSystem(s: State): State =
    if (s.systemDown) s
    else { ...s, systemDown: true, userStopping: true, pendingErrors: s.pendingErrors.concat(systemFailure) }

  action take(input: Input, update: (State) => State): bool = all {
    state.remaining.length() > 0,
    state.remaining[0] == input,
    state' = { ...update(state), input: input, remaining: state.remaining.tail() },
  }

  pure def receiveUser(s: State): State =
    { ...s, userStopping: true, pendingHookSenders: ["deadLetters"], pendingErrors: s.pendingErrors.concat(userFailure) }

  action killUserDirect = take(KillUserDirect, receiveUser)
  action poisonUserSelected = take(PoisonUserSelected, s => { ...s, userStopping: true })
  action killRootSelected = take(KillRootSelected, s => receiveRoot(s, "deadLetters"))
  action killSystemSelected = take(KillSystemSelected, receiveSystem)
  action killRootDirect = take(KillRootDirect, s => receiveRoot(s, "a"))
  action tellChild = take(TellChild, s => { ...s, childQueue: s.childQueue.append("hello") })
  // ActorSystem.stop on /user: its parent is the root, so `case _` stops it
  // (ActorSystem.scala:970-978), and the system ends once /user has stopped
  // (ActorRefProvider.scala:620-627).
  action stopUser = take(StopUser, s => { ...s, userStopping: true })
  // ActorSystem.stop on a top-level actor sends /user an ordinary StopChild
  // (ActorSystem.scala:975), which /user handles with context.stop
  // (ActorRefProvider.scala:326-329) when drain reaches it.
  action stopChild = take(StopChild, s => { ...s, stopChildQueued: true })
  // One turn of the child. A Terminate, a system message, goes before its
  // queue (Mailbox.scala:265-266), and a stopped child's queue goes to dead
  // letters (Mailbox.scala:354-369).
  action runChild = take(RunChild, s =>
    if (s.childTerminate) {
      ...s, childTerminate: false, childStopped: true, childQueue: [], childLetters: s.childLetters.concat(s.childQueue),
    } else { ...s, childQueue: [] })
  action drain = take(Drain, s => {
    ...s,
    childStopped: s.childStopped or s.userStopping or s.stopChildQueued or s.childTerminate,
    systemTerminated: s.userStopping and not(s.rootDown),
    hookSenders: s.pendingHookSenders,
    pendingErrors: [],
    errors: s.errors.concat(s.pendingErrors),
    childQueue: [],
    childTerminate: false,
    stopChildQueued: false,
    childLetters: if (s.childTerminate) s.childLetters.concat(s.childQueue) else s.childLetters,
    heldRootKills: [],
    rootKillLetters: s.rootKillLetters.concat(s.heldRootKills),
  })

  action step = any {
    killUserDirect, poisonUserSelected, killRootSelected, killSystemSelected, killRootDirect,
    tellChild, stopUser, stopChild, runChild, drain,
  }

  // The broken steps of the negative controls. Each is a step with one change.
  //
  // `/user` stays after a Kill, and after ActorSystem.stop.
  action killUserInVain = take(KillUserDirect, s => { ...receiveUser(s), userStopping: false })
  action stopUserInVain = take(StopUser, s => s)
  // The failed root leaves `/system` up, so a Kill to that is a failure of its
  // own, and it drops a second Kill.
  action killRootAlone = take(KillRootSelected, s => { ...receiveRoot(s, "deadLetters"), systemDown: false })
  action dropKillOfRoot = take(KillRootDirect, s => s)
  // ActorSystem.stop sends a top-level actor its Terminate past `/user`.
  action stopChildPastUser = take(StopChild, s => { ...s, childTerminate: true })

  val invariant = all {
    state.rootDown implies state.systemDown,
    state.rootKillLetters.length() > 0 implies state.rootDown,
    // `/` ends after its children, and its mailbox is emptied after that.
    state.rootKillLetters.length() > 0 implies state.childStopped,
    state.systemTerminated implies state.childStopped,
    state.rootDown implies not(state.systemTerminated),
    state.systemTerminated implies state.remaining.length() == 0,
    // Every input list stops the child, so it has stopped once all are taken.
    state.remaining.length() == 0 implies state.childStopped,
    // A message the child holds when the system stops it is not lost.
    state.childLetters == [],
  }

  run directUserTest = initDirect.then(killUserDirect).then(drain)
    .expect(state.childStopped and state.hookSenders == ["deadLetters"] and state.errors == userFailure and invariant)
  run overlappingStopTest = initOverlap.then(poisonUserSelected).then(killRootSelected)
    .then(killSystemSelected).then(drain)
    .expect(state.childStopped and not(state.systemTerminated) and state.errors == [rootFailure] and invariant)
  run downRootTest = initRepeat.then(killRootSelected).then(killRootDirect).then(drain)
    .expect(state.childStopped and not(state.systemTerminated) and state.errors == [rootFailure])
    .expect(state.rootKillLetters == [("a", "root")] and invariant)
  run userStopTest = initUserStop.then(stopUser).then(drain)
    .expect(state.systemTerminated and state.errors == [] and invariant)
  run topLevelStopTest = initTopLevelStop.then(tellChild).then(stopChild).then(runChild).then(drain)
    .expect(state.childStopped and not(state.systemTerminated) and state.errors == [] and invariant)

  run bugKillUserInVainTest = initDirect.then(killUserInVain).then(drain)
  run bugStopUserInVainTest = initUserStop.then(stopUserInVain).then(drain)
  run bugKillRootAloneTest = initOverlap.then(poisonUserSelected).then(killRootAlone).then(killSystemSelected).then(drain)
  run bugDropKillOfRootTest = initRepeat.then(killRootSelected).then(dropKillOfRoot).then(drain)
  run bugStopChildPastUserTest = initTopLevelStop.then(tellChild).then(stopChildPastUser).then(runChild).then(drain)
}
