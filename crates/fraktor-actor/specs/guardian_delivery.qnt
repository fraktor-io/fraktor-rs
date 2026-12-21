// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Each input before drain is one delivery turn, except tell_child, stop_child
// and stop_user, which are calls from outside the actors. The child is a
// top-level actor that is already running (and has resumed from a failure in
// the direct /user case). Drain abstracts the remaining shutdown. A down
// guardian can still receive an envelope while the system's delivery boundary
// is open.
module guardian_delivery {
  type State = {
    remaining: List[str],
    input: str,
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
    errors: List[(str, str, str)],
    rootKillLetters: List[(str, str)],
  }

  pure val rootFailure = ("ActorKilledException", "LocalActorRefProvider", "guardian Actor[fraktor://Stop/] failed, shutting down!")
  pure val systemFailure = [
    ("ActorKilledException", "LocalActorRefProvider", "guardian failed, shutting down system"),
    ("ActorKilledException", "fraktor://Stop/system", "Kill"),
  ]

  var state: State

  action start(inputs: List[str]): bool = state' = {
    remaining: inputs, input: "ready",
    userStopping: false, rootDown: false, systemDown: false,
    childStopped: false, systemTerminated: false,
    childQueue: [], childTerminate: false, stopChildQueued: false, childLetters: [],
    pendingHookSenders: [], hookSenders: [], errors: [], rootKillLetters: [],
  }

  action initDirect = start(["kill_user_direct", "drain"])
  action initOverlap = start(["poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"])
  action initRepeat = start(["kill_root_selected", "kill_root_direct", "drain"])
  action initUserStop = start(["stop_user", "drain"])
  action initTopLevelStop = start(["tell_child", "stop_child", "run_child", "drain"])
  action init = any { initDirect, initOverlap, initRepeat, initUserStop, initTopLevelStop }

  pure def receiveRoot(s: State, sender: str): State =
    if (s.rootDown) { ...s, rootKillLetters: s.rootKillLetters.append((sender, "root")) }
    else { ...s, rootDown: true, systemDown: true, userStopping: true, errors: s.errors.append(rootFailure) }

  pure def receiveSystem(s: State): State =
    if (s.systemDown) s
    else { ...s, systemDown: true, userStopping: true, errors: s.errors.concat(systemFailure) }

  action take(input: str, update: (State) => State): bool = all {
    state.remaining.length() > 0,
    state.remaining[0] == input,
    state' = { ...update(state), input: input, remaining: state.remaining.tail() },
  }

  action killUserDirect = take("kill_user_direct", s => { ...s, userStopping: true, pendingHookSenders: ["deadLetters"] })
  action poisonUserSelected = take("poison_user_selected", s => { ...s, userStopping: true })
  action killRootSelected = take("kill_root_selected", s => receiveRoot(s, "deadLetters"))
  action killSystemSelected = take("kill_system_selected", receiveSystem)
  action killRootDirect = take("kill_root_direct", s => receiveRoot(s, "a"))
  action tellChild = take("tell_child", s => { ...s, childQueue: s.childQueue.append("hello") })
  // ActorSystem.stop on /user: its parent is the root, so `case _` stops it
  // (ActorSystem.scala:970-978), and the system ends once /user has stopped
  // (ActorRefProvider.scala:620-627).
  action stopUser = take("stop_user", s => { ...s, userStopping: true })
  // ActorSystem.stop on a top-level actor sends /user an ordinary StopChild
  // (ActorSystem.scala:975), which /user handles with context.stop
  // (ActorRefProvider.scala:326-329) when drain reaches it.
  action stopChild = take("stop_child", s => { ...s, stopChildQueued: true })
  // One turn of the child. A Terminate, a system message, goes before its
  // queue (Mailbox.scala:265-266), and a stopped child's queue goes to dead
  // letters (Mailbox.scala:354-369).
  action runChild = take("run_child", s =>
    if (s.childTerminate) {
      ...s, childTerminate: false, childStopped: true, childQueue: [], childLetters: s.childLetters.concat(s.childQueue),
    } else { ...s, childQueue: [] })
  action drain = take("drain", s => {
    ...s,
    childStopped: s.childStopped or s.userStopping or s.stopChildQueued or s.childTerminate,
    systemTerminated: s.userStopping,
    hookSenders: s.pendingHookSenders,
    childQueue: [],
    childTerminate: false,
    stopChildQueued: false,
    childLetters: if (s.childTerminate) s.childLetters.concat(s.childQueue) else s.childLetters,
  })

  action step = any {
    killUserDirect, poisonUserSelected, killRootSelected, killSystemSelected, killRootDirect,
    tellChild, stopUser, stopChild, runChild, drain,
  }

  val invariant = all {
    state.rootDown implies state.systemDown,
    state.rootKillLetters.length() > 0 implies state.rootDown,
    state.systemTerminated implies state.childStopped,
    state.systemTerminated implies state.remaining.length() == 0,
    // Every input list stops the child, so it has stopped once all are taken.
    state.remaining.length() == 0 implies state.childStopped,
    // A message the child holds when the system stops it is not lost.
    state.childLetters == [],
  }

  run directUserTest = initDirect.then(killUserDirect).then(drain)
    .expect(state.childStopped and state.hookSenders == ["deadLetters"] and invariant)
  run overlappingStopTest = initOverlap.then(poisonUserSelected).then(killRootSelected)
    .then(killSystemSelected).then(drain)
    .expect(state.systemTerminated and state.errors == [rootFailure] and invariant)
  run downRootTest = initRepeat.then(killRootSelected).then(killRootDirect).then(drain)
    .expect(state.systemTerminated and state.errors == [rootFailure] and state.rootKillLetters == [("a", "root")] and invariant)
  run userStopTest = initUserStop.then(stopUser).then(drain)
    .expect(state.systemTerminated and state.errors == [] and invariant)
  run topLevelStopTest = initTopLevelStop.then(tellChild).then(stopChild).then(runChild).then(drain)
    .expect(state.childStopped and not(state.systemTerminated) and state.errors == [] and invariant)
}
