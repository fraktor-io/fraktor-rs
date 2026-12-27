// spec-kind: impl
// Pekko v2.0.0: ActorCell.systemInvoke puts the stash back in front of the
// rest when the cell walks down its state (ActorCell.scala:548), which a
// Resume does only when it takes the suspend count to zero
// (Mailbox.resume, calculateState). Once the
// cell has terminated, every message still to be replayed goes to
// deadLetters (ActorCell.scala:506-513, 550), with deadLetters as both
// sender and recipient. DeadLetterActorRef publishes a Terminate, a
// DeadLetterSuppression, as SuppressedDeadLetter and anything else as
// DeadLetter (ActorRef.scala:688-696, 705-713). The stash left when
// Terminate closes the cell is dropped with it (clearFieldsForTermination,
// ActorCell.scala:741-744).
// Terminate and DeathWatchNotification are never stashed
// (SystemMessage.scala:215-284), so no send reaches a replay that terminates
// with a tail; `setAside` fills the stash by hand, as the kernel's test does.
// One actor without children, suspended up to twice from outside, with up to
// three messages set aside. Each action is observed once the executor is idle.
module system_replay_tail {
  import system_message_types.* from "./mailbox_scheduling_impl"

  type Mode = Normal | DropTail
  // Every letter of the tail has deadLetters as its sender and recipient.
  type Letter = { kind: SysMsg, suppressed: bool, viaDeadLetters: bool }
  type Observation = { letters: List[Letter], terminated: bool }
  type State = {
    mode: Mode,
    suspends: int,
    stash: List[SysMsg],
    tail: List[SysMsg],
    observed: Observation,
  }
  var s: State

  pure val MaxSetAside = 3
  pure val MaxSuspends = 2

  action initWith(mode: Mode): bool = s' = {
    mode: mode, suspends: 0, stash: List(), tail: List(),
    observed: { letters: List(), terminated: false },
  }

  action init = initWith(Normal)
  action initDropTail = initWith(DropTail)

  action suspend = all {
    not(s.observed.terminated), s.suspends < MaxSuspends,
    s' = { ...s, suspends: s.suspends + 1 },
  }

  action setAside(kind: SysMsg): bool = all {
    not(s.observed.terminated), s.suspends > 0, s.stash.length() < MaxSetAside,
    s' = { ...s, stash: s.stash.append(kind) },
  }

  pure def letterOf(kind: SysMsg): Letter = { kind: kind, suppressed: kind == Terminate, viaDeadLetters: true }

  pure def route(st: State, kind: SysMsg): State = {
    val routed = { ...st, tail: st.tail.append(kind) }
    if (st.mode == DropTail) routed
    else { ...routed, observed: { ...st.observed, letters: st.observed.letters.append(letterOf(kind)) } }
  }

  pure def terminate(st: State): State =
    { ...st, stash: List(), observed: { ...st.observed, terminated: true } }

  pure def invoke(st: State, kind: SysMsg): State =
    if (st.observed.terminated) route(st, kind)
    else match kind {
      | Terminate => terminate(st)
      // The stash is empty during a replay, so this Resume has nothing to put back.
      | Resume => { ...st, suspends: if (st.suspends > 0) st.suspends - 1 else 0 }
      | Suspend => { ...st, suspends: st.suspends + 1 }
      // `step` sets none of these aside, and none of them changes the count.
      | Create => st
      | Recreate => st
      | Supervise => st
      | Watch => st
      | Unwatch => st
      | Failed => st
      | DeathWatchNotification => st
    }

  // A Resume that takes the count to zero walks the cell down, and the stash
  // replays after it. A suspended cell sets aside only Failed, so nothing the
  // replay meets goes back to the stash.
  pure def resumed(st: State): State =
    if (st.suspends == 1) st.stash.foldl({ ...st, suspends: 0, stash: List() }, (acc, kind) => invoke(acc, kind))
    else if (st.suspends > 1) { ...st, suspends: st.suspends - 1 }
    else st

  action resume = all {
    not(s.observed.terminated), s.suspends > 0,
    s' = resumed(s),
  }

  action stop = all {
    not(s.observed.terminated), s.suspends > 0,
    s' = terminate(s),
  }

  action step = any {
    suspend,
    nondet kind = Set(Terminate, Resume, Suspend).oneOf()
    setAside(kind),
    resume,
    stop,
  }

  val tailRouted = s.observed.letters == s.tail.foldl(List(), (letters, kind) => letters.append(letterOf(kind)))
  val invariant = tailRouted and (s.observed.terminated implies s.stash == List())

  val suspendTaken = s.suspends > 0 or s.observed.terminated
  val nestedResumeTaken = s.suspends == 1 and s.stash.length() > 0 and not(s.observed.terminated)
  val setAsideTaken = s.stash.length() > 0
  val tailTaken = s.tail.length() > 0
  val stopWithStashTaken = s.observed.terminated and s.tail.length() == 0

  run replayTailTest =
    init.then(suspend).then(setAside(Terminate)).then(setAside(Resume)).then(setAside(Suspend)).then(resume)
      .expect(invariant and s.observed.letters == List(letterOf(Resume), letterOf(Suspend)))

  run suppressedTailTest =
    init.then(suspend).then(setAside(Terminate)).then(setAside(Terminate)).then(resume)
      .expect(invariant and s.observed.letters == List(letterOf(Terminate)))

  run nestedResumeKeepsTheStashTest =
    init.then(suspend).then(suspend).then(setAside(Terminate)).then(resume)
      .expect(invariant and s.stash == List(Terminate) and not(s.observed.terminated))
      .then(resume)
      .expect(invariant and s.observed.terminated and s.observed.letters == List())

  run stashDroppedTest =
    init.then(suspend).then(setAside(Resume)).then(stop)
      .expect(invariant and s.observed.terminated and s.observed.letters == List())

  run droppedTailTest =
    initDropTail.then(suspend).then(setAside(Terminate)).then(setAside(Resume)).then(resume)
      .expect(not(tailRouted) and s.observed.terminated and s.observed.letters == List())
}
