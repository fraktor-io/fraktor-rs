// spec-kind: impl
// Switch (crates/fraktor-actor-kernel/src/kernel/switch/switch_value.rs).
//
// One atomic state and one reentrant monitor (kernel/sync/reentrant_monitor.rs).
// Every state change happens while the changer holds the monitor: the
// locking operations enter it first, and the context holding it may enter
// it again further in on its call stack, as the original's JVM monitor
// allows (#1282). `frames` is the holder's call stack inside the monitor:
// a `locked` section, or an action that runs after its flip. An action that
// fails (or panics) reverts the state with the original's
// compareAndSet(!from, from) while the monitor is still held, which always
// leaves the state at `from`, whatever the action changed meanwhile.
//
// The history variables `onAtLock` and `lastChanger` exist so that S5 of
// the design (docs/design/issue-186-util-specs.md §3 and §4) can be an
// invariant at all: while a context holds the monitor, the state either
// still equals the state at entry, or the last change was made by that
// same context.
module switch {
  type Tid = TA | TB
  type Frame = { acting: bool, from: bool }

  // How deep the holder nests sections; enough to enter again once.
  pure val MaxDepth = 2

  var on: bool
  var hasOwner: bool
  var owner: Tid
  var frames: List[Frame]
  var onAtLock: bool
  var lastChanger: Tid

  action init = {
    nondet startOn = Set(true, false).oneOf()
    all {
      on' = startOn,
      hasOwner' = false,
      owner' = TA,
      frames' = List(),
      onAtLock' = startOn,
      lastChanger' = TA,
    }
  }

  // Whether `t` may enter the monitor now: it is free, or `t` holds it.
  def mayEnter(t: Tid): bool = not(hasOwner) or owner == t

  // The state at the outermost entry: read when the monitor was free.
  val entryOnAtLock = if (hasOwner) onAtLock else on

  def innermost: Frame = frames[frames.length() - 1]

  // Leaves the innermost section of the holder `t`.
  action leave(t: Tid, acting: bool, nextOn: bool): bool = all {
    hasOwner and owner == t,
    frames.length() > 0,
    innermost.acting == acting,
    frames' = frames.slice(0, frames.length() - 1),
    hasOwner' = frames.length() > 1,
    on' = nextOn,
    owner' = owner,
    onAtLock' = onAtLock,
    lastChanger' = lastChanger,
  }

  // `locked`: enter the monitor and run the section.
  action acquire(t: Tid): bool = all {
    mayEnter(t),
    frames.length() < MaxDepth,
    frames' = frames.append({ acting: false, from: on }),
    hasOwner' = true,
    owner' = t,
    onAtLock' = entryOnAtLock,
    on' = on,
    lastChanger' = lastChanger,
  }

  action release(t: Tid): bool = leave(t, false, on)

  // `switch_on_with` or `switch_off_with` on the switch itself: enter the
  // monitor, CAS the state, then the action runs while the state is flipped.
  action flipAndAct(t: Tid): bool = all {
    mayEnter(t),
    frames.length() < MaxDepth,
    frames' = frames.append({ acting: true, from: on }),
    on' = not(on),
    lastChanger' = t,
    hasOwner' = true,
    owner' = t,
    onAtLock' = entryOnAtLock,
  }

  action actionSucceeds(t: Tid): bool = leave(t, true, on)

  // The drop guard reverts the flip with a compare-exchange, still inside
  // the monitor.
  action actionFails(t: Tid): bool = all {
    frames.length() > 0,
    leave(t, true, innermost.from),
  }

  // `switch_on` or `switch_off` without an action: enter the monitor, CAS
  // the state, and leave.
  action flip(t: Tid): bool = all {
    mayEnter(t),
    on' = not(on),
    lastChanger' = t,
    frames' = frames,
    hasOwner' = hasOwner,
    owner' = owner,
    onAtLock' = onAtLock,
  }

  // A monitor whose inner exit frees it while the holder is still in its
  // outer section.
  action releaseBugFreesTheMonitor(t: Tid): bool = all {
    hasOwner and owner == t,
    frames.length() > 0,
    not(innermost.acting),
    frames' = frames.slice(0, frames.length() - 1),
    hasOwner' = false,
    on' = on,
    owner' = owner,
    onAtLock' = onAtLock,
    lastChanger' = lastChanger,
  }

  action step = any {
    acquire(TA), acquire(TB),
    release(TA), release(TB),
    flipAndAct(TA), flipAndAct(TB),
    actionSucceeds(TA), actionSucceeds(TB),
    actionFails(TA), actionFails(TB),
    flip(TA), flip(TB),
  }

  // The monitor is held exactly while the holder is inside a section.
  val heldWhileInside = hasOwner == (frames.length() > 0)
  val depthIsBounded = frames.length() <= MaxDepth
  // S5 as an invariant, through the history variables: while a context
  // holds the monitor, no other context has changed the state since entry.
  val noForeignChangeWhileLocked = hasOwner implies (on == onAtLock or lastChanger == owner)
  val invariant = heldWhileInside and depthIsBounded and noForeignChangeWhileLocked

  action initOff = all {
    on' = false,
    hasOwner' = false,
    owner' = TA,
    frames' = List(),
    onAtLock' = false,
    lastChanger' = TA,
  }

  run switchOnWithSucceedingActionTest =
    initOff
      .then(flipAndAct(TA))
      .then(actionSucceeds(TA))
      .expect(on and not(hasOwner))

  run failingActionRevertsTest =
    initOff
      .then(acquire(TA))
      .then(flipAndAct(TA))
      .then(actionFails(TA))
      .then(release(TA))
      .expect(not(on))

  // The reproduction of #1282: the action of switch_on_with switches the
  // same switch off, and the call returns.
  run actionSwitchesTheSameSwitchOffTest =
    initOff
      .then(flipAndAct(TA))
      .then(flip(TA))
      .then(actionSucceeds(TA))
      .expect(not(on) and not(hasOwner))

  // The revert leaves a state the action already put back alone.
  run failingActionAfterANestedChangeTest =
    initOff
      .then(flipAndAct(TA))
      .then(flip(TA))
      .then(actionFails(TA))
      .expect(not(on) and not(hasOwner))

  run holderEntersAgainTest =
    initOff
      .then(acquire(TA))
      .then(acquire(TA))
      .then(release(TA))
      .then(all { assert(hasOwner and owner == TA), release(TA) })
      .expect(not(hasOwner))

  run otherContextWaitsWhileHeldTest =
    initOff
      .then(acquire(TA))
      .then(all { assert(not(mayEnter(TB))), release(TA) })
      .then(acquire(TB))
      .then(flipAndAct(TB))
      .then(actionSucceeds(TB))
      .then(release(TB))
      .expect(on)

  run otherThreadChangesAfterLockedSectionTest =
    initOff
      .then(acquire(TA))
      .then(flipAndAct(TA))
      .then(actionSucceeds(TA))
      .then(all { assert(on and hasOwner and owner == TA), release(TA) })
      .then(acquire(TB))
      .then(flipAndAct(TB))
      .then(actionSucceeds(TB))
      .then(release(TB))
      .expect(not(on))

  run bugInnerExitFreesTheMonitorTest =
    initOff
      .then(acquire(TA))
      .then(acquire(TA))
      .then(releaseBugFreesTheMonitor(TA))
      .expect(not(hasOwner) and frames.length() == 1 and not(heldWhileInside) and not(invariant))
}
