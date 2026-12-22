// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #593, EARS-LC-019. Pekko v2.0.0 CoordinatedShutdown.scala:371-383 delegates
// hook registration. This models the Unix adaptor's implementation of that
// boundary. The installer lock serializes setup and hand-back. A hook may
// reenter add_hook before hand-back. There is no Drop-based cleanup.
// watcher records successful setup, observed as publication of the pipe
// write FD. It does not indicate thread liveness after hand-back.
// independentFailuresTest and retryIntTest inject atexit and per-signal
// sigaction failures in the model only.
module unix_shutdown_installer {
  type Mode = Fixed | NoRetry | RestoreUntouched | NoGuard
  type Disposition = Application | Ignored | Pipe
  type Previous = Pending | Untouched | Replaced
  type Signal = { current: Disposition, previous: Previous }
  type State = {
    mode: Mode, atexit: bool, watcher: bool, tried: bool,
    term: Signal, intr: Signal, handedBack: bool,
    stagesValid: bool, preserved: bool,
  }
  var s: State

  pure val app = { current: Application, previous: Pending }
  action initWith(mode: Mode): bool = s' = {
    mode: mode, atexit: false, watcher: false, tried: false,
    term: app, intr: { current: Ignored, previous: Pending }, handedBack: false,
    stagesValid: true, preserved: true,
  }
  action init = initWith(Fixed)

  pure def install(sig: Signal, ok: bool): Signal =
    if (sig.previous != Pending or not(ok)) sig
    else if (sig.current == Ignored) { ...sig, previous: Untouched }
    else { current: Pipe, previous: Replaced }

  pure def stageValid(before: Signal, after: Signal, ok: bool): bool =
    if (before.previous != Pending) after == before
    else (after.previous != Pending) == ok

  action addHook(exitOk: bool, pipeOk: bool, termOk: bool, intOk: bool): bool = {
    val active = not(s.handedBack) or s.mode == NoGuard
    val exitDone = s.atexit or exitOk
    val ready = s.watcher or (active and pipeOk and (s.mode != NoRetry or not(s.tried)))
    val term = install(s.term, active and ready and termOk)
    val intr = install(s.intr, active and ready and intOk)
    s' = {
      ...s, atexit: exitDone, watcher: ready, tried: true, term: term, intr: intr,
      stagesValid: and {
        exitDone == (s.atexit or exitOk),
        ready == (s.watcher or (active and pipeOk)),
        stageValid(s.term, term, active and ready and termOk),
        stageValid(s.intr, intr, active and ready and intOk),
      },
    }
  }

  action applicationInstallsInt = all {
    s.intr.current == Ignored,
    s' = { ...s, intr: { ...s.intr, current: Application } },
  }

  pure def restore(sig: Signal, mode: Mode): Signal =
    if (sig.previous == Replaced) app
    else if (sig.previous == Untouched and mode == RestoreUntouched)
      { current: Ignored, previous: Pending }
    else { ...sig, previous: Pending }

  action handBack = all {
    s.term.current == Pipe or s.intr.current == Pipe,
    not(s.handedBack),
    val term = restore(s.term, s.mode)
    val intr = restore(s.intr, s.mode)
    s' = {
      ...s, term: term, intr: intr, handedBack: true,
      preserved: and {
        term.current == (if (s.term.previous == Replaced) Application else s.term.current),
        intr.current == (if (s.intr.previous == Replaced) Application else s.intr.current),
      },
    },
  }

  action step = {
    nondet exitOk = Set(true, false).oneOf()
    nondet pipeOk = Set(true, false).oneOf()
    nondet termOk = Set(true, false).oneOf()
    nondet intOk = Set(true, false).oneOf()
    any {
      addHook(exitOk, pipeOk, termOk, intOk),
      applicationInstallsInt,
      handBack,
    }
  }

  val retryPending = s.stagesValid
  val restoreReplacedOnly = s.preserved
  val terminalHandBack = not(s.handedBack) or (s.term.current != Pipe and s.intr.current != Pipe)
  val invariant = and { retryPending, restoreReplacedOnly, terminalHandBack }

  action failPipe = addHook(true, false, true, true)
  action add = addHook(true, true, true, true)

  run retryAndHandBackTest =
    initWith(Fixed).then(failPipe).expect(invariant and s.atexit and not(s.watcher))
      .then(add).expect(invariant and s.term.previous == Replaced and s.intr.previous == Untouched)
      .then(applicationInstallsInt).then(handBack).expect(invariant and s.intr.current == Application)
      .then(add).expect(invariant and s.handedBack)

  run replaceBothTest =
    initWith(Fixed).then(applicationInstallsInt).then(add)
      .expect(invariant and s.intr.current == Pipe)
      .then(handBack).expect(invariant and s.intr == app and s.term == app)

  run independentFailuresTest =
    initWith(Fixed).then(addHook(false, true, false, true))
      .expect(invariant and not(s.atexit) and s.term == app and s.intr.previous == Untouched)
      .then(addHook(false, false, true, false)).expect(invariant and s.term.current == Pipe)
      .then(handBack).then(add).expect(invariant and s.atexit and s.handedBack)

  run retryIntTest =
    initWith(Fixed).then(addHook(true, true, true, false))
      .expect(invariant and s.intr.previous == Pending)
      .then(add).expect(invariant and s.intr.previous == Untouched)

  run noRetryTest =
    initWith(NoRetry).then(failPipe).expect(invariant).then(add).expect(not(retryPending))

  run restoreUntouchedTest =
    initWith(RestoreUntouched).then(add).then(applicationInstallsInt).expect(invariant)
      .then(handBack).expect(not(restoreReplacedOnly))

  run noGuardTest =
    initWith(NoGuard).then(add).then(handBack).expect(invariant)
      .then(add).expect(not(terminalHandBack))
}
