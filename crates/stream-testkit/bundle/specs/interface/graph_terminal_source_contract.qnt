// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 StreamTestKit.scala:55-81, TestPublisher.empty, error, lazyEmpty and lazyError.
module graph_terminal_source {
  type Observation = { closed: bool, events: List[str] }
  pure val waiting: Observation = { closed: false, events: [] }
  pure val complete: Observation = { closed: true, events: ["complete"] }
  pure val cancelled: Observation = { closed: true, events: [] }
  pure def failed(message: str): Observation = { closed: true, events: [message] }

  var eagerEmpty: Observation
  var eagerError: Observation
  var lazyEmpty: Observation
  var lazyError: Observation

  action start(emptySignal: Observation, errorSignal: Observation): bool = all {
    eagerEmpty' = emptySignal,
    eagerError' = failed("error:early"),
    lazyEmpty' = waiting,
    lazyError' = errorSignal,
  }

  action init = start(complete, waiting)

  action request(signal: Observation): bool = all {
    not(lazyEmpty.closed),
    eagerEmpty' = eagerEmpty,
    eagerError' = eagerError,
    lazyEmpty' = complete,
    lazyError' = signal,
  }

  action pull = request(failed("error:late"))

  action stop(signal: Observation): bool = all {
    not(lazyEmpty.closed),
    eagerEmpty' = eagerEmpty,
    eagerError' = eagerError,
    lazyEmpty' = signal,
    lazyError' = cancelled,
  }

  action cancel = stop(cancelled)

  action drain = all {
    eagerEmpty' = eagerEmpty,
    eagerError' = eagerError,
    lazyEmpty' = lazyEmpty,
    lazyError' = lazyError,
  }

  action step = any { pull, cancel, drain }

  val eagerSignals = eagerEmpty == complete and eagerError == failed("error:early")
  val lazySignals = or {
    lazyEmpty == waiting and lazyError == waiting,
    lazyEmpty == complete and lazyError == failed("error:late"),
    lazyEmpty == cancelled and lazyError == cancelled,
  }
  val invariant = and { eagerSignals, lazySignals }

  run demandTest = init.then(drain).then(pull).then(drain).expect(invariant)
  run cancellationTest = init.then(cancel).then(drain).expect(invariant)

  action duplicateInit = start({ closed: true, events: ["complete", "complete"] }, waiting)
  action prematureInit = start(complete, failed("error:late"))
  action wrongErrorPull = request(failed("error:early"))
  action noisyCancel = stop(complete)

  run duplicateTest = duplicateInit.expect(not(eagerSignals))
  run prematureTest = prematureInit.expect(not(lazySignals))
  run wrongErrorTest = init.then(drain).then(wrongErrorPull).expect(not(lazySignals))
  run noisyCancelTest = init.then(noisyCancel).expect(not(lazySignals))
}
