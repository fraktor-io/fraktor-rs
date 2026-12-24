// spec-kind: interface
// The signals that the aggregate in `persistence_typed_effector_contract.qnt` gets. That file lists
// the Pekko v2.0.0 sources and the intended differences. Those of the signals are
// `Running.scala:757-762, 882-890`, `EventSourcedBehavior.scala:149`, and `Behavior.scala:280-290`.
module persistence_typed_effector_signals_contract {
  import persistence_typed_effector_model.* from "./persistence_typed_effector_contract"

  // The write fails after the aggregate handled the signal.
  run signalDuringWriteTest = init.then(recover).then(signal("Note")).then(send("Persist"))
    .then(signal("Note")).expect(log.length() == 3 and aggregate.phase == "Persisting")
    .then(failWrite).expect(invariant and stopped and log.length() == 3)

  run stopBySignalDuringWriteTest = init.then(recover).then(send("Persist")).then(send("Persist"))
    .then(signal("Stop")).then(send("Read")).expect(unhandled == 1)
    .then(signal("Note")).expect(log.length() == 3)
    .then(store).expect(not(stopped) and log.length() == 5)
    .then(store).expect(invariant and stopped and journal == [1, 2] and deadLetters == 0)

  run stopRequestDuringWriteTest = init.then(recover).then(send("Persist"))
    .then(signal("Stop")).expect(invariant and not(stopped))

  run stopBySignalWhenReadyTest = init.then(recover).then(signal("Stop")).expect(invariant and stopped)

  run unhandledTerminationTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(signal("Ignore")).expect(invariant and stopped and journal == [] and aggregate.cleared == 1)

  // The error does not depend on the time: it comes when the aggregate is ready and during a write.
  run switchBySignalTest = init.then(recover).then(signal("Switch"))
    .expect(invariant and stopped and log.length() == 1)

  run switchBySignalDuringWriteTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(signal("Switch")).expect(invariant and stopped and journal == [] and deadLetters == 0)
}

// What `quint verify` checks. The aggregate starts recovered, because it gets no signal before that. The
// commands that waited for the recovery are missing. Sent after it, they lead to the same states of the
// aggregate, unless one was dropped. `persistence_typed_effector_writes` has the signals after that. No
// command touches the stash of the aggregate.
module persistence_typed_effector_signals_steps {
  import persistence_typed_effector_steps.* from "./persistence_typed_effector_contract"

  action init = initRecovered
  action step = stepWithoutStash(Set("Send", "Signal", "Store", "Fail"))
  val invariant = rules and stashStaysEmpty
}
