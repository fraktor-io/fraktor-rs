// spec-kind: interface
// The stash of the aggregate in `persistence_typed_effector_contract.qnt`. That file lists the Pekko
// v2.0.0 sources and the intended differences. Those of the stash are
// `StashManagement.scala:77-105, 142-163`, `Running.scala:831-833, 1034-1036`, and
// `StashBufferImpl.scala:173-215`.
module persistence_typed_effector_stash_contract {
  import persistence_typed_effector_model.* from "./persistence_typed_effector_contract"

  // The write of an unstashed command ends before the next one leaves the stash.
  run unstashWaitsForWriteTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).expect(log.length() == 4 and aggregate.kept.length() == 1)
    .then(store).expect(invariant and log.length() == 6 and held == [1] and aggregate.kept == [])

  run unstashBeforeWaitingTest = init.then(recover).then(send("StashPersist")).then(send("StashPersist"))
    .then(send("UnstashAll")).then(send("Read"))
    .then(store).expect(idsOf(log, "unstashed") == [1, 2] and idsOf(log, "handled") == [])
    .then(store).expect(invariant and idsOf(log, "handled") == [4] and held == [1, 2])

  run unstashTakesOnceTest = init.then(recover).then(send("StashAgain")).then(send("StashRead"))
    .then(send("UnstashAll")).expect(idsOf(log, "stashed") == [1, 2, 1] and idsOf(log, "unstashed") == [2])
    .then(send("UnstashAll")).expect(invariant and idsOf(log, "stashed") == [1, 2, 1, 1])

  run unstashDuringUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashAgain"))
    .then(send("UnstashAll")).then(send("UnstashAll"))
    .then(store).expect(invariant and idsOf(log, "stashed") == [1, 2, 2, 2] and held == [1])

  // The first command that leaves the stash unstashes again, while two others are still to come.
  run unstashAgainBeforeTheEndTest = init.then(recover).then(send("StashUnstash")).then(send("StashAgain"))
    .then(send("StashRead")).then(send("UnstashAll"))
    .expect(invariant and idsOf(log, "opened") == [4, 1] and idsOf(log, "stashed") == [1, 2, 3, 2])
    .expect(idsOf(log, "unstashed") == [3])

  // The outer unstash asks for two commands. The first of them unstashes the next one, and the outer
  // unstash then takes the last one.
  run unstashInsideUnstashTest = init.then(recover).then(send("StashUnstashOne")).then(send("StashRead"))
    .then(send("StashRead")).then(send("UnstashTwo"))
    .expect(invariant and idsOf(log, "opened some") == [4, 1] and aggregate.kept == [])
    .expect(idsOf(log, "unstashed inside") == [2] and idsOf(log, "unstashed") == [3])

  run stopAfterUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).then(signal("Stop")).expect(not(stopped))
    .then(store).expect(invariant and stopped and idsOf(log, "unstashed") == [1, 2] and deadLetters == 0)

  run failedWriteOfUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).then(send("Read"))
    .then(reject).expect(invariant and stopped and idsOf(log, "unstashed") == [1] and deadLetters == 0)
}

// What `quint verify` checks. The aggregate starts recovered, with two or three commands in its stash.
// A recovery and those commands lead there, so the steps are left for the commands that open the stash.
// There are no signals, no failures, and no commands that stop the aggregate.
// `persistence_typed_effector_writes` and `persistence_typed_effector_signals_steps` check those without a
// stash.
module persistence_typed_effector_stash_steps {
  import persistence_typed_effector_steps.* from "./persistence_typed_effector_contract"

  action init = initStashed(Set("StashRead", "StashPersist", "StashAgain", "StashUnstash", "StashUnstashOne"))
  action step = stepWith(Set("Read", "StashAgain", "UnstashAll", "UnstashTwo"), Set("Send", "Store"))
  val invariant = rules
}
