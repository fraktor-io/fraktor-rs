// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 TailChopping.scala:30–62 (#behavior), instantiated with
// two requests: sendRequest returns true for primary and false for backup.
// Reply payloads identify which lookup was answered in the replay.
module typed_tail_chopping_example {
  var phase: str
  var clock: int
  var due: int
  var seen: List[str]

  action init = all {
    phase' = "primary",
    clock' = 0,
    due' = 2,
    seen' = ["primary"],
  }

  action tick = {
    val backup = phase == "primary" and due == clock + 1
    val timeout = phase == "backup" and due == clock + 1
    all {
      phase' = if (backup) "backup" else if (timeout) "stopped" else phase,
      clock' = clock + 1,
      due' = if (backup) clock + 3 else if (timeout) 0 else due,
      seen' = if (backup) seen.append("backup") else if (timeout) seen.append("timeout") else seen,
    }
  }

  def has(event: str): bool = seen.foldl(false, (found, value) => found or value == event)

  action reply(source: str): bool = all {
    source == "primary" or has("backup"),
    val live = phase != "stopped"
    all {
      phase' = "stopped",
      clock' = clock,
      due' = 0,
      seen' = if (live) seen.append(if (source == "primary") "primary-reply" else "backup-reply") else seen,
    }
  }

  action step = any { tick, reply("primary"), reply("backup") }
  val oneOutcome = seen.foldl(0, (count, event) => if (event == "primary" or event == "backup") count else count + 1) <= 1
  val timeoutAfterBackup = not(has("timeout")) or has("backup")
  val invariant = oneOutcome and timeoutAfterBackup

  run primaryTest = init.then(reply("primary")).then(tick).then(tick)
    .expect(seen == ["primary", "primary-reply"])
  run backupTest = init.then(tick).then(tick).then(reply("backup")).then(reply("primary"))
    .then(tick).then(tick).expect(seen == ["primary", "backup", "backup-reply"])
  run timeoutTest = init.then(tick).then(tick).then(tick).then(tick).then(reply("primary"))
    .expect(seen == ["primary", "backup", "timeout"])
}
