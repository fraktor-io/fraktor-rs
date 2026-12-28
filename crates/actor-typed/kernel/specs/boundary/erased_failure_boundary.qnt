// spec-kind: boundary
// Failure recovery within one typed actor turn. A successful take consumes both slots.
//
// Pekko v2.0.0 has no counterpart for the slots. There the exception carries the behavior that
// failed during an unstash (StashBufferImpl.scala:210-212, 294-295), and a supervisor
// (Supervision.scala:177-180, 322, 331, 420) or ActorAdapter.scala:156-166 takes it out. Here the
// context keeps that behavior before it handles the message and forgets it after a success, so
// a panic that nothing catches on its way cannot lose it. The first one kept wins, because in
// Pekko the outermost unstash wraps the failure last.
module erased_failure {
  var outer: str
  var nested: bool
  var result: str
  var startup: str

  action init = all { outer' = "empty", nested' = false, startup' = "empty", result' = "empty" }

  action keep = all {
    outer' = if (outer == "empty") "same" else outer,
    nested' = nested,
    startup' = "rejected", result' = if (outer == "empty") "kept" else "rejected",
  }

  action keepNested = all {
    outer' = if (outer == "empty") "unhandled" else outer,
    nested' = (nested or outer == "empty"),
    startup' = "rejected", result' = if (outer == "empty") "kept" else "rejected",
  }

  action reject = all { outer' = outer, nested' = nested, startup' = "rejected", result' = "rejected" }
  action wrongKeep = reject
  action wrongNested = reject
  action wrongTake = all { outer' = outer, nested' = nested, startup' = "empty", result' = "empty" }
  action take = all { outer' = "empty", nested' = false, startup' = "empty", result' = outer }
  action step = any { keep, keepNested, wrongKeep, wrongNested, wrongTake, take }

  val invariant = all {
    startup.in(Set("empty", "rejected")),
    nested == (outer == "unhandled"),
    outer.in(Set("empty", "same", "unhandled")),
    (result == "kept") implies (outer != "empty"),
    (result == "same" or result == "unhandled") implies (outer == "empty"),
  }

  run firstWinsTest = init.then(wrongKeep).then(keep).then(keepNested).then(wrongTake).then(take).then(take)
  run nestedWinsTest = init.then(wrongNested).then(keepNested).then(keep).then(wrongTake).then(take).then(take).then(keep)
}
