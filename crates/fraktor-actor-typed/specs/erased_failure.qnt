// Failure recovery within one typed actor turn. A successful take consumes both slots.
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
