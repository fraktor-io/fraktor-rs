// spec-kind: interface
// A stub has no kernel context. A live actor retains its children and
// classic context when an interceptor changes the incoming message type.
module erased_context_access {
  var child: str
  var missing: bool
  var boundary: bool
  var lent: bool
  var callback: str
  var crossed: bool
  var lookedUp: bool

  action init = all {
    child' = "", missing' = false, boundary' = false,
    lent' = false, callback' = "", crossed' = false, lookedUp' = false,
  }

  action startActor = all {
    callback == "",
    child' = "", missing' = false, boundary' = false,
    lent' = true, callback' = "empty", crossed' = false, lookedUp' = false,
  }

  action spawnChild = all {
    lent, child == "",
    child' = "worker", missing' = false, boundary' = false,
    lent' = lent, callback' = "with child", crossed' = false, lookedUp' = false,
  }

  action crossBoundary = all {
    callback == "with child", not(crossed),
    child' = child, missing' = false, boundary' = true,
    lent' = lent, callback' = callback, crossed' = true, lookedUp' = lookedUp,
  }

  action lookupAgain = all {
    callback == "with child", crossed,
    child' = child, missing' = missing, boundary' = boundary,
    lent' = lent, callback' = callback, crossed' = crossed, lookedUp' = true,
  }

  action step = any { startActor, spawnChild, crossBoundary, lookupAgain }

  val invariant = all {
    not(missing),
    lent == (callback != ""),
    (child == "worker") == (callback == "with child"),
    crossed implies boundary,
    lookedUp implies crossed,
    boundary implies child == "worker",
  }

  run contextAccessTest = init
    .then(startActor)
    .then(spawnChild)
    .then(crossBoundary)
    .then(lookupAgain)
    .expect(invariant and boundary and lent and child == "worker")
}
