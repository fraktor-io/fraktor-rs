// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 adapter/package.scala, ClassicActorContextOps.
// Each step includes draining deferred deliveries. The parent keeps the
// child reference throughout and records Terminated without re-entering stop.
module classic_typed_watch {
  var stopped: bool
  var watching: bool
  var notices: List[str]

  action init = all { stopped' = false, watching' = false, notices' = [] }
  action watch = all {
    not(stopped), watching' = true, stopped' = stopped, notices' = notices
  }
  action unwatch = all {
    not(stopped), watching' = false, stopped' = stopped, notices' = notices
  }
  action stop = all {
    not(stopped),
    stopped' = true,
    watching' = false,
    notices' = if (watching) notices.append("child") else notices
  }
  action drain = all { stopped' = stopped, watching' = watching, notices' = notices }
  action step = any { watch, unwatch, stop, drain }

  val invariant = and {
    stopped implies not(watching),
    notices == [] or (stopped and notices == ["child"])
  }

  run watchedTest = init.then(watch).then(stop).then(drain)
    .expect(stopped and not(watching) and notices == ["child"])
  run cancelledTest = init.then(watch).then(unwatch).then(stop).then(drain)
    .expect(stopped and not(watching) and notices == [])
  run renewedTest = init.then(watch).then(unwatch).then(watch).then(watch).then(stop)
    .expect(stopped and not(watching) and notices == ["child"])
}
