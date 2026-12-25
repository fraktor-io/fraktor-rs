// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Pekko v2.0.0 RepointableActorRef.scala:112-131, 224-249, 267-281:
// finish forwarding the startup queue before exposing the routed cell.
// RoutedActorCell.scala:114-129, 145-150 initializes routees before routing.
module routed_startup {
  type Router = {
    pointed: bool,
    creating: bool,
    open: bool,
    buffered: int,
    delivered: List[int],
  }

  var router: Router
  var pending: bool

  action init = all {
    router' = { pointed: false, creating: false, open: false, buffered: 0, delivered: List() },
    pending' = false,
  }

  action beginSend = all {
    not(router.pointed) and not(pending),
    router' = router,
    pending' = true,
  }

  action point = all {
    pending and not(router.pointed),
    router' = { ...router, pointed: true, creating: true },
    pending' = pending,
  }

  action sendBeforeCreate = all {
    router.creating and router.buffered == 0,
    router' = { ...router, buffered: 1 },
    pending' = pending,
  }

  action drainHead = all {
    router.creating and router.buffered == 1,
    router' = { ...router, creating: false, buffered: 0, delivered: List(1) },
    pending' = pending,
  }

  action sendAfterDrain = all {
    router.pointed and not(router.creating) and not(router.open),
    router' = { ...router, open: true, delivered: router.delivered.append(2) },
    pending' = pending,
  }

  action finishSend = all {
    router.open and pending,
    router' = { ...router, delivered: router.delivered.append(3) },
    pending' = false,
  }

  action step = any { beginSend, point, sendBeforeCreate, drainHead, sendAfterDrain, finishSend }

  val invariant = all {
    router.creating implies router.delivered == List(),
    router.open implies router.buffered == 0,
    router.delivered.length() > 1 implies router.delivered.head() == 1,
  }

  // The MBT replays these same six steps with `quint run --mbt`.
  run startupHandoffTest = init.then(6.reps(_ => step))
    .expect(invariant and not(pending) and router.delivered == List(1, 2, 3))

  action openBeforeCreate = all {
    router.creating,
    router' = { ...router, open: true, delivered: List(1) },
    pending' = pending,
  }

  run prematureRoutingTest = init.then(beginSend).then(point).then(openBeforeCreate)
    .expect(not(invariant) and router.delivered == List(1))

  action enqueueAfterCutover = all {
    router.open and pending,
    router' = { ...router, buffered: 1 },
    pending' = false,
  }

  run staleBufferChoiceTest = init.then(beginSend).then(point).then(sendBeforeCreate).then(drainHead)
    .then(sendAfterDrain).then(enqueueAfterCutover).expect(not(invariant) and router.delivered == List(1, 2))
}
