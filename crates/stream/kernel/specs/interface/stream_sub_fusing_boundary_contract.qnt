// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of what a hosted island shows from outside: the two-tier event
// limit, Resume, same-actor callbacks, sub-fused shells, and the batches of an async boundary.
//
// Apache Pekko v2.0.0 sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:102-171
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:855-859
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:59-148,426-607,695-701,718-722,839-885,950-1055
//
// Model bounds:
//   - ACTOR_LIMIT = 24 (SyncProcessingLimit) and SHELL_LIMIT = 16 (InputBuffer.max 1 * 16)
//   - two shells of one actor with WORK = 20 callbacks each; at most two batches in flight
module stream_sub_fusing_boundary_contract {
  pure val ACTOR_LIMIT = 24
  pure val SHELL_LIMIT = 16
  pure val WORK = 20

  // The last working turn: the callbacks it ran, and how many of them the first shell ran before
  // the second shell got its share.
  var ranThisTurn: int
  var firstBatch: int
  var resumePending: bool
  var pendingA: int
  var pendingB: int
  // The turns that a callback and the callback it sends from inside the actor take together.
  var insideTurns: int
  // The shells that started of a root, its sub-fused shell, and the shell which that one fused.
  var nestedStarted: int
  // A boundary with a wide limit. `oldest` and `newest` are the batches in the sink's mailbox.
  var sent: int
  var delivered: int
  var oldest: int
  var newest: int
  var boundaryCancelled: bool
  // A boundary whose islands have SyncProcessingLimit 1.
  var lowSent: int
  var lowDelivered: int

  pure def minInt(a: int, b: int): int = if (a < b) a else b

  action init: bool = all {
    ranThisTurn' = 0,
    firstBatch' = 0,
    resumePending' = false,
    pendingA' = 0,
    pendingB' = 0,
    insideTurns' = 0,
    nestedStarted' = 0,
    sent' = 0,
    delivered' = 0,
    oldest' = 0,
    newest' = 0,
    boundaryCancelled' = false,
    lowSent' = 0,
    lowDelivered' = 0,
  }

  action keepShells: bool = all {
    ranThisTurn' = ranThisTurn,
    firstBatch' = firstBatch,
    resumePending' = resumePending,
    pendingA' = pendingA,
    pendingB' = pendingB,
    insideTurns' = insideTurns,
  }

  action keepBoundary: bool = all {
    sent' = sent,
    delivered' = delivered,
    oldest' = oldest,
    newest' = newest,
    boundaryCancelled' = boundaryCancelled,
  }

  action keepLowLimit: bool = all {
    lowSent' = lowSent,
    lowDelivered' = lowDelivered,
  }

  // ActorGraphInterpreter.scala:839-862,1012-1025 — a batch runs min(actor quota, shell limit)
  // events, and what is left waits behind the other shell. With no quota left the actor yields.
  action offerWork: bool = all {
    pendingA == 0,
    pendingB == 0,
    val firstA = minInt(minInt(ACTOR_LIMIT, WORK), SHELL_LIMIT)
    val firstB = minInt(minInt(ACTOR_LIMIT - firstA, WORK), SHELL_LIMIT)
    all {
      ranThisTurn' = firstA + firstB,
      firstBatch' = firstA,
      pendingA' = WORK - firstA,
      pendingB' = WORK - firstB,
      resumePending' = (firstA + firstB == ACTOR_LIMIT),
    },
    insideTurns' = insideTurns,
    nestedStarted' = nestedStarted,
    keepBoundary,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:1052-1054 — Resume gives the full quota again.
  action handleResume: bool = all {
    resumePending,
    val firstA = minInt(minInt(ACTOR_LIMIT, pendingA), SHELL_LIMIT)
    val firstB = minInt(minInt(ACTOR_LIMIT - firstA, pendingB), SHELL_LIMIT)
    all {
      ranThisTurn' = firstA + firstB,
      firstBatch' = firstA,
      pendingA' = pendingA - firstA,
      pendingB' = pendingB - firstB,
      resumePending' = (pendingA - firstA + pendingB - firstB > 0),
    },
    insideTurns' = insideTurns,
    nestedStarted' = nestedStarted,
    keepBoundary,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:695-701 — a callback sent inside the actor's turn is
  // short-circuited, so it needs no turn of its own.
  action callInsideTurn: bool = all {
    pendingA == 0,
    pendingB == 0,
    insideTurns' = 1,
    ranThisTurn' = 2,
    firstBatch' = 2,
    resumePending' = resumePending,
    pendingA' = pendingA,
    pendingB' = pendingB,
    nestedStarted' = nestedStarted,
    keepBoundary,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:980-1001 — a shell that a sub-fused shell registers starts in the
  // same actor, also when the shell that registered it has ended.
  action fuseNested: bool = all {
    nestedStarted == 0,
    nestedStarted' = 3,
    keepShells,
    keepBoundary,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:467-508,570-577,878-885 — the elements of one batch run cross in
  // one message, and a cancelled boundary sends nothing.
  action emitOne: bool = all {
    newest == 0,
    sent < 6,
    val one = if (boundaryCancelled) 0 else 1
    all {
      sent' = sent + one,
      oldest' = if (oldest == 0) one else oldest,
      newest' = if (oldest == 0) 0 else one,
    },
    delivered' = delivered,
    boundaryCancelled' = boundaryCancelled,
    nestedStarted' = nestedStarted,
    keepShells,
    keepLowLimit,
  }

  action emitThree: bool = all {
    newest == 0,
    sent < 6,
    val three = if (boundaryCancelled) 0 else 3
    val carried = three
    all {
      sent' = sent + three,
      oldest' = if (oldest == 0) carried else oldest,
      newest' = if (oldest == 0) 0 else carried,
    },
    delivered' = delivered,
    boundaryCancelled' = boundaryCancelled,
    nestedStarted' = nestedStarted,
    keepShells,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:125-137,1047-1050 — one turn of the sink handles one message.
  action receive: bool = all {
    oldest > 0,
    delivered' = delivered + oldest,
    oldest' = newest,
    newest' = 0,
    sent' = sent,
    boundaryCancelled' = boundaryCancelled,
    nestedStarted' = nestedStarted,
    keepShells,
    keepLowLimit,
  }

  action cancelBoundary: bool = all {
    not(boundaryCancelled),
    oldest == 0,
    boundaryCancelled' = true,
    sent' = sent,
    delivered' = delivered,
    oldest' = oldest,
    newest' = newest,
    nestedStarted' = nestedStarted,
    keepShells,
    keepLowLimit,
  }

  // ActorGraphInterpreter.scala:1047-1054 — every BoundaryEvent gets the full limit, also one that
  // arrives while a Resume is on its way: three messages wait in the mailbox and all arrive.
  action floodLowLimit: bool = all {
    lowSent == 0,
    val arrived = 3
    all {
      lowSent' = 3,
      lowDelivered' = arrived,
    },
    nestedStarted' = nestedStarted,
    keepShells,
    keepBoundary,
  }

  action step: bool = any {
    offerWork,
    handleResume,
    callInsideTurn,
    fuseNested,
    emitOne,
    emitThree,
    receive,
    cancelBoundary,
    floodLowLimit,
  }

  val turnBounded = ranThisTurn <= ACTOR_LIMIT
  val shellCapped = firstBatch <= SHELL_LIMIT
  val pendingHasResume = pendingA + pendingB == 0 or resumePending
  val insideNeedsNoTurn = insideTurns <= 1
  val elementsConserved = sent == delivered + oldest + newest
  val cancelledCarriesNothing = not(boundaryCancelled) or (oldest == 0 and newest == 0)
  val lowLimitLosesNothing = lowSent == lowDelivered

  val invariant = all {
    turnBounded,
    shellCapped,
    pendingHasResume,
    insideNeedsNoTurn,
    elementsConserved,
    cancelledCarriesNothing,
    lowLimitLosesNothing,
  }

  run turnBudgetTest =
    init
      .then(offerWork)
      .then(handleResume)
      .then(callInsideTurn)
      .expect(pendingA == 0 and pendingB == 0 and not(resumePending))

  run callInsideTurnTest =
    init
      .then(callInsideTurn)
      .expect(insideTurns == 1)

  run nestedShellTest =
    init
      .then(fuseNested)
      .expect(nestedStarted == 3)

  run boundaryBatchesTest =
    init
      .then(emitThree)
      .then(receive)
      .then(emitOne)
      .then(emitOne)
      .then(receive)
      .then(receive)
      .expect(delivered == 5 and sent == 5)

  run cancelledBoundaryTest =
    init
      .then(emitOne)
      .then(receive)
      .then(cancelBoundary)
      .then(emitThree)
      .expect(sent == 1 and delivered == 1 and boundaryCancelled)

  run lowLimitTest =
    init
      .then(floodLowLimit)
      .expect(lowDelivered == 3)
}
