// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The typed pool router (#2626), modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/PoolRouterImpl.scala:77-123`
//   (the pool spawns and watches its children, routes or broadcasts each
//    message, updates the routees on `Terminated` while children remain, and
//    stops itself when the last child stopped)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:52-85`
//   (`RoundRobinLogic`: `selectRoutee` wraps `nextIdx`, `routeesUpdated` sorts
//    the routees and steps `nextIdx` back once when the first changed index
//    lies before it)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:87-122`
//   (`RandomLogic` selects any routee; `ConsistentHashingLogic` sends every
//    message of a hash key to the routee that owns the key on the ring, which
//    keeps the key while it is a routee)
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/RoutersSpec.scala:48-157`
//   (the pool cases)
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogicSpec.scala:47-75`
//   ("not skip one on removal", "handle last one removed"), `:135-152`
//   ("select randomly") and `:180-214` ("hash consistently")
//
// A child is named by its rank, its position in Pekko's sort order of the
// routees (`RoutingLogic.scala:69`). The parent's cell takes a stopped child
// out of `ActorContext.children` before the behavior handles its `Terminated`
// (`childTerminated`), so when several children stop at once the behavior may
// find no children left at the first `Terminated` (`PoolRouterImpl.scala:109-112`).
//
// Random routing has no order to follow, so the model keeps which routees a
// burst of messages reaches and whether a stopped child takes some of them. A
// consistent hashing pool is sent one hash key, whose owner the model picks
// among the routees and keeps while it is a routee.
//
// `failKey` is a path that only the Rust pool has: the pool routes on a
// routing logic it takes out of its lock (`RoutingLogicLoan`), and a hash key
// mapping that panics must not lose it, so that a supervisor that resumes the
// pool finds it back. Pekko keeps the logic in a field that a thrown exception
// does not touch.
//
// Scope & check size: one pool of `PoolSize` children, bounded by `max_steps`
// in `quint-verify/typed_pool_router.json`.
module typed_pool_router {
  pure val PoolSize = 3
  pure val Ranks = 0.to(PoolSize - 1)
  pure val Logics = Set("roundRobin", "random", "hashing")

  // The children that have not stopped.
  var alive: Set[int]
  // `ActorContext.children` of the pool.
  var children: Set[int]
  // The `Terminated` signals queued for the pool's behavior.
  var pending: List[int]
  // `RoundRobinLogic.currentRoutees`.
  var routees: List[int]
  // `RoundRobinLogic.nextIdx`.
  var nextIdx: int
  var poolStopped: bool
  // The children the last message reached.
  var delivered: Set[int]
  // The messages routed to a child that had stopped (dead letters).
  var lost: int
  // The "Pool child stopped" debug entries (`PoolRouterImpl.scala:114`).
  var stoppedLogs: int
  // The routing logic of the pool.
  var logic: str
  // The routee that owns the hash key of a consistent hashing pool, or -1
  // before the first message of the key.
  var owner: int
  // Whether the pool has its routing logic.
  var logicHeld: bool
  // Whether a burst of randomly routed messages lost some to a stopped child.
  var burstLost: bool

  pure def sorted(ranks: Set[int]): List[int] =
    range(0, PoolSize).select(rank => ranks.contains(rank))

  pure def toSet(ranks: List[int]): Set[int] =
    ranks.foldl(Set(), (acc, rank) => acc.union(Set(rank)))

  // The length of the common prefix of `current` and `updated`
  // (`RoutingLogic.scala:72-80`).
  pure def firstDiffIndex(current: List[int], updated: List[int]): int =
    range(0, PoolSize).foldl(0, (acc, i) =>
      if (acc == i and i < current.length() and i < updated.length() and current[i] == updated[i]) i + 1
      else acc
    )

  // `selectRoutee` wraps past the last routee (`RoutingLogic.scala:59`).
  pure def selectIdx(cursor: int, count: int): int =
    if (cursor >= count) 0 else cursor

  // `routeesUpdated` steps back once when the first changed index lies before
  // the cursor (`RoutingLogic.scala:81`).
  pure def updatedIdx(cursor: int, current: List[int], updated: List[int]): int =
    if (cursor > firstDiffIndex(current, updated)) cursor - 1 else cursor

  action initWith(routing: str): bool = all {
    Logics.contains(routing),
    alive' = Ranks,
    children' = Ranks,
    pending' = [],
    routees' = sorted(Ranks),
    nextIdx' = 0,
    poolStopped' = false,
    delivered' = Set(),
    lost' = 0,
    stoppedLogs' = 0,
    logic' = routing,
    owner' = -1,
    logicHeld' = true,
    burstLost' = false,
  }

  action init = {
    nondet routing = Logics.oneOf()
    initWith(routing)
  }

  // Routes one message to the next routee (`PoolRouterImpl.scala:102`). With
  // `stops`, the routee stops after it took the message.
  action route(stops: bool): bool = all {
    not(poolStopped),
    logic == "roundRobin",
    val idx = selectIdx(nextIdx, routees.length())
    val target = routees[idx]
    val reached = alive.contains(target)
    all {
      nextIdx' = idx + 1,
      delivered' = if (reached) Set(target) else Set(),
      lost' = if (reached) lost else lost + 1,
      alive' = if (reached and stops) alive.exclude(Set(target)) else alive,
      children' = children,
      pending' = pending,
      routees' = routees,
      poolStopped' = poolStopped,
      stoppedLogs' = stoppedLogs,
      logic' = logic,
      owner' = owner,
      logicHeld' = logicHeld,
      burstLost' = false,
    },
  }

  action send: bool = route(false)

  action sendStop: bool = route(true)

  // A message the broadcast predicate accepts goes to every child of the
  // context (`PoolRouterImpl.scala:99-100`).
  action broadcast: bool = all {
    not(poolStopped),
    delivered' = children.intersect(alive),
    lost' = lost + children.exclude(alive).size(),
    alive' = alive,
    children' = children,
    pending' = pending,
    routees' = routees,
    nextIdx' = nextIdx,
    poolStopped' = poolStopped,
    stoppedLogs' = stoppedLogs,
    logic' = logic,
    owner' = owner,
    logicHeld' = logicHeld,
    burstLost' = false,
  }

  // The parent's cell takes the stopped child out of its children and queues
  // its `Terminated` for the behavior.
  action childTerminated(child: int): bool = all {
    not(poolStopped),
    not(alive.contains(child)),
    children.contains(child),
    children' = children.exclude(Set(child)),
    pending' = pending.append(child),
    alive' = alive,
    routees' = routees,
    nextIdx' = nextIdx,
    poolStopped' = poolStopped,
    delivered' = Set(),
    lost' = lost,
    stoppedLogs' = stoppedLogs,
    logic' = logic,
    owner' = owner,
    logicHeld' = logicHeld,
    burstLost' = false,
  }

  // The child that stopped is taken out of the children; the model picks it
  // when only one child stopped unseen.
  action stoppedChildTerminated: bool = {
    nondet child = children.exclude(alive).oneOf()
    childTerminated(child)
  }

  // `onSignal` for `Terminated` (`PoolRouterImpl.scala:107-121`).
  action handleTerminated: bool = all {
    not(poolStopped),
    pending.length() > 0,
    val updated = sorted(children)
    val remains = children != Set()
    all {
      pending' = pending.slice(1, pending.length()),
      routees' = if (remains) updated else routees,
      nextIdx' = if (remains) updatedIdx(nextIdx, routees, updated) else nextIdx,
      stoppedLogs' = if (remains) stoppedLogs + 1 else stoppedLogs,
      poolStopped' = not(remains),
      alive' = alive,
      children' = children,
      delivered' = Set(),
      lost' = lost,
      logic' = logic,
      owner' = owner,
      logicHeld' = logicHeld,
      burstLost' = false,
    },
  }

  // `RandomLogic.selectRoutee` (`RoutingLogic.scala:91-94`) sends to any
  // routee.
  action routeRandom(stops: bool): bool = {
    nondet target = toSet(routees).oneOf()
    val reached = alive.contains(target)
    all {
      not(poolStopped),
      logic == "random",
      delivered' = if (reached) Set(target) else Set(),
      lost' = if (reached) lost else lost + 1,
      alive' = if (reached and stops) alive.exclude(Set(target)) else alive,
      children' = children,
      pending' = pending,
      routees' = routees,
      nextIdx' = nextIdx,
      poolStopped' = poolStopped,
      stoppedLogs' = stoppedLogs,
      logic' = logic,
      owner' = owner,
      logicHeld' = logicHeld,
      burstLost' = false,
    }
  }

  action sendRandom: bool = routeRandom(false)

  action sendStopRandom: bool = routeRandom(true)

  // Many messages routed at random reach every routee that has not stopped,
  // and lose some to a routee that stopped.
  action burst: bool = all {
    not(poolStopped),
    logic == "random",
    delivered' = toSet(routees).intersect(alive),
    burstLost' = not(toSet(routees).subseteq(alive)),
    lost' = lost,
    alive' = alive,
    children' = children,
    pending' = pending,
    routees' = routees,
    nextIdx' = nextIdx,
    poolStopped' = poolStopped,
    stoppedLogs' = stoppedLogs,
    logic' = logic,
    owner' = owner,
    logicHeld' = logicHeld,
  }

  // `ConsistentHashingLogic.selectRoutee` (`RoutingLogic.scala:109`) sends the
  // key to its owner on the ring, which stays while it is a routee; once the
  // owner left the routees, another routee owns the key.
  action routeKey(stops: bool): bool = {
    nondet pick = toSet(routees).oneOf()
    val target = if (owner >= 0 and toSet(routees).contains(owner)) owner else pick
    val reached = logicHeld and alive.contains(target)
    all {
      not(poolStopped),
      logic == "hashing",
      owner' = target,
      delivered' = if (reached) Set(target) else Set(),
      lost' = if (reached) lost else lost + 1,
      alive' = if (reached and stops) alive.exclude(Set(target)) else alive,
      children' = children,
      pending' = pending,
      routees' = routees,
      nextIdx' = nextIdx,
      poolStopped' = poolStopped,
      stoppedLogs' = stoppedLogs,
      logic' = logic,
      logicHeld' = logicHeld,
      burstLost' = false,
    }
  }

  action sendKey: bool = routeKey(false)

  action sendStopKey: bool = routeKey(true)

  // A message whose hash key mapping panics reaches no routee; the pool's
  // supervisor resumes it with its routing logic back.
  action failKey: bool = all {
    not(poolStopped),
    logic == "hashing",
    logicHeld' = logicHeld, // the loan puts the logic back
    delivered' = Set(),
    lost' = lost,
    alive' = alive,
    children' = children,
    pending' = pending,
    routees' = routees,
    nextIdx' = nextIdx,
    poolStopped' = poolStopped,
    stoppedLogs' = stoppedLogs,
    logic' = logic,
    owner' = owner,
    burstLost' = false,
  }

  action step = any {
    send,
    sendStop,
    broadcast,
    sendRandom,
    sendStopRandom,
    burst,
    sendKey,
    sendStopKey,
    failKey,
    stoppedChildTerminated,
    handleTerminated,
  }

  // The routees are the children the behavior has not yet seen stop: every
  // child is a routee, and every routee is a child or has a `Terminated`
  // queued.
  val routeesCoverChildren =
    poolStopped or children.subseteq(toSet(routees))

  val routeesAreKnownChildren =
    poolStopped or toSet(routees).subseteq(children.union(toSet(pending)))

  // `routeesUpdated` sorts the routees (`RoutingLogic.scala:69`).
  val routeesSorted =
    routees.indices().forall(i => i == 0 or routees[i - 1] < routees[i])

  val routeesNonEmptyWhileRunning =
    poolStopped or routees.length() > 0

  val stopsOnlyWithoutChildren =
    poolStopped implies children == Set()

  val stopsWhenLastChildHandled =
    (children == Set() and pending == []) implies poolStopped

  // A message never reaches a child whose termination the parent has seen.
  val deliversOnlyToChildren =
    delivered.subseteq(children)

  val cursorBounded =
    nextIdx >= 0 and nextIdx <= PoolSize

  // Each handled `Terminated` logs once, except the last, which stops the pool.
  val logsCountHandledStops =
    stoppedLogs + (if (poolStopped) 1 else 0) == PoolSize - children.size() - pending.length()

  val logicHeldWhileRunning =
    poolStopped or logicHeld

  // The owner of the key is one of the pool's children once the key was sent.
  val ownerIsAChild =
    owner == -1 or Ranks.contains(owner)

  // A burst loses messages only while a stopped child is a routee.
  val burstLostOnlyToStoppedRoutees =
    burstLost implies not(toSet(routees).subseteq(alive))

  val invariant = all {
    logicHeldWhileRunning,
    ownerIsAChild,
    burstLostOnlyToStoppedRoutees,
    routeesCoverChildren,
    routeesAreKnownChildren,
    routeesSorted,
    routeesNonEmptyWhileRunning,
    stopsOnlyWithoutChildren,
    stopsWhenLastChildHandled,
    deliversOnlyToChildren,
    cursorBounded,
    logsCountHandledStops,
  }

  // RoutersSpec "create n children and route messages to" (RoutersSpec.scala:50-84).
  run routesRoundRobinTest =
    initWith("roundRobin")
      .then(send)
      .then(send)
      .then(send)
      .then(send)
      .expect(delivered == Set(0) and nextIdx == 1)

  // RoutersSpec "keep routing to the rest of the children if some children
  // stops" (RoutersSpec.scala:86-112) and RoutingLogicSpec "not skip one on
  // removal" (RoutingLogicSpec.scala:47-61).
  run keepsRoutingAfterStopTest =
    initWith("roundRobin")
      .then(send)
      .then(sendStop)
      .then(childTerminated(1))
      .then(handleTerminated)
      .then(send)
      .then(send)
      .then(send)
      .expect(routees == [0, 2] and delivered == Set(2) and lost == 0 and stoppedLogs == 1)

  // RoutersSpec "stops if all children stops" (RoutersSpec.scala:114-126),
  // one child at a time, and RoutingLogicSpec "handle last one removed"
  // (RoutingLogicSpec.scala:63-75).
  run stopsAfterLastChildTest =
    initWith("roundRobin")
      .then(sendStop)
      .then(childTerminated(0))
      .then(handleTerminated)
      .then(sendStop)
      .then(childTerminated(1))
      .then(handleTerminated)
      .then(sendStop)
      .then(childTerminated(2))
      .then(handleTerminated)
      .expect(poolStopped and stoppedLogs == 2 and lost == 0)

  // Two children stop before the behavior handles the first `Terminated`.
  run concurrentStopsTest =
    initWith("roundRobin")
      .then(sendStop)
      .then(sendStop)
      .then(childTerminated(0))
      .then(childTerminated(1))
      .then(handleTerminated)
      .then(handleTerminated)
      .then(send)
      .then(send)
      .expect(routees == [2] and delivered == Set(2) and stoppedLogs == 2 and not(poolStopped))

  // RoutersSpec "support broadcast" (RoutersSpec.scala:128-155).
  run broadcastTest =
    initWith("roundRobin")
      .then(broadcast)
      .then(send)
      .expect(delivered == Set(0) and nextIdx == 1)

  // When every child stops before the behavior handles a `Terminated`, the
  // first one finds no children and stops the pool (PoolRouterImpl.scala:109-112).
  run allStopAtOnceTest =
    initWith("roundRobin")
      .then(sendStop)
      .then(sendStop)
      .then(sendStop)
      .then(childTerminated(0))
      .then(childTerminated(1))
      .then(childTerminated(2))
      .then(handleTerminated)
      .expect(poolStopped and stoppedLogs == 0)

  // RoutingLogicSpec "select randomly" (RoutingLogicSpec.scala:135-152) on a
  // pool, before and after one of its routees stopped.
  run randomRoutingTest =
    initWith("random")
      .then(burst)
      .then(sendStopRandom)
      .then(stoppedChildTerminated)
      .then(handleTerminated)
      .then(burst)
      .expect(delivered.size() == 2 and not(burstLost) and stoppedLogs == 1)

  // RoutingLogicSpec "hash consistently" and "hash consistently when several
  // new removed" (RoutingLogicSpec.scala:180-214) on a pool: the key keeps its
  // routee, and moves to another routee once its owner stopped.
  run hashingKeepsOwnerTest =
    initWith("hashing")
      .then(sendKey)
      .then(sendKey)
      .then(sendStopKey)
      .then(stoppedChildTerminated)
      .then(handleTerminated)
      .then(sendKey)
      .then(sendKey)
      .expect(delivered.size() == 1 and lost == 0 and stoppedLogs == 1)

  // A failed hash key mapping leaves the routing logic in the pool.
  run hashingResumesAfterFailedMappingTest =
    initWith("hashing")
      .then(sendKey)
      .then(failKey)
      .then(sendKey)
      .expect(delivered.size() == 1 and logicHeld and lost == 0)
}
