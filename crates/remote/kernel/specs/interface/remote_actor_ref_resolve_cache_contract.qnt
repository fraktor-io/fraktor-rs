// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Which actor a serialized path without a uid leads to, when the paths that were resolved before are
// kept in a table of 1024 slots (#2803). A kept path leads to the actor it led to the first time, even
// after another actor has taken its place, so what a resolution returns shows whether the path was kept.
//
// Apache Pekko v2.0.0:
//   - remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:85-86 (the
//     capacity and the age), 93 (one lookup), 106 (the hash), 108 (every path is looked up), 109-115
//     (what is not kept: `EmptyLocalActorRef` and the references of `isTemporaryRef`)
//   - .../remote/artery/LruBoundedCache.scala:88-125 (the lookup), 127-141 (removal), 145-148 (the
//     distance), 150-191 (an insertion that meets other paths)
//   - .../remote/RemoteActorRefProvider.scala:574-616 (`resolveActorRef` asks the cache first)
//   - actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:222-229 (`isTemporaryRef`)
//   - actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:636-687 (a local path leads to the
//     actor that lives there, and to an `EmptyLocalActorRef` when there is none)
//
// The epoch counts from 0 here. Pekko starts it just below the overflow, which changes no difference
// of two epochs (LruBoundedCache.scala:44-45,160).
module remote_actor_ref_resolve_cache {
  // By their hashes, `first` and `second` belong in the last slot of 1024 and `neighbour` in the slot after
  // it, the first of the table. `frequent` has a slot far from them; it is resolved to let the others age.
  // `question` is the address that the reply to an ask goes to: a temporary actor, which lives below `/temp`.
  pure val PATHS: Set[str] = Set("first", "second", "neighbour", "frequent", "question")
  pure val EVICT_AGE = 600
  // No actor: what an `EmptyLocalActorRef` stands for.
  pure val NOBODY = 0

  // Actors are numbered per path. `used` is the epoch of the last use of a path, and `target` the actor
  // that its kept reference leads to.
  type Table = { isKept: str -> bool, used: str -> int, target: str -> int, epoch: int }

  var table: Table
  // The actor that lives at each path, and how many have lived there.
  var living: str -> int
  var started: str -> int
  // The actor that the last resolution led to.
  var resolved: int
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  // `frequent` has been resolved once.
  action initWith(broken: str): bool = all {
    mutant' = broken,
    table' = {
      isKept: PATHS.mapBy(path => path == "frequent"), used: PATHS.mapBy(path => if (path == "frequent") 1 else 0),
      target: PATHS.mapBy(path => if (path == "frequent") 1 else NOBODY), epoch: 1,
    },
    living' = PATHS.mapBy(_ => 1),
    started' = PATHS.mapBy(_ => 1),
    resolved' = 1,
  }
  action init = initWith("none")
  action initHasHalfTheSlots = initWith("hasHalfTheSlots")
  action initHasTwiceTheSlots = initWith("hasTwiceTheSlots")
  action initEvictsTooEarly = initWith("evictsTooEarly")
  action initEvictsTooLate = initWith("evictsTooLate")
  action initForgetsTheUse = initWith("forgetsTheUse")
  action initKeepsNobody = initWith("keepsNobody")
  action initKeepsTheTemporary = initWith("keepsTheTemporary")

  pure def ageOf(broken: str): int =
    if (broken == "evictsTooEarly") EVICT_AGE - 1 else if (broken == "evictsTooLate") EVICT_AGE + 1 else EVICT_AGE

  pure def keeps(path: str, actor: int, broken: str): bool = and {
    actor != NOBODY or broken == "keepsNobody",
    path != "question" or broken == "keepsTheTemporary",
  }

  // The paths that belong in the slot before the one of `neighbour`. In a table of 512 slots `frequent`
  // belongs there too.
  pure def sharesTheSlot(path: str, broken: str): bool = or {
    path == "first", path == "second", path == "frequent" and broken == "hasHalfTheSlots",
  }

  pure def isStale(now: Table, path: str, broken: str): bool = now.epoch - now.used.get(path) >= ageOf(broken)

  // A path that finds its slot taken goes to the next one, and a path evicts nobody on its way to a free
  // slot. When `neighbour` has the next one, the path is further from its slot than `neighbour` is, so it
  // takes over: a stale `neighbour` is evicted, and the path starts again at its own slot, where it now
  // evicts every stale path it meets. A `neighbour` in use moves on by one and stays. In a table of 2048
  // slots `neighbour` is far away.
  pure def evicts(now: Table, path: str, broken: str): bool = and {
    broken != "hasTwiceTheSlots",
    sharesTheSlot(path, broken),
    PATHS.exists(other => other != path and sharesTheSlot(other, broken) and now.isKept.get(other)),
    now.isKept.get("neighbour"),
    isStale(now, "neighbour", broken),
  }

  action resolve(path: str): bool = {
    val now = { ...table, epoch: table.epoch + 1 }
    val isKept = now.isKept.get(path)
    val actor = if (isKept) now.target.get(path) else living.get(path)
    val joins = not(isKept) and keeps(path, actor, mutant)
    val makesRoom = joins and evicts(now, path, mutant)
    all {
      table' = {
        isKept: PATHS.mapBy(other =>
          if (other == path) isKept or joins
          else now.isKept.get(other) and not(and {
            makesRoom, other == "neighbour" or sharesTheSlot(other, mutant), isStale(now, other, mutant),
          })),
        used: if (joins or (isKept and mutant != "forgetsTheUse")) now.used.set(path, now.epoch) else now.used,
        target: if (joins) now.target.set(path, actor) else now.target,
        epoch: now.epoch,
      },
      resolved' = actor,
      living' = living, started' = started, mutant' = mutant,
    }
  }

  // `times` resolutions of `frequent` in a row. It is kept, so they evict nobody.
  action letAge(times: int): bool = all {
    table.isKept.get("frequent"),
    table' = {
      ...table,
      used: if (mutant == "forgetsTheUse") table.used else table.used.set("frequent", table.epoch + times),
      epoch: table.epoch + times,
    },
    resolved' = table.target.get("frequent"),
    living' = living, started' = started, mutant' = mutant,
  }

  // The actor stops, or the ask is answered.
  action stop(path: str): bool = all {
    living.get(path) != NOBODY,
    living' = living.set(path, NOBODY),
    table' = table, started' = started, resolved' = resolved, mutant' = mutant,
  }

  // Another actor takes the name, once the one that has it has stopped. No ask gets the address again.
  action start(path: str): bool = all {
    path != "question",
    started' = started.set(path, started.get(path) + 1),
    living' = living.set(path, started.get(path) + 1),
    table' = table, resolved' = resolved, mutant' = mutant,
  }

  action step = {
    nondet path = Set("first", "second", "neighbour", "question").oneOf()
    // After `untilStale` more lookups the next one finds `path` too old, and after one less it does not.
    val untilStale = EVICT_AGE - 1 - (table.epoch - table.used.get(path))
    nondet times = Set(1, untilStale - 1, untilStale).filter(count => count > 0).oneOf()
    any { resolve(path), letAge(times), stop(path), start(path) }
  }

  val keepsWhatWasJustUsed = PATHS.forall(path => or {
    table.target.get(path) == NOBODY,
    table.epoch - table.used.get(path) >= EVICT_AGE,
    table.isKept.get(path),
  })
  val keepsOnlyActors = PATHS.forall(path => table.isKept.get(path) implies table.target.get(path) != NOBODY)
  val neverKeepsTheTemporary = not(table.isKept.get("question"))
  val keepsTheFrequent = table.isKept.get("frequent")
  val invariant = keepsWhatWasJustUsed and keepsOnlyActors and neverKeepsTheTemporary and keepsTheFrequent

  run keptPathLeadsToTheFirstActorTest =
    init.then(resolve("first")).expect(resolved == 1)
      .then(start("first")).then(resolve("first")).expect(resolved == 1)

  // The 600th lookup after the last use may evict, the 599th may not.
  run agedPathGivesWayTest =
    init.then(resolve("neighbour")).then(start("neighbour")).then(resolve("first")).then(letAge(598))
      .then(resolve("second")).expect(not(table.isKept.get("neighbour")) and table.isKept.get("first"))
      .then(resolve("neighbour")).expect(resolved == 2)

  run youngPathStaysTest =
    init.then(resolve("neighbour")).then(start("neighbour")).then(resolve("first")).then(letAge(597))
      .then(resolve("second")).expect(table.isKept.get("second") and table.isKept.get("neighbour"))
      .then(resolve("neighbour")).expect(resolved == 1)

  run useKeepsAPathYoungTest =
    init.then(resolve("neighbour")).then(start("neighbour")).then(resolve("first")).then(letAge(597))
      .then(resolve("neighbour")).then(letAge(597)).then(resolve("second"))
      .then(resolve("neighbour")).expect(resolved == 1)

  run nobodyIsNotKeptTest =
    init.then(stop("first")).then(resolve("first")).expect(resolved == NOBODY)
      .then(start("first")).then(resolve("first")).expect(resolved == 2)

  run temporaryIsNotKeptTest =
    init.then(resolve("question")).expect(resolved == 1)
      .then(stop("question")).then(resolve("question")).expect(resolved == NOBODY)
}
