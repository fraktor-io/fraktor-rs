// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// The creation of the typed adapter of a classic system, when several contexts
// ask for it at once (`ActorSystem::cached_adapter`, which
// `ClassicActorSystemOps::to_typed` calls).
//
// Pekko v2.0.0, actor-typed/src/main/scala/org/apache/pekko/actor/typed:
//   scaladsl/adapter/package.scala:80 and internal/adapter/AdapterExtension.scala
//     :25-34 : `toTyped` asks an extension for its adapter
//   internal/adapter/ActorSystemAdapter.scala:145-159, 161-171 : that extension
//     asks a second one, which keeps one adapter for each system
// and actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:
//   convert    : `registerExtension` (:1226-1252) puts a latch into the table
//     and creates, or finds an entry
//   register, wake, expire : `findExtension` (:1208-1223) waits on the latch up
//     to `creation-timeout`, then reads the entry again, or throws
//   publish    : `replace` and `countDown` (:1237, :1245)
//   failWhileCreating : the `Throwable` stays in the table and is thrown again
//     (:1220, :1241-1243)
//
// Deliberate changes:
// - Where Pekko throws, a context gets an error value.
// - C runs on an execution host that cannot block its callers. It gets the
//   in-progress error at once. A JVM thread can always wait.
//   docs/pekko-differences/2535-typed-conversion-no-wait-host.yaml.
// - `askAgain` is a call that the creating context makes from inside. Pekko
//   lets it wait for its own latch until the timeout. fraktor knows the caller
//   and answers at once, as for every extension (extension_registry.qnt).
//   docs/pekko-differences/2535-extension-creation-reentry.yaml.
//
// Left out: a system that creates the adapter while it starts, as Pekko's
// `LoadTypedExtensions` (ActorSystemAdapter.scala:180-182), so that nobody meets
// the creation; a creating context without a name, which waits for the timeout as
// in Pekko, and the life of the adapter after its creation
// (classic_actor_system_to_typed.qnt).
//
// Broken modes (negative controls), each with an `init` of its own:
//   createsTwice : a context creates although another one is creating
//   retriesAfterAPanic : a context creates again after a creation panicked
//   wakesNobody : the end of a creation raises no signal
//   sleepsWithoutLooking : a context that added its signal after the creation
//     has ended goes to sleep
//   sleepsWithoutSignal : a context that its host cannot block goes to sleep
module adapter_creation {
  type Context = str

  pure val CONTEXTS = Set("A", "B", "C")
  // The host cannot block these.
  pure val CANNOT_WAIT = Set("C")

  // What is broken: "nothing", or a mode of the list above.
  var broken: str
  // The entry in the table: "empty", "creating", "ready" or "failed".
  var entry: str
  // How often a context started to create an adapter.
  var factories: int
  // What each context is doing: "idle", "creating", "foundCreating" or "asleep".
  var phase: Context -> str
  // What each context got last: "nothing", "adapter", "inProgress", "timedOut",
  // "creationPanicked", or "unwound" for the one whose creation panicked.
  var got: Context -> str
  // What the last call from inside the creation got.
  var inside: str
  // The contexts whose signal waits for the end of the creation.
  var listed: Set[Context]
  // The sleeping contexts whose signal is raised.
  var raised: Set[Context]

  action initIn(what: str): bool = all {
    broken' = what,
    entry' = "empty",
    factories' = 0,
    phase' = CONTEXTS.mapBy(_ => "idle"),
    got' = CONTEXTS.mapBy(_ => "nothing"),
    inside' = "nothing",
    listed' = Set(),
    raised' = Set(),
  }
  action init = initIn("nothing")
  action initCreatesTwice = initIn("createsTwice")
  action initRetriesAfterAPanic = initIn("retriesAfterAPanic")
  action initWakesNobody = initIn("wakesNobody")
  action initSleepsWithoutLooking = initIn("sleepsWithoutLooking")
  action initSleepsWithoutSignal = initIn("sleepsWithoutSignal")

  action keepTable = all {
    broken' = broken,
    entry' = entry,
    factories' = factories,
    inside' = inside,
  }

  // The context returns with `what`. Its signal, if it had one, is gone.
  action returns(c: Context, what: str): bool = all {
    phase' = phase.set(c, "idle"),
    got' = got.set(c, what),
    listed' = listed.exclude(Set(c)),
    raised' = raised.exclude(Set(c)),
  }

  action goesTo(c: Context, where: str): bool = all {
    phase' = phase.set(c, where),
    got' = got,
    listed' = if (where == "asleep") listed.union(Set(c)) else listed,
    raised' = raised,
  }

  // What the entry says once the creation has ended.
  val outcome = if (entry == "ready") "adapter" else "creationPanicked"

  // A context asks for the adapter.
  action convert(c: Context): bool = all {
    phase.get(c) == "idle",
    if (entry == "empty"
        or (entry == "creating" and broken == "createsTwice")
        or (entry == "failed" and broken == "retriesAfterAPanic")) all {
      entry' = "creating",
      factories' = factories + 1,
      broken' = broken,
      inside' = inside,
      goesTo(c, "creating"),
    } else all {
      keepTable,
      if (entry != "creating") returns(c, outcome)
      else if (not(CANNOT_WAIT.contains(c))) goesTo(c, "foundCreating")
      else if (broken == "sleepsWithoutSignal") goesTo(c, "asleep")
      else returns(c, "inProgress"),
    },
  }

  // The context adds its signal, unless the creation has ended meanwhile.
  action register(c: Context): bool = all {
    phase.get(c) == "foundCreating",
    keepTable,
    if (entry == "creating" or broken == "sleepsWithoutLooking") goesTo(c, "asleep")
    else returns(c, outcome),
  }

  action wake(c: Context): bool = all {
    phase.get(c) == "asleep",
    raised.contains(c),
    keepTable,
    returns(c, outcome),
  }

  // The creation takes longer than the timeout of the system.
  action expire(c: Context): bool = all {
    phase.get(c) == "asleep",
    not(raised.contains(c)),
    keepTable,
    returns(c, "timedOut"),
  }

  // The creating context asks for the adapter from inside the creation.
  action askAgain(c: Context): bool = all {
    phase.get(c) == "creating",
    inside' = "inProgress",
    broken' = broken,
    entry' = entry,
    factories' = factories,
    phase' = phase,
    got' = got,
    listed' = listed,
    raised' = raised,
  }

  action endCreation(c: Context, result: str, answer: str): bool = all {
    phase.get(c) == "creating",
    broken' = broken,
    entry' = result,
    factories' = factories,
    inside' = inside,
    phase' = phase.set(c, "idle"),
    got' = got.set(c, answer),
    listed' = Set(),
    raised' = if (broken == "wakesNobody") raised else raised.union(listed),
  }

  action publish(c: Context): bool = endCreation(c, "ready", "adapter")

  action failWhileCreating(c: Context): bool = endCreation(c, "failed", "unwound")

  action step = {
    nondet c = CONTEXTS.oneOf()
    any {
      convert(c),
      register(c),
      wake(c),
      expire(c),
      askAgain(c),
      publish(c),
      failWhileCreating(c),
    }
  }

  val creators = CONTEXTS.filter(c => phase.get(c) == "creating")
  // A system has one adapter, and a creation that panicked is not repeated.
  val oneCreation = factories == (if (entry == "empty") 0 else 1)
  val theCreatorOwnsTheEntry = creators.size() == (if (entry == "creating") 1 else 0)
  // Whoever sleeps has a wake that has come, or one that will come.
  val nobodySleepsForEver = CONTEXTS.forall(c =>
    phase.get(c) == "asleep" implies (raised.contains(c) or (entry == "creating" and listed.contains(c))))
  val onlyAHostThatCanWaitDoes = CANNOT_WAIT.forall(c => phase.get(c) != "foundCreating" and phase.get(c) != "asleep")
  val everyoneGetsTheSameOutcome = CONTEXTS.forall(c => and {
    got.get(c) == "adapter" implies entry == "ready",
    (got.get(c) == "creationPanicked" or got.get(c) == "unwound") implies entry == "failed",
  })
  val aCallFromInsideReturns = inside == "nothing" or inside == "inProgress"
  val invariant = all {
    oneCreation,
    theCreatorOwnsTheEntry,
    nobodySleepsForEver,
    onlyAHostThatCanWaitDoes,
    everyoneGetsTheSameOutcome,
    aCallFromInsideReturns,
  }

  run waitersGetTheOneAdapterTest =
    init
      .then(convert("A"))
      .then(convert("B"))
      .then(register("B"))
      .then(askAgain("A"))
      .then(convert("C"))
      .then(all { assert(got.get("C") == "inProgress"), publish("A") })
      .then(wake("B"))
      .then(convert("C"))
      .expect(factories == 1 and CONTEXTS.forall(c => got.get(c) == "adapter"))

  // The creation ends after B has found it and before B's signal is listed.
  run anEarlyEndIsFoundTest =
    init
      .then(convert("A"))
      .then(convert("B"))
      .then(publish("A"))
      .then(all { assert(raised == Set()), register("B") })
      .expect(got.get("B") == "adapter")

  run aPanicIsKeptTest =
    init
      .then(convert("A"))
      .then(convert("B"))
      .then(register("B"))
      .then(failWhileCreating("A"))
      .then(wake("B"))
      .then(convert("A"))
      .expect(factories == 1 and got.get("A") == "creationPanicked" and got.get("B") == "creationPanicked")

  run aSlowCreationTimesOutTest =
    init
      .then(convert("A"))
      .then(convert("B"))
      .then(register("B"))
      .then(expire("B"))
      .then(all { assert(got.get("B") == "timedOut"), publish("A") })
      .then(all { assert(raised == Set()), convert("B") })
      .expect(got.get("B") == "adapter")

  // Negative controls

  run bugCreatesTwiceTest =
    initCreatesTwice
      .then(convert("A"))
      .then(convert("B"))
      .expect(not(oneCreation) and not(invariant))

  run bugRetriesAfterAPanicTest =
    initRetriesAfterAPanic
      .then(convert("A"))
      .then(failWhileCreating("A"))
      .then(convert("B"))
      .expect(not(oneCreation) and not(invariant))

  run bugWakesNobodyTest =
    initWakesNobody
      .then(convert("A"))
      .then(convert("B"))
      .then(register("B"))
      .then(publish("A"))
      .expect(not(nobodySleepsForEver) and not(invariant))

  run bugSleepsWithoutLookingTest =
    initSleepsWithoutLooking
      .then(convert("A"))
      .then(convert("B"))
      .then(publish("A"))
      .then(register("B"))
      .expect(not(nobodySleepsForEver) and not(invariant))

  run bugSleepsWithoutSignalTest =
    initSleepsWithoutSignal
      .then(convert("A"))
      .then(convert("C"))
      .expect(not(onlyAHostThatCanWaitDoes) and not(invariant))
}
