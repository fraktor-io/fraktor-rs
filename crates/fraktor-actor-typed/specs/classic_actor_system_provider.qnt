// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// `ClassicActorSystemProvider` reached from a classic and from a typed actor
// system (#1881), modeling Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/ClassicActorSystemProvider.scala`
//   (`classicSystem`)
// - `actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1042`
//   (the classic system answers itself) and
//   `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala:67`
//   (the typed system answers the classic system it adapts)
// - `actor/src/main/scala/org/apache/pekko/actor/Extension.scala:86-115`
//   (`ExtensionId.apply/get(ClassicActorSystemProvider)` register through
//   `classicSystem.registerExtension`, one instance per id and system, a
//   failed creation kept) and `ActorSystem.extension` (lookup only)
// - `ActorSystem.systemActorOf` (names unique below `/system`, refused once
//   the system has terminated)
//
// Each provider is its own system: `classic` stands for a classic
// `ActorSystem`, `typed` for a typed `ActorSystem<T>`; both reach their
// registry and `/system` only through the provider. That the provider answers
// the system behind it (the classic system itself, the typed system's
// backing system) is checked by the replay at every step, since it is the
// identity of a reference rather than a state.
//
// Rust-specific abnormal transitions, checked against the Rust paths:
// 1. Panic: a panic in `create_extension` propagates and leaves the id marked
//    as being created (`ExtensionId::create_extension`'s documentation); the
//    provider adds no path of its own, so the model does not include panics.
// 2. Re-entrancy and borrowing: `ExtensionId::get` and `system_actor_of` take
//    the provider as `&mut`, so two requests cannot interleave; a creation
//    that requests its own id gets an in-progress error, covered by the
//    kernel's `extension_test.rs`. The model's actions are atomic for that
//    reason.
// 3. Termination and drop: `terminate` is modeled. After it the provider still
//    answers the same system, registered extensions stay readable, and
//    `system_actor_of` is refused. Dropping a typed system terminates its
//    classic system through the classic system's `Drop`; that is not a step
//    the replay can take after the value is gone, so it is not modeled.
//
// Scope & check size: two providers, two extension ids (one whose creation
// succeeds, one whose creation fails), two system actor names, bounded by
// `max_steps` in `quint-verify/classic_actor_system_provider.json`.
module classic_actor_system_provider {
  pure val Providers = Set("classic", "typed")
  pure val Ids = Set("counted", "failing")
  pure val Names = Set("a", "b")

  pure val Absent = 0
  pure val Created = 1
  pure val Failed = 2

  pure val Results = Set(
    "none", "created", "failed", "notRegistered", "spawned", "taken", "refused", "terminated"
  )

  var terminated: str -> bool
  var extState: str -> (str -> int)
  var creations: str -> (str -> int)
  var systemActors: str -> Set[str]
  var lastProvider: str
  var lastResult: str

  pure def resultOf(state: int): str =
    if (state == Created) "created" else if (state == Failed) "failed" else "notRegistered"

  action init = all {
    terminated' = Providers.mapBy(_ => false),
    extState' = Providers.mapBy(_ => Ids.mapBy(_ => Absent)),
    creations' = Providers.mapBy(_ => Ids.mapBy(_ => 0)),
    systemActors' = Providers.mapBy(_ => Set()),
    lastProvider' = "classic",
    lastResult' = "none",
  }

  // `id.get(provider)`: the first request creates the extension, a later one
  // returns the kept instance or the kept failure without creating again.
  action register(p: str, id: str): bool = {
    val state = extState.get(p).get(id)
    val after = if (state != Absent) state else if (id == "counted") Created else Failed
    all {
      extState' = extState.setBy(p, m => m.set(id, after)),
      creations' = if (state == Absent) creations.setBy(p, m => m.setBy(id, n => n + 1)) else creations,
      lastResult' = resultOf(after),
      lastProvider' = p,
      terminated' = terminated,
      systemActors' = systemActors,
    }
  }

  // `provider.classic_system().extension(&id)`: looks up only.
  action lookup(p: str, id: str): bool = all {
    lastResult' = resultOf(extState.get(p).get(id)),
    lastProvider' = p,
    extState' = extState,
    creations' = creations,
    terminated' = terminated,
    systemActors' = systemActors,
  }

  // `provider.classic_system_mut().system_actor_of(props, name)`.
  action spawn(p: str, name: str): bool = {
    val result =
      if (terminated.get(p)) "refused"
      else if (systemActors.get(p).contains(name)) "taken"
      else "spawned"
    all {
      systemActors' = if (result == "spawned") systemActors.setBy(p, s => s.union(Set(name))) else systemActors,
      lastResult' = result,
      lastProvider' = p,
      extState' = extState,
      creations' = creations,
      terminated' = terminated,
    }
  }

  // `provider.classic_system_mut().terminate()`, driven until it completes.
  action terminate(p: str): bool = all {
    terminated' = terminated.set(p, true),
    lastResult' = "terminated",
    lastProvider' = p,
    extState' = extState,
    creations' = creations,
    systemActors' = systemActors,
  }

  action step = {
    nondet p = Providers.oneOf()
    nondet id = Ids.oneOf()
    nondet name = Names.oneOf()
    any {
      register(p, id),
      lookup(p, id),
      spawn(p, name),
      terminate(p),
    }
  }

  // One creation per id and system at most; a registered id has exactly one
  // creation; no system actor is started by a terminated system.
  val invariant = all {
    Providers.forall(p => Ids.forall(id => all {
      creations.get(p).get(id) <= 1,
      (extState.get(p).get(id) == Absent) iff (creations.get(p).get(id) == 0),
    })),
    lastResult == "spawned" implies not(terminated.get(lastProvider)),
    Results.contains(lastResult),
  }

  run registerAndLookUpTest =
    init
      .then(lookup("classic", "counted"))
      .then(register("classic", "counted"))
      .then(register("classic", "counted"))
      .then(lookup("classic", "counted"))
      .then(lookup("typed", "counted"))
      .then(register("typed", "counted"))
      .then(lookup("typed", "counted"))
      .expect(
        creations.get("classic").get("counted") == 1
          and creations.get("typed").get("counted") == 1
          and lastResult == "created"
      )

  run keepsFailedCreationTest =
    init
      .then(register("typed", "failing"))
      .then(register("typed", "failing"))
      .then(lookup("typed", "failing"))
      .then(register("classic", "failing"))
      .then(lookup("classic", "failing"))
      .expect(
        creations.get("typed").get("failing") == 1
          and creations.get("classic").get("failing") == 1
          and lastResult == "failed"
      )

  run systemActorsAndTerminationTest =
    init
      .then(spawn("classic", "a"))
      .then(spawn("classic", "a"))
      .then(spawn("typed", "a"))
      .then(register("typed", "counted"))
      .then(terminate("typed"))
      .then(spawn("typed", "b"))
      .then(lookup("typed", "counted"))
      .then(register("typed", "counted"))
      .then(spawn("classic", "b"))
      .then(terminate("classic"))
      .then(spawn("classic", "a"))
      .expect(
        systemActors.get("classic") == Set("a", "b")
          and systemActors.get("typed") == Set("a")
          and creations.get("typed").get("counted") == 1
          and lastResult == "refused"
      )
}
