// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: adapter/package.scala:80 calls AdapterExtension.scala:23-33,
// which retains one adapter per classic system. AdapterSpec.scala:203-208
// checks identity on repeated conversion. ActorSystem.scala:1208-1248
// makes concurrent callers wait for extension initialization.
// ActorSystemAdapter.scala:67,120-124
// returns the backing system and delegates termination and its completion.
//
// Two systems share no adapters. An integer identifies each system's adapter
// in order of creation. A caller can retain one handle per system, release
// it and convert again, or go back through the handle's classic system.
//
// Rust-specific transitions: dropping the owner completes termination, and
// dropping a handle releases just that handle. Explicit termination is
// observed after driving callbacks and queued work to completion. Two racing
// conversions share one initialization, modeled at their joint return.
// In the Rust manual executor, requesting termination leaves it pending
// until driven. The guardian's stop notice detects a conversion that starts
// that work even when the system has yet to finish terminating.
// Re-entry from a termination callback is exercised by the Rust replay.
module classic_actor_system_to_typed {
  type System = {
    owner: bool,
    held: bool,
    adapter: int,
    requested: bool,
    guardianStopped: bool,
    terminated: bool,
  }

  pure val Systems = Set("a", "b")
  var systems: str -> System

  action init = systems' = Systems.mapBy(_ => {
    owner: true, held: false, adapter: 0, requested: false, guardianStopped: false, terminated: false,
  })

  action adaptAs(id: str, recreate: bool, drive: bool): bool = {
    val system = systems.get(id)
    val adapter = if (recreate or system.adapter == 0) system.adapter + 1 else system.adapter
    all {
      system.owner,
      systems' = systems.set(id, {
        ...system, held: true, adapter: adapter, guardianStopped: system.guardianStopped or (drive and system.requested),
      }),
    }
  }

  action adapt(id: str): bool = adaptAs(id, false, false)

  action adaptConcurrently(id: str): bool = adaptAs(id, false, false)

  action roundTrip(id: str): bool = all {
    systems.get(id).held,
    systems' = systems,
  }

  action dropViewAs(id: str, stop: bool): bool = {
    val system = systems.get(id)
    all {
      system.held,
      systems' = systems.set(id, { ...system, held: false, terminated: system.terminated or stop }),
    }
  }

  action dropView(id: str): bool = dropViewAs(id, false)

  action terminateView(id: str): bool = {
    val system = systems.get(id)
    all {
      system.held,
      systems' = systems.set(id, { ...system, requested: true, guardianStopped: true, terminated: true }),
    }
  }

  action requestClassicStop(id: str): bool = {
    val system = systems.get(id)
    all {
      system.owner,
      not(system.requested),
      systems' = systems.set(id, { ...system, requested: true }),
    }
  }

  action driveClassicStop(id: str): bool = {
    val system = systems.get(id)
    all {
      system.requested,
      not(system.terminated),
      systems' = systems.set(id, { ...system, guardianStopped: true, terminated: true }),
    }
  }

  action dropClassic(id: str): bool = {
    val system = systems.get(id)
    all {
      system.owner,
      systems' = systems.set(id, { ...system, owner: false, guardianStopped: true, terminated: true }),
    }
  }

  action step = {
    nondet id = Systems.oneOf()
    any {
      adapt(id), adaptConcurrently(id), roundTrip(id), dropView(id), terminateView(id),
      requestClassicStop(id), driveClassicStop(id), dropClassic(id),
    }
  }

  val invariant = Systems.forall(id => {
    val system = systems.get(id)
    all {
      system.adapter <= 1,
      system.held implies system.adapter == 1,
      not(system.owner) implies system.terminated,
      system.terminated implies (not(system.owner) or system.requested),
      system.guardianStopped iff system.terminated,
    }
  })

  run sameInstanceTest =
    init
      .then(adapt("a"))
      .then(adapt("a"))
      .then(adapt("b"))
      .then(roundTrip("a"))
      .expect(invariant)

  run keepsCacheTest =
    init
      .then(adapt("a"))
      .then(dropView("a"))
      .then(adapt("a"))
      .expect(invariant)

  run terminateTest =
    init
      .then(adapt("a"))
      .then(terminateView("a"))
      .then(adapt("a"))
      .then(terminateView("a"))
      .expect(invariant)

  run dropOwnerTest =
    init
      .then(adapt("a"))
      .then(adapt("b"))
      .then(dropClassic("a"))
      .then(roundTrip("a"))
      .then(dropView("a"))
      .then(dropClassic("b"))
      .then(dropView("b"))
      .expect(invariant)

  run concurrentFirstConversionsTest =
    init
      .then(requestClassicStop("a"))
      .then(adaptConcurrently("a"))
      .then(driveClassicStop("a"))
      .expect(invariant)
}
