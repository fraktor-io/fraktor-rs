// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor that `PropsAdapter` starts in a classic system finds the typed system through its context
//! (#3277).
//!
//! Pekko makes the adapter when the actor asks (`ActorContextAdapter.scala:65`) and keeps one for each
//! classic system (`ActorSystemAdapter.scala:145-171`).

use std::{
  convert::Infallible,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Barrier, Weak,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  adapter::{classic::ClassicActorSystemOps, PropsAdapter},
  behavior::{Behavior, Behaviors},
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::TestKitSettings;

use crate::support::{dispatchers, setup};

type TypedSystem = Arc<ActorSystem<Infallible>>;

fn classic(name: &str) -> ClassicActorSystem {
  ClassicActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

/// Tells the typed system that its context gives, once every party of `gate` is there.
fn reports_its_system(gate: Arc<Barrier>, tell: Sender<TypedSystem>, token: Arc<()>) -> Behavior<()> {
  Behaviors::setup(move |context| {
    gate.wait();
    let system = context.system().as_typed_system().expect("the context finds its typed system");
    tell.send(system).expect("the test listens");
    let token = Arc::clone(&token);
    Behaviors::receive_message(move |()| {
      assert!(Arc::strong_count(&token) > 0, "the actor holds the token");
      Behaviors::same()
    })
  })
}

fn receive(told: &Receiver<TypedSystem>) -> TypedSystem {
  told.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(10))).expect("an actor tells its system")
}

#[test]
fn an_actor_of_props_adapter_finds_the_typed_system_that_the_conversion_returns() {
  let mut system = classic("LazyTypedSystem");
  let (tell, told) = mpsc::channel();
  let behavior = reports_its_system(Arc::new(Barrier::new(1)), tell, Arc::new(()));
  let _actor = system.actor_of(PropsAdapter::props(behavior, &Props::empty()));
  system.run_until_idle();
  let seen = receive(&told);
  assert_eq!(seen.name(), "LazyTypedSystem");
  assert_eq!(*seen.path(), system.guardian().path(), "the adapter shares the classic system");
  assert!(Arc::ptr_eq(&seen, &system.to_typed().expect("the adapter exists")));
  drop(seen);
  system.close().expect("close");
}

/// The actors ask at the same time. They share one adapter, and it goes with the system.
#[test]
fn concurrent_first_accesses_share_one_adapter_that_ends_with_the_system() {
  const ACTORS: usize = 4;
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ClassicActorSystem::with_setup("LazyTypedSystemConcurrent", boundary, setup(dispatchers()));
  let gate = Arc::new(Barrier::new(ACTORS));
  let (token, (tell, told)) = (Arc::new(()), mpsc::channel());
  // Each actor waits at the gate on a thread of its own.
  let props: Props = DispatcherSelector::blocking().into();
  for _ in 0..ACTORS {
    let behavior = reports_its_system(Arc::clone(&gate), tell.clone(), Arc::clone(&token));
    let _actor = system.actor_of(PropsAdapter::props(behavior, &props));
  }
  let seen: Vec<_> = (0..ACTORS).map(|_| receive(&told)).collect();
  let converted = system.to_typed().expect("the adapter exists");
  assert!(seen.iter().all(|got| Arc::ptr_eq(got, &converted)), "one adapter");

  let adapter: Weak<ActorSystem<Infallible>> = Arc::downgrade(&converted);
  let held = Arc::downgrade(&token);
  drop((seen, converted, token));
  assert!(adapter.upgrade().is_some(), "the running system keeps its adapter");
  system.close().expect("close");
  drop(system);
  let limit = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(10));
  // A thread of the pool may still be putting away its last run.
  while (adapter.strong_count(), held.strong_count()) != (0, 0) && Instant::now() < limit {
    thread::yield_now();
  }
  assert!(adapter.upgrade().is_none(), "the adapter ends with the system");
  assert!(held.upgrade().is_none(), "the actors are released");
}
