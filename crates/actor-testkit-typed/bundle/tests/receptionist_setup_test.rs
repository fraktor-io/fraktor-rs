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

//! A [`ReceptionistSetup`] replaces the receptionist of a system (#2502).
//!
//! Pekko has no spec for `ReceptionistSetup` (`Receptionist.scala:465-477`). The closest case is
//! "override extensions via ActorSystemSetup" (`ExtensionsSpec.scala:237`), ported in
//! `extensions_spec.rs`.

use std::{
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Barrier, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem as ClassicActorSystem, extension::ExtensionError, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  adapter::{classic::ClassicActorSystemOps, PropsAdapter},
  behavior::{Behavior, Behaviors, Signal},
  props::Props,
  receptionist::{Receptionist, ReceptionistCommand, ReceptionistSetup, ServiceKey},
};
use fraktor_testkit_typed::{test_probe::TestProbe, TestKitSettings};

type CommandProbe = TestProbe<ReceptionistCommand>;

/// The probe that the factory of [`probe_setup`] made.
#[derive(Clone, Default)]
struct ProbeSlot(Arc<Mutex<Option<CommandProbe>>>);

impl ProbeSlot {
  fn take(&self) -> CommandProbe {
    self.0.lock().expect("no panic holds the slot").take().expect("the factory has run")
  }
}

/// Replaces the receptionist by a probe, and counts the calls of the factory.
fn probe_setup() -> (ActorSystemSetup, ProbeSlot, Arc<AtomicUsize>) {
  let (slot, calls) = (ProbeSlot::default(), Arc::new(AtomicUsize::new(0)));
  let (made, counted) = (slot.clone(), Arc::clone(&calls));
  let setup = ReceptionistSetup::new(move |system| {
    counted.fetch_add(1, Ordering::SeqCst);
    let probe = CommandProbe::named(system, "receptionist-probe");
    let receptionist = Receptionist::new(probe.actor_ref().clone());
    drop(made.0.lock().expect("no panic holds the slot").replace(probe));
    Ok(receptionist)
  });
  (ActorSystemSetup::empty().with_setup(setup), slot, calls)
}

fn classic(name: &str, setup: ActorSystemSetup) -> ClassicActorSystem {
  ClassicActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn local_receptionist_runs(system: &ClassicActorSystem) -> bool {
  let path = system.system_guardian().path().with_child("localReceptionist");
  !system.resolve_actor_ref(&path).is_terminated()
}

/// Registers itself in the receptionist of its system when it starts.
fn registers_itself(key: &ServiceKey<String>) -> Behavior<String> {
  let key = key.clone();
  Behaviors::setup(move |context| {
    context.system().receptionist().tell(Receptionist::register(&key, context.self_ref()));
    Behaviors::empty()
  })
}

#[test]
fn a_typed_system_uses_the_receptionist_of_its_setup() {
  let (setup, slot, calls) = probe_setup();
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::with_setup(Behaviors::empty::<()>(), "ReceptionistSetupTyped", boundary, setup);
  assert_eq!(calls.load(Ordering::SeqCst), 1, "the system makes its receptionist while it starts");
  let probe = slot.take();

  assert_eq!(Receptionist::get(&system).actor_ref(), probe.actor_ref());
  assert_eq!(&system.receptionist(), probe.actor_ref());
  assert!(Arc::ptr_eq(&Receptionist::get(&system), &Receptionist::get(&system)));
  assert!(!local_receptionist_runs(system.classic()), "the local receptionist does not start");
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  system.close().expect("close");
}

#[test]
fn a_system_without_the_setup_starts_the_local_receptionist() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new(Behaviors::empty::<()>(), "ReceptionistSetupAbsent", boundary);
  assert!(local_receptionist_runs(system.classic()));
  assert_eq!(system.receptionist().path().name(), "localReceptionist");
  system.close().expect("close");
}

#[test]
fn the_supplied_probe_receives_the_registration_of_an_actor() {
  let key = ServiceKey::<String>::new("service");
  let (setup, slot, _) = probe_setup();
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::with_setup(registers_itself(&key), "ReceptionistSetupProbe", boundary, setup);
  let expected = Receptionist::register(&key, system.guardian().clone());
  slot.take().expect_message(expected);
  system.close().expect("close");
}

/// Pekko throws again what the creation threw (`ExtensionsImpl.scala:114-117`).
#[test]
fn the_constructor_returns_the_error_of_the_factory_and_leaves_no_actor() {
  let (told, tells) = mpsc::channel();
  let token = Arc::new(());
  let held = Arc::downgrade(&token);
  let started = told.clone();
  let token = Mutex::new(Some(token));
  let failing = ReceptionistSetup::new(move |system| {
    let (token, stopped) = (token.lock().expect("one call").take(), told.clone());
    let helper = Behaviors::receive_signal(move |_, signal| {
      assert!(token.is_some(), "the helper holds the token");
      if matches!(signal, Signal::PostStop) {
        stopped.send("the helper stopped").expect("the test listens");
      }
      Behaviors::same::<()>()
    });
    system.system_actor_of(helper, "helper").expect("the helper starts");
    let ended = told.clone();
    let on_end = move || ended.send("the system ended").expect("the test listens");
    system.classic().register_on_termination(on_end).expect("the system runs");
    Err(ExtensionError::new("TestException", "no receptionist today"))
  });
  let guardian = Behaviors::setup(move |_| {
    started.send("the guardian started").expect("the test listens");
    Behaviors::empty::<()>()
  });
  let setup = ActorSystemSetup::empty().with_setup(failing);
  let outcome =
    ActorSystem::try_with_setup(guardian, "ReceptionistSetupFails", Arc::new(ChannelBoundary::new()), setup);

  assert_eq!(outcome.err(), Some(ExtensionError::new("TestException", "no receptionist today")));
  let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
  let ends: Vec<_> = [(); 2].map(|()| tells.recv_timeout(limit).expect("the system ends")).into();
  assert_eq!(ends, ["the helper stopped", "the system ended"]);
  assert!(tells.recv_timeout(limit).is_err(), "no actor is left that could tell anything");
  assert!(held.upgrade().is_none(), "the helper is gone");
}

#[test]
fn concurrent_first_accesses_call_the_factory_once() {
  const CALLERS: usize = 8;
  let (setup, slot, calls) = probe_setup();
  let mut system = Arc::new(classic("ReceptionistSetupConcurrent", setup));
  assert_eq!(calls.load(Ordering::SeqCst), 0, "an unprepared classic system waits for the first access");
  let gate = Arc::new(Barrier::new(CALLERS));
  let callers: Vec<_> = (0..CALLERS)
    .map(|_| {
      let (system, gate) = (Arc::clone(&system), Arc::clone(&gate));
      thread::spawn(move || {
        gate.wait();
        Receptionist::get(&*system)
      })
    })
    .collect();
  let mut got = Vec::with_capacity(CALLERS);
  for caller in callers {
    got.push(caller.join().expect("the access succeeds"));
  }
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert!(got.iter().all(|receptionist| Arc::ptr_eq(receptionist, &got[0])));
  assert_eq!(got[0].actor_ref(), slot.take().actor_ref());
  drop(got);
  Arc::get_mut(&mut system).expect("the callers have ended").close().expect("close");
}

#[test]
fn an_adapted_classic_system_uses_the_receptionist_of_its_setup() {
  let key = ServiceKey::<String>::new("service");
  let (setup, slot, calls) = probe_setup();
  let mut system = classic("ReceptionistSetupClassic", setup);
  let service = system.spawn_anonymous(registers_itself(&key), &Props::empty());
  system.run_until_idle();
  let probe = slot.take();
  probe.expect_message(Receptionist::register(&key, service));
  assert_eq!(&system.to_typed().expect("the adapter exists").receptionist(), probe.actor_ref());
  assert_eq!(Receptionist::get(&system).actor_ref(), probe.actor_ref());
  assert!(!local_receptionist_runs(&system));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  system.close().expect("close");
}

#[test]
fn a_classic_system_that_selects_the_preparation_calls_the_factory_while_it_starts() {
  let (setup, slot, calls) = probe_setup();
  let mut system = classic("ReceptionistSetupPrepared", setup.with_setup(Receptionist::preparation()));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(Receptionist::get(&system).actor_ref(), slot.take().actor_ref());
  assert!(!local_receptionist_runs(&system));
  system.close().expect("close");
}

/// The error stays, as Pekko keeps the failure of an extension (`ExtensionsImpl.scala:114-117, 137`).
#[test]
fn an_unprepared_classic_system_keeps_the_error_of_the_factory() {
  let calls = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&calls);
  let failing = ReceptionistSetup::new(move |_| {
    counted.fetch_add(1, Ordering::SeqCst);
    Err(ExtensionError::new("TestException", "no receptionist today"))
  });
  let mut system = classic("ReceptionistSetupKeepsError", ActorSystemSetup::empty().with_setup(failing));
  for _ in 0..2 {
    let access = panic::catch_unwind(AssertUnwindSafe(|| Receptionist::get(&system).actor_ref().clone()));
    let message = *access.expect_err("the access fails").downcast::<String>().expect("a text");
    assert_eq!(message, "TestException: no receptionist today");
  }
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert!(!local_receptionist_runs(&system), "no local receptionist takes the place of the failed one");
  system.close().expect("close");
}

/// The context of an actor creates the typed adapter that the factory needs (`ActorContextAdapter.scala:65`).
#[test]
fn an_actor_of_props_adapter_reaches_the_supplied_receptionist_without_a_conversion() {
  let (setup, slot, calls) = probe_setup();
  let mut system = classic("ReceptionistSetupUnconverted", setup);
  let (tell, told) = mpsc::channel();
  let asks = Behaviors::setup(move |context| {
    tell.send(context.system().receptionist()).expect("the test listens");
    Behaviors::empty::<()>()
  });
  let _actor = system.actor_of(PropsAdapter::props(asks, &Props::empty()));
  system.run_until_idle();
  let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
  let seen = told.recv_timeout(limit).expect("the actor reaches its receptionist");
  let probe = slot.take();
  assert_eq!(&seen, probe.actor_ref());

  let typed: Arc<ActorSystem<Infallible>> = system.to_typed().expect("the adapter exists");
  assert_eq!(&typed.receptionist(), probe.actor_ref());
  assert!(!local_receptionist_runs(&system));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  drop(typed);
  system.close().expect("close");
}

#[test]
fn a_closed_system_releases_the_supplied_receptionist() {
  let token = Arc::new(());
  let held = Arc::downgrade(&token);
  let token = Mutex::new(Some(token));
  let setup = ReceptionistSetup::new(move |system| {
    let token = token.lock().expect("one call").take();
    let behavior = Behaviors::receive_message(move |_: ReceptionistCommand| {
      assert!(token.is_some(), "the receptionist holds the token");
      Behaviors::same()
    });
    let actor = system.system_actor_of(behavior, "own-receptionist").expect("the actor starts");
    Ok(Receptionist::new(actor))
  });
  let boundary = Arc::new(ChannelBoundary::new());
  let setup = ActorSystemSetup::empty().with_setup(setup);
  let mut system = ActorSystem::with_setup(Behaviors::empty::<()>(), "ReceptionistSetupReleased", boundary, setup);
  let receptionist = Receptionist::get(&system);
  let extension = Arc::downgrade(&receptionist);
  drop(receptionist);
  assert!(extension.upgrade().is_some() && held.upgrade().is_some(), "the system keeps its receptionist");
  system.close().expect("close");
  drop(system);
  assert!(extension.upgrade().is_none(), "the extension is released");
  assert!(held.upgrade().is_none(), "the actor is released");
}
