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

//! `ClassicActorSystemProvider` (#1881) reached from a classic and from a
//! typed actor system.
//!
//! Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/actor/ClassicActorSystemProvider.scala`
//! is implemented by the classic `ActorSystem` (`ActorSystem.scala:1042`,
//! `classicSystem = this`) and the typed `ActorSystemAdapter`
//! (`ActorSystemAdapter.scala:67`, the adapted classic system).
//! `ExtensionId.apply(system: ClassicActorSystemProvider)`
//! (`Extension.scala:93`) registers through `classicSystem`, and libraries
//! such as `SystemMaterializer` start their actors with
//! `classicSystem.systemActorOf`. Every case goes through a function generic
//! over the provider, so both implementations are exercised by the trait.

use std::{
  ptr,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem as ClassicActorSystem,
  extension::{Extension, ExtensionError, ExtensionId},
  ClassicActorSystemProvider, Props,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};

#[derive(Debug)]
struct CountedExtension;

impl Extension for CountedExtension {}

struct CountedId {
  creations: Arc<AtomicUsize>,
}

impl CountedId {
  fn new() -> Self {
    Self { creations: Arc::new(AtomicUsize::new(0)) }
  }

  fn creations(&self) -> usize {
    self.creations.load(Ordering::SeqCst)
  }
}

impl ExtensionId for CountedId {
  type Ext = CountedExtension;

  fn create_extension(&self, _system: &mut ClassicActorSystem) -> Result<CountedExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    Ok(CountedExtension)
  }
}

#[derive(Debug)]
struct FailingExtension;

impl Extension for FailingExtension {}

struct FailingId {
  creations: Arc<AtomicUsize>,
}

impl ExtensionId for FailingId {
  type Ext = FailingExtension;

  fn create_extension(&self, _system: &mut ClassicActorSystem) -> Result<FailingExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    Err(ExtensionError::new("TestException", "creation fails"))
  }
}

fn classic_system(name: &str) -> ClassicActorSystem {
  ClassicActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn typed_system(name: &str) -> ActorSystem<()> {
  ActorSystem::new(Behaviors::empty::<()>(), name, Arc::new(ChannelBoundary::new()))
}

fn registers_once_and_looks_up<P: ClassicActorSystemProvider>(provider: &mut P) {
  let id = CountedId::new();
  assert!(provider.classic_system().extension(&id).is_err(), "nothing is registered before the first request");

  let first = id.get(provider).expect("the first request creates the extension");
  let second = id.get(provider).expect("a later request returns the same extension");
  assert!(Arc::ptr_eq(&first, &second), "the registry keeps one instance per id");
  assert_eq!(id.creations(), 1);

  let looked_up = provider.classic_system().extension(&id).expect("the registered extension is found");
  assert!(Arc::ptr_eq(&first, &looked_up));
  let direct = provider.classic_system_mut().register_extension(&id).expect("the classic entry answers the same");
  assert!(Arc::ptr_eq(&first, &direct));
  assert_eq!(id.creations(), 1);
}

fn keeps_a_failed_creation<P: ClassicActorSystemProvider>(provider: &mut P) {
  let id = FailingId { creations: Arc::new(AtomicUsize::new(0)) };
  let error = id.get(provider).expect_err("the creation fails");
  let again = id.get(provider).expect_err("the kept failure is returned");
  assert_eq!(error, again);
  assert_eq!(id.creations.load(Ordering::SeqCst), 1, "a failed creation is not retried");
  assert_eq!(provider.classic_system().extension(&id).expect_err("the lookup returns the failure"), error);
}

fn starts_system_actors<P: ClassicActorSystemProvider>(provider: &mut P) {
  let system = provider.classic_system_mut();
  let actor = system.system_actor_of(Props::empty(), "materializer").expect("a live system takes a system actor");
  assert_eq!(actor.path().to_string(), format!("fraktor://{}/system/materializer", system.name()));
  assert!(system.system_actor_of(Props::empty(), "materializer").is_err(), "a taken name is refused");
}

fn refuses_system_actors_after_termination<P: ClassicActorSystemProvider>(provider: &mut P) {
  let uid = provider.classic_system().uid();
  let id = CountedId::new();
  let registered = id.get(provider).expect("registered before termination");

  let _termination = provider.classic_system_mut().terminate();
  provider.classic_system_mut().run_until_idle();
  assert!(provider.classic_system().is_terminated());
  assert_eq!(provider.classic_system().uid(), uid, "the provider still answers the same system");

  assert!(
    provider.classic_system_mut().system_actor_of(Props::empty(), "late").is_err(),
    "a terminated system refuses system actors"
  );
  let after = provider.classic_system().extension(&id).expect("registered extensions stay readable");
  assert!(Arc::ptr_eq(&registered, &after));
  assert_eq!(id.creations(), 1);
}

#[test]
fn classic_system_answers_itself() {
  let system = classic_system("ProviderClassicItself");
  assert!(ptr::eq(system.classic_system(), &system));
}

#[test]
fn typed_system_answers_the_classic_system_it_was_created_around() {
  let mut system = typed_system("ProviderTypedBacking");
  let backing: *const ClassicActorSystem = system.classic();
  assert!(ptr::eq(system.classic_system(), backing));
  assert!(ptr::eq(system.classic_system_mut(), backing));
  assert_eq!(system.classic_system().name(), "ProviderTypedBacking");
}

#[test]
fn classic_and_typed_systems_have_registries_of_their_own() {
  let mut classic = classic_system("ProviderOwnRegistryClassic");
  let mut typed = typed_system("ProviderOwnRegistryTyped");
  let id = CountedId::new();
  let from_classic = id.get(&mut classic).expect("created in the classic system");
  let from_typed = id.get(&mut typed).expect("created in the typed system");
  assert!(!Arc::ptr_eq(&from_classic, &from_typed), "each system creates its own instance");
  assert_eq!(id.creations(), 2);
}

#[test]
fn classic_system_registers_an_extension_once_through_the_provider() {
  registers_once_and_looks_up(&mut classic_system("ProviderRegisterClassic"));
}

#[test]
fn typed_system_registers_an_extension_once_through_the_provider() {
  registers_once_and_looks_up(&mut typed_system("ProviderRegisterTyped"));
}

#[test]
fn classic_system_keeps_a_failed_creation_through_the_provider() {
  keeps_a_failed_creation(&mut classic_system("ProviderFailClassic"));
}

#[test]
fn typed_system_keeps_a_failed_creation_through_the_provider() {
  keeps_a_failed_creation(&mut typed_system("ProviderFailTyped"));
}

#[test]
fn classic_system_starts_system_actors_through_the_provider() {
  starts_system_actors(&mut classic_system("ProviderSystemActorClassic"));
}

#[test]
fn typed_system_starts_system_actors_through_the_provider() {
  starts_system_actors(&mut typed_system("ProviderSystemActorTyped"));
}

#[test]
fn classic_system_refuses_system_actors_after_termination() {
  refuses_system_actors_after_termination(&mut classic_system("ProviderTerminatedClassic"));
}

#[test]
fn typed_system_refuses_system_actors_after_termination() {
  refuses_system_actors_after_termination(&mut typed_system("ProviderTerminatedTyped"));
}
