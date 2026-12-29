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

//! The selection of the provider of the actor references and what goes through
//! it (#2500): `ActorSystem.scala:998-1011`,
//! `dungeon/Children.scala:59-66, 316-338`.
//!
//! Not a port of a Pekko case and not counted in the ledger.

use alloc::borrow::ToOwned;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::mem;
use std::sync::{Mutex, OnceLock};

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref_provider::{ActorOfRequest, ActorRefProvider, LocalActorRefProvider};
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::error::{ActorCreationError, ConfigurationError};
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::actor::supervision::{ActorError, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Props, ProviderSelection};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// What the provider was asked, as the path and the `local_only` flag of a
/// creation or the path of a resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Asked {
  ActorOf(String, bool),
  Resolve(String),
}

#[derive(Default)]
struct Journal {
  asked: Mutex<Vec<Asked>>,
  /// The system the provider calls again while it is asked for an actor.
  system: OnceLock<WeakActorSystem>,
}

impl Journal {
  fn note(&self, asked: Asked) {
    self.asked.lock().unwrap().push(asked);
  }

  fn take(&self) -> Vec<Asked> {
    mem::take(&mut *self.asked.lock().unwrap())
  }
}

/// Wraps the local provider, as Pekko's remote provider does.
struct RecordingProvider {
  local: LocalActorRefProvider,
  journal: Arc<Journal>,
}

fn elements(path: &ActorPath) -> String {
  format!("/{}", path.elements().join("/"))
}

impl ActorRefProvider for RecordingProvider {
  fn root_path(&self) -> &ActorPath {
    self.local.root_path()
  }

  fn default_address(&self) -> Option<&Address> {
    self.local.default_address()
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    self.local.external_address_for(address)
  }

  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError> {
    self.journal.note(Asked::ActorOf(elements(request.path()), request.is_local_only()));
    if let Some(system) = self.journal.system.get() {
      // Takes the locks of the system and of the parent, and creates a sibling.
      // It would never return if one of them was held.
      let supervisor = request.supervisor();
      assert_eq!(&self.local.resolve_actor_ref(&supervisor.path()), supervisor);
      if request.path().name() == "outer" {
        let strategy = SupervisorStrategy::default_strategy();
        system.try_spawn_child(supervisor, Props::new(|| Parent), Some("inner"), strategy)?;
      }
    }
    if request.path().name() == "refused" {
      return Err(ConfigurationError::new(String::from("no place for it")).into());
    }
    self.local.actor_of(request)
  }

  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    self.journal.note(Asked::Resolve(elements(path)));
    self.local.resolve_actor_ref(path)
  }

  fn root_guardian_at(&self, address: &Address) -> ActorRef {
    self.local.root_guardian_at(address)
  }

  fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    self.local.resolve_actor_ref_str(path)
  }
}

struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(name) = message.downcast_ref::<&'static str>() {
      context.actor_of(Props::new(|| Parent), name)?;
    }
    Ok(())
  }
}

fn setup(bootstrap: BootstrapSetup) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(bootstrap)
}

fn recording_setup(selection: ProviderSelection, journal: &Arc<Journal>) -> ActorSystemSetup {
  let journal = Arc::clone(journal);
  let factory = move |local: LocalActorRefProvider| {
    let provider: Arc<dyn ActorRefProvider> = Arc::new(RecordingProvider { local, journal: Arc::clone(&journal) });
    Ok(provider)
  };
  setup(BootstrapSetup::new().with_actor_ref_provider_factory(selection, Arc::new(factory)))
}

fn recorded_system(name: &str) -> (ActorSystem, Arc<Journal>) {
  let journal = Arc::new(Journal::default());
  let setup = recording_setup(ProviderSelection::Custom(String::from("recording")), &journal);
  let system = ActorSystem::try_with_setup(name, Arc::new(ChannelBoundary::new()), setup).expect("the system starts");
  (system, journal)
}

fn start(bootstrap: BootstrapSetup) -> Result<ActorSystem, ConfigurationError> {
  ActorSystem::try_with_setup("ProviderChoice", Arc::new(ChannelBoundary::new()), setup(bootstrap))
}

#[test]
fn a_selection_without_a_factory_fails_the_start_and_is_named() {
  for (selection, name) in [
    (ProviderSelection::Remote, "Remote [org.apache.pekko.remote.RemoteActorRefProvider]"),
    (ProviderSelection::Cluster, "Cluster [org.apache.pekko.cluster.ClusterActorRefProvider]"),
    (ProviderSelection::Custom(String::from("foo")), "Custom(\"foo\") [foo]"),
  ] {
    let refused =
      start(BootstrapSetup::new().with_actor_ref_provider(selection)).map(|system| system.name().to_owned());
    let error = refused.expect_err("a system must not fall back to the local provider");
    assert!(error.to_string().contains(name), "{error}");
  }
}

#[test]
fn a_factory_serves_only_the_selection_it_was_given_for() {
  let journal = Arc::new(Journal::default());
  let given = recording_setup(ProviderSelection::Remote, &journal);
  let given = given.get::<BootstrapSetup>().expect("the setup is there").clone();
  let kept = given.clone().with_actor_ref_provider(ProviderSelection::Remote);
  assert!(kept.actor_ref_provider_factory().is_some());
  assert!(start(kept).is_ok());
  let other = given.with_actor_ref_provider(ProviderSelection::Cluster);
  let error = start(other).map(|system| system.name().to_owned()).expect_err("the factory is for another selection");
  assert!(error.to_string().contains("Cluster"), "{error}");
}

#[test]
fn the_failure_of_a_factory_fails_the_start() {
  let factory = |_: LocalActorRefProvider| -> Result<Arc<dyn ActorRefProvider>, ConfigurationError> {
    Err(ConfigurationError::new(String::from("no transport")))
  };
  let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory));
  let error = start(bootstrap).map(|system| system.name().to_owned()).expect_err("the factory fails");
  assert_eq!(error, ConfigurationError::new(String::from("no transport")));
}

#[test]
fn the_local_provider_is_the_default() {
  for bootstrap in [BootstrapSetup::new(), BootstrapSetup::new().with_actor_ref_provider(ProviderSelection::Local)] {
    let mut system = start(bootstrap).expect("the system starts");
    let actor = system.actor_of(Props::new(|| Parent));
    assert_eq!(system.resolve_actor_ref(&actor.path()), actor);
  }
}

#[test]
fn creations_and_resolutions_go_through_the_provider() {
  let (mut system, journal) = recorded_system("Recorded");
  let started = journal.take();
  assert!(!started.is_empty(), "the loggers are created through the provider");
  for asked in started {
    assert!(matches!(&asked, Asked::ActorOf(path, true) if path.starts_with("/system/")), "{asked:?}");
  }

  let top = system.actor_of_named(Props::new(|| Parent), "top").expect("a top-level actor");
  let service = system.system_actor_of(Props::new(|| Parent), "service").expect("a system actor");
  system.run_until_idle();
  top.tell("child", top.no_sender());
  // Only the direct children of `/system` are services of the system
  // (`dungeon/Children.scala:59-62`).
  service.tell("part", service.no_sender());
  system.run_until_idle();
  let created = journal.take();
  assert_eq!(created.len(), 4, "{created:?}");
  for asked in [
    Asked::ActorOf("/user/top".into(), false),
    Asked::ActorOf("/system/service".into(), true),
    Asked::ActorOf("/user/top/child".into(), false),
    Asked::ActorOf("/system/service/part".into(), false),
  ] {
    assert!(created.contains(&asked), "{asked:?} is missing in {created:?}");
  }

  let weak = system.downgrade();
  let spawned = weak.spawn_child(&top, Props::new(|| Parent), Some("spawned"), SupervisorStrategy::default_strategy());
  assert_eq!(journal.take(), [Asked::ActorOf("/user/top/spawned".into(), false)]);
  assert_eq!(system.resolve_actor_ref(&spawned.path()), spawned);
  assert_eq!(weak.resolve_actor_ref(&spawned.path()), spawned);
  assert_eq!(journal.take(), [Asked::Resolve("/user/top/spawned".into()), Asked::Resolve("/user/top/spawned".into())]);
}

#[test]
fn a_provider_may_call_the_system_while_it_creates_an_actor() {
  let (mut system, journal) = recorded_system("Reentrant");
  assert!(journal.system.set(system.downgrade()).is_ok());
  journal.take();
  let top = system.actor_of_named(Props::new(|| Parent), "outer").expect("a top-level actor");
  system.run_until_idle();
  assert_eq!(
    journal.take(),
    [Asked::ActorOf("/user/outer".into(), false), Asked::ActorOf("/user/inner".into(), false)]
  );
  top.tell("outer", top.no_sender());
  system.run_until_idle();
  assert_eq!(
    journal.take(),
    [Asked::ActorOf("/user/outer/outer".into(), false), Asked::ActorOf("/user/outer/inner".into(), false)]
  );
}

#[test]
fn the_system_checks_the_name_first_and_frees_it_when_the_provider_refuses() {
  let (mut system, journal) = recorded_system("Names");
  system.actor_of_named(Props::new(|| Parent), "taken").expect("a free name");
  journal.take();
  assert!(matches!(system.actor_of_named(Props::new(|| Parent), "taken"), Err(ActorCreationError::InvalidName(_))));
  assert!(matches!(system.actor_of_named(Props::new(|| Parent), "%"), Err(ActorCreationError::InvalidName(_))));
  assert_eq!(journal.take(), [], "a refused name never reaches the provider");
  for _ in 0..2 {
    let refused = system.actor_of_named(Props::new(|| Parent), "refused");
    assert!(matches!(refused, Err(ActorCreationError::Configuration(_))), "{refused:?}");
  }
  assert_eq!(journal.take().len(), 2);
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.actor_of_named(Props::new(|| Parent), "late").is_err());
  assert_eq!(journal.take(), [], "a system that ends does not ask the provider");
}

#[test]
fn the_local_provider_answers_with_the_address_of_the_system() {
  let answers = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&answers);
  let factory = move |local: LocalActorRefProvider| {
    let own = local.default_address().expect("a local provider has its address").clone();
    let foreign = Address::new("fraktor", "Elsewhere");
    *slot.lock().unwrap() = Some((
      local.root_path().to_string(),
      own == *local.root_path().root().address(),
      local.external_address_for(&own) == Some(own),
      local.external_address_for(&foreign),
    ));
    let provider: Arc<dyn ActorRefProvider> = Arc::new(local);
    Ok(provider)
  };
  let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Local, Arc::new(factory));
  assert!(start(bootstrap).is_ok());
  let expected = ("fraktor://ProviderChoice/".to_owned(), true, true, None);
  assert_eq!(answers.lock().unwrap().take(), Some(expected));
}
