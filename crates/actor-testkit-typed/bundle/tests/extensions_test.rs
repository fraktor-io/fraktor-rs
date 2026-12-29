// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/ExtensionsTest.java`.
//!
//! `TypedExtensionsSetup::with_extension` stands for the class name in the
//! list `pekko.actor.typed.extensions`, as in the port of `ExtensionsSpec`.

use std::convert::Infallible;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, setup::ActorSystemSetup};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::Behaviors,
  extension::{Extension, ExtensionId, ExtensionSetup, TypedExtensionsSetup},
};

/// `MyExtImpl` and its subclass `MyExtImplViaSetup` (`ExtensionsTest.java:29, 50`).
#[derive(Debug, PartialEq)]
enum MyExtImpl {
  Created,
  ViaSetup,
}

impl Extension for MyExtImpl {}

/// `MyExtension` (`ExtensionsTest.java:31-48`).
struct MyExtension;

impl ExtensionId for MyExtension {
  type Ext = MyExtImpl;

  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<MyExtImpl, ExtensionError> {
    Ok(MyExtImpl::Created)
  }
}

/// `DummyExtension1` (`ExtensionsSpec.scala:33-37`).
struct DummyExtension1;

impl Extension for DummyExtension1 {}

/// The companion object of `DummyExtension1`.
struct DummyExtension1Id;

impl ExtensionId for DummyExtension1Id {
  type Ext = DummyExtension1;

  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<DummyExtension1, ExtensionError> {
    Ok(DummyExtension1)
  }
}

fn create_system(name: &str, setup: ActorSystemSetup) -> ActorSystem<()> {
  ActorSystem::with_setup(Behaviors::empty(), name, Arc::new(ChannelBoundary::new()), setup)
}

// `loadJavaExtensionsFromConfig` (`ExtensionsTest.java:58-79`)
#[test]
fn load_java_extensions_from_config() {
  let extensions = TypedExtensionsSetup::new().with_extension(MyExtension);
  let mut system = create_system("loadJavaExtensionsFromConfig", ActorSystemSetup::empty().with_setup(extensions));

  // note that this is not the intended end user way to access it
  assert!(system.has_extension(&MyExtension));

  let instance1 = MyExtension.get(&system).expect("the extension is loaded");
  let instance2 = MyExtension.get(&system).expect("the extension is loaded");
  assert!(Arc::ptr_eq(&instance1, &instance2));
  assert_eq!(*instance1, MyExtImpl::Created);

  system.close().expect("the system shuts down");
}

// `loadScalaExtension` (`ExtensionsTest.java:81-92`)
#[test]
fn load_scala_extension() {
  let mut system = create_system("loadScalaExtension", ActorSystemSetup::empty());

  let instance1 = DummyExtension1Id.get(&system).expect("the extension is created");
  let instance2 = DummyExtension1Id.get(&system).expect("the extension is created");
  assert!(Arc::ptr_eq(&instance1, &instance2));

  system.close().expect("the system shuts down");
}

// `overrideExtensionsViaActorSystemSetup` (`ExtensionsTest.java:94-112`)
#[test]
fn override_extensions_via_actor_system_setup() {
  let my_extension_setup = ExtensionSetup::new(&MyExtension, |_| Ok(MyExtImpl::ViaSetup));
  let mut system =
    create_system("overrideExtensionsViaActorSystemSetup", ActorSystemSetup::empty().with_setup(my_extension_setup));

  let instance1 = MyExtension.get(&system).expect("the setup creates the extension");
  assert_eq!(*instance1, MyExtImpl::ViaSetup);

  let instance2 = MyExtension.get(&system).expect("the setup creates the extension");
  assert!(Arc::ptr_eq(&instance1, &instance2));

  system.close().expect("the system shuts down");
}
