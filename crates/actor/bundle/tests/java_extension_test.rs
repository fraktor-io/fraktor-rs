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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/java/org/apache/pekko/actor/JavaExtension.java
//
// Both cases of the original are ported.
//
// - `pekko.extensions = [ "...JavaExtension$TestExtensionId" ]` is the typed
//   `ExtensionStartup` handed to `ActorSystem::with_extensions`.
// - `ExtensionId.apply(system)` (create or return the existing instance) is
//   `register_extension`, and `system.extension(id)` (lookup only) is
//   `extension`.
// - The original's extensions keep the `ExtendedActorSystem` they were
//   created for and the test checks `assertSame(ext.system, system)`.
//   `ActorSystem` is not `Clone`, so the extensions keep the system's uid,
//   the random number the system draws when it starts, and the test compares
//   it with the uid of the system under test.
// - The original's static `TestExtensionProvider` and `OtherExtension.key`
//   are one instance each, used by every request; the port keeps them as one
//   `static` each.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{Extension, ExtensionError, ExtensionId, ExtensionStartup},
};

#[derive(Debug)]
struct TestExtension {
  system_uid: i64,
}

impl Extension for TestExtension {}

#[derive(Clone)]
struct TestExtensionId;

impl ExtensionId for TestExtensionId {
  type Ext = TestExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<TestExtension, ExtensionError> {
    Ok(TestExtension { system_uid: system.uid() })
  }
}

static TEST_EXTENSION_PROVIDER: TestExtensionId = TestExtensionId;

#[derive(Debug)]
struct OtherExtension {
  system_uid: i64,
}

impl Extension for OtherExtension {}

#[derive(Clone)]
struct OtherExtensionId;

impl ExtensionId for OtherExtensionId {
  type Ext = OtherExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<OtherExtension, ExtensionError> {
    Ok(OtherExtension { system_uid: system.uid() })
  }
}

/// `OtherExtension.key`.
static OTHER_EXTENSION_KEY: OtherExtensionId = OtherExtensionId;

fn java_extension_system() -> ActorSystem {
  let startup = ExtensionStartup::new().extension(TEST_EXTENSION_PROVIDER.clone());
  ActorSystem::with_extensions("JavaExtension", Arc::new(ChannelBoundary::new()), startup)
    .expect("a system listing TestExtensionId starts")
}

// "mustBeAccessible"
#[test]
fn must_be_accessible() {
  let mut system = java_extension_system();

  assert!(system.has_extension(&TEST_EXTENSION_PROVIDER));
  let looked_up = system.extension(&TEST_EXTENSION_PROVIDER).expect("a listed extension is created at startup");
  assert_eq!(looked_up.system_uid, system.uid());
  let applied = system.register_extension(&TEST_EXTENSION_PROVIDER).expect("apply returns the listed extension");
  assert_eq!(applied.system_uid, system.uid());

  system.terminate();
}

// "mustBeAdHoc"
#[test]
fn must_be_ad_hoc() {
  let mut system = java_extension_system();

  let applied = system.register_extension(&OTHER_EXTENSION_KEY).expect("apply creates an unlisted extension");
  assert_eq!(applied.system_uid, system.uid());

  system.terminate();
}
