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

//! Pekko keys its extensions by the id itself (`ActorSystem.scala:1208-1252`), so two
//! ids of one class are two extensions. Ids of one type are told apart here by
//! `ExtensionId::instance_name`.

use std::sync::Arc as StdArc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::sync::Arc;

#[derive(Debug)]
struct Named(String);

impl Extension for Named {}

#[derive(Clone)]
struct NamedId(&'static str);

impl ExtensionId for NamedId {
  type Ext = Named;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Named, ExtensionError> {
    if self.0 == "broken" {
      return Err(ExtensionError::new("Broken", "never made"));
    }
    Ok(Named(self.0.to_owned()))
  }

  fn instance_name(&self) -> &str {
    self.0
  }
}

#[test]
fn ids_of_one_type_are_told_apart_by_their_name() {
  let mut system = ActorSystem::new("NamedExtension", StdArc::new(ChannelBoundary::new()));
  let first = system.register_extension(&NamedId("first")).expect("the first is made");
  assert!(!system.has_extension(&NamedId("second")), "the first is not the second");

  let second = system.register_extension(&NamedId("second")).expect("the second is made");
  assert_eq!((first.0.as_str(), second.0.as_str()), ("first", "second"));

  let again = system.register_extension(&NamedId("first")).expect("the first is there");
  assert!(Arc::ptr_eq(&first, &again), "an equal name is the same extension");
  system.terminate();
}

#[test]
fn a_failure_is_kept_for_its_own_name_only() {
  let mut system = ActorSystem::new("NamedExtension", StdArc::new(ChannelBoundary::new()));
  for _ in 0..2 {
    let failure = system.register_extension(&NamedId("broken")).expect_err("this one fails");
    assert_eq!(failure.message(), "never made");
  }
  assert!(system.register_extension(&NamedId("sound")).is_ok());
  system.terminate();
}
