// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/extensions/ExtensionDocSpec.scala`.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::actor_system::ActorSystem;
use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_actor_typed::context::ActorContext;
use fraktor_actor_typed::extension::{Extension, ExtensionId, TypedExtensionsSetup};

struct DatabasePool(Mutex<Vec<String>>);
impl Extension for DatabasePool {}

struct DatabasePoolId;
impl ExtensionId for DatabasePoolId {
  type Ext = DatabasePool;
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<DatabasePool, ExtensionError> {
    Ok(DatabasePool(Mutex::new(Vec::new())))
  }
}

fn initial_behavior() -> Behavior<()> {
  Behaviors::setup(|ctx: &mut dyn ActorContext<()>| {
    let typed = ctx.system().as_typed_system().expect("live typed system");
    DatabasePoolId
      .apply(&typed)
      .expect("database pool")
      .0
      .lock()
      .expect("queries")
      .push(String::from("insert into..."));
    Behaviors::empty()
  })
}

#[test]
fn extension_doc_example_shares_database_pool_across_behaviors() {
  let setup = ActorSystemSetup::empty().with_setup(TypedExtensionsSetup::new().with_extension(DatabasePoolId));
  let mut sys =
    ActorSystem::with_setup(initial_behavior(), "ExtensionDocSpec", Arc::new(ChannelBoundary::new()), setup);
  sys.run_until_idle();
  let pool = DatabasePoolId.get(&sys).expect("database pool");
  assert_eq!(*pool.0.lock().expect("queries"), vec![String::from("insert into...")]);
  sys.close().expect("close");
}
