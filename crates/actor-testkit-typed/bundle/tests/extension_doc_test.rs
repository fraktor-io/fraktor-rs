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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/extensions/ExtensionDocTest.java`.
//!
//! Upstream only compiles its methods. The port runs them on a real system.
//! Upstream's `executeQuery` throws because the sample has no database; here
//! it records the query, so that the test can read which connection ran it.

use std::{
  convert::Infallible,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  extension::{Extension, ExtensionId},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `ExpensiveDatabaseConnection` (ExtensionDocTest.java:27-32).
#[derive(Default)]
struct ExpensiveDatabaseConnection {
  queries: Mutex<Vec<String>>,
}

impl ExpensiveDatabaseConnection {
  fn execute_query(&self, query: &str) {
    self.queries.lock().expect("lock queries").push(query.to_owned());
  }

  fn queries(&self) -> Vec<String> {
    self.queries.lock().expect("lock queries").clone()
  }
}

/// `DatabaseConnectionPool` (ExtensionDocTest.java:37-71).
struct DatabaseConnectionPool {
  connection: ExpensiveDatabaseConnection,
}

impl Extension for DatabaseConnectionPool {}

impl DatabaseConnectionPool {
  fn connection(&self) -> &ExpensiveDatabaseConnection {
    &self.connection
  }
}

/// `DatabaseConnectionPool.Id` (ExtensionDocTest.java:40-55), whose static
/// `get` is `ExtensionId::get`.
struct DatabaseConnectionPoolId;

impl ExtensionId for DatabaseConnectionPoolId {
  type Ext = DatabaseConnectionPool;

  // called once per ActorSystem
  fn create_extension(&self, _system: &ActorSystem<Infallible>) -> Result<DatabaseConnectionPool, ExtensionError> {
    Ok(DatabaseConnectionPool { connection: ExpensiveDatabaseConnection::default() })
  }
}

/// `DatabasePool` (ExtensionDocSpec.scala:45-51), which `ExtensionDocTest`
/// imports.
struct DatabasePool;

impl Extension for DatabasePool {}

/// The companion object of `DatabasePool` (ExtensionDocSpec.scala:34-40).
struct DatabasePoolId;

impl ExtensionId for DatabasePoolId {
  type Ext = DatabasePool;

  fn create_extension(&self, _system: &ActorSystem<Infallible>) -> Result<DatabasePool, ExtensionError> {
    Ok(DatabasePool)
  }
}

/// `initialBehavior` (ExtensionDocTest.java:75-77).
fn initial_behavior() -> Behavior<()> {
  Behaviors::empty()
}

/// The behavior that `usage` sets up; it tells `started` once it ran the query.
fn usage(started: ActorRef<()>) -> Behavior<()> {
  Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let system = context.system().as_typed_system().expect("the actor runs in a live system");
    DatabaseConnectionPoolId.get(&system).expect("the pool is created").connection().execute_query("insert into...");
    started.tell(());
    initial_behavior()
  })
}

// `usage` (ExtensionDocTest.java:79-89).
#[test]
fn usage_shares_one_connection_pool_between_the_actors_of_a_system() {
  let kit = ActorTestKit::new("ExtensionDocTest");
  let other_kit = ActorTestKit::new("ExtensionDocTest-other");
  assert!(!kit.system().has_extension(&DatabaseConnectionPoolId), "the first use creates the pool");
  let started = kit.create_test_probe::<()>();

  kit.spawn(usage(started.actor_ref().clone()));
  kit.spawn(usage(started.actor_ref().clone()));
  started.receive_messages(2);

  let queries = |kit: &ActorTestKit| {
    DatabaseConnectionPoolId.get(kit.system()).expect("the pool is created").connection().queries()
  };
  assert_eq!(queries(&kit), ["insert into...", "insert into..."]);
  assert!(queries(&other_kit).is_empty(), "each system has a pool of its own");
}

// `checkScalaExtension` (ExtensionDocTest.java:91-94).
#[test]
fn check_scala_extension_gets_the_instance_of_the_system() {
  let kit = ActorTestKit::new("ExtensionDocTest");
  let pool = DatabasePoolId.get(kit.system()).expect("the pool is created");
  let applied = DatabasePoolId.apply(kit.system()).expect("the pool is created");
  assert!(Arc::ptr_eq(&pool, &applied), "get is apply (ExtensionDocSpec.scala:39)");
}
