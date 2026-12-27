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

//! Use `ActorContext::pipe_to_self` to feed asynchronous `Future` outcomes back into
//! a typed actor's message loop while tracking in-flight operations safely in actor state.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#pipeToSelf`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_pipe_to_self`.

use std::{
  future::ready,
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_pipe_to_self::{customer_repository, Command, Customer, CustomerDataAccess, Done, UpdateFuture, UpdateResult},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

struct ValidatingCustomerDataAccess;

impl CustomerDataAccess for ValidatingCustomerDataAccess {
  fn update(&self, value: Customer) -> UpdateFuture {
    if value.name.is_empty() {
      Box::pin(ready(Err("name must not be empty".to_owned())))
    } else {
      Box::pin(ready(Ok(Done)))
    }
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-pipe-to-self", setup);
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(ValidatingCustomerDataAccess);
  let repository = kit.spawn_named(customer_repository(data_access), "customer-repository");
  let probe = kit.create_test_probe::<UpdateResult>();
  let timeout = Duration::from_secs(3);

  let customers = [
    Customer { id: "123".to_owned(), version: 1, name: "Alice".to_owned(), address: "Fairy tail road 7".to_owned() },
    Customer { id: "456".to_owned(), version: 2, name: String::new(), address: "Unknown".to_owned() },
  ];

  for customer in customers {
    repository.tell(Command::Update { value: customer, reply_to: probe.actor_ref().clone() });
    match probe.receive_message_within(timeout) {
      | UpdateResult::UpdateSuccess(id) => writeln!(out, "Update succeeded for customer {id}")?,
      | UpdateResult::UpdateFailure { id, reason } => writeln!(out, "Update failed for customer {id}: {reason}")?,
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
