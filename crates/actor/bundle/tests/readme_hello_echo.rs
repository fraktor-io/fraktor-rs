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

//! The program the README's Usage section shows, kept as a test so that CI
//! compiles and runs it (#2161). The README block and this file must stay the
//! same.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    context.tell(&sender, message);
    Ok(())
  }
}

#[test]
fn readme_usage_echoes_its_message() {
  let mut system = ActorSystem::new("hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);

  let echo = system.actor_of_named(Props::new(|| Echo), "echo").expect("start echo");
  let reply = system
    .actor_selection(&echo.path())
    .ask("Hello, pekko!")
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"Hello, pekko!"));

  system.close().expect("close the system");
}
