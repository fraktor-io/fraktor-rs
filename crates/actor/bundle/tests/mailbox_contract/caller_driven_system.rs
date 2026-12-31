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

//! A system without threads of its own, which the replays leave out.

use std::{
  result,
  sync::{
    mpsc::{self, RecvTimeoutError, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct Telling(Sender<()>);

impl Actor for Telling {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    match self.0.send(()) {
      | Ok(()) | Err(_) => {},
    }
    Ok(())
  }
}

/// Shows two things: such a system does not keep the promise that a sent message is handled without
/// a call that drives the system, and the wait of the replays is no such call.
#[test]
fn a_system_without_threads_handles_a_message_only_when_its_caller_drives_it() {
  let (sender, handled) = mpsc::channel();
  let mut system = ActorSystem::new("caller-driven", Arc::new(ChannelBoundary::new()));
  let actor = system.actor_of(Props::new(move || Telling(sender.clone())));
  actor.tell("work", actor.no_sender());

  let wait = TestTimeFactor::from_env().dilated(Duration::from_millis(200));
  assert_eq!(handled.recv_timeout(wait), Err(RecvTimeoutError::Timeout));

  system.run_until_idle();
  assert_eq!(handled.try_recv(), Ok(()));
}
