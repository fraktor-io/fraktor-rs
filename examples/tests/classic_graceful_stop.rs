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
//! Checks that the coordinator refuses jobs while it shuts down and stops only after its worker.

use std::{
  mem,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, ActorIdentity, Identify, Props},
  message::Message,
  pattern::graceful_stop_with,
};
use fraktor_examples::classic_graceful_stop::{Coordinator, Shutdown};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct CoordinatorWorld {
  system: ActorSystem,
  coordinator: ActorRef,
  probe: ActorRef,
  replies: Arc<Mutex<Vec<Message>>>,
}

impl CoordinatorWorld {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let probe = system.function_ref("probe", {
      let replies = Arc::clone(&replies);
      move |_, message| replies.lock().unwrap().push(message)
    });
    let coordinator =
      system.actor_of_named(Props::new(Coordinator::default), "coordinator").expect("coordinator starts");
    system.run_until_idle();
    Self { system, coordinator, probe, replies }
  }

  fn take_replies(&self) -> Vec<Message> {
    mem::take(&mut *self.replies.lock().unwrap())
  }

  fn worker(&mut self) -> ActorRef {
    self.system.actor_selection_from_string("/user/coordinator/worker").tell(Identify::new(1_u32), self.probe.clone());
    self.system.run_until_idle();
    let replies = self.take_replies();
    let identity = replies.iter().find_map(|reply| reply.downcast_ref::<ActorIdentity>()).expect("the worker answers");
    identity.actor_ref().cloned().expect("the coordinator created its worker")
  }

  fn drive_until(&mut self, condition: impl Fn(&ActorSystem) -> bool) -> bool {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    loop {
      self.system.run_until_idle();
      if condition(&self.system) {
        return true;
      }
      if Instant::now() >= deadline {
        return false;
      }
      thread::yield_now();
    }
  }

  fn terminate(mut self) {
    let _terminated = self.system.terminate();
    self.system.run_until_idle();
  }
}

fn texts(replies: &[Message]) -> Vec<&'static str> {
  replies.iter().filter_map(|reply| reply.downcast_ref::<&'static str>().copied()).collect()
}

#[test]
fn graceful_stop_refuses_late_jobs_and_completes_after_the_worker_terminates() {
  let mut world = CoordinatorWorld::new("graceful-stop-doc");
  let worker = world.worker();

  world.coordinator.tell("job", world.probe.clone());
  world.system.run_until_idle();
  assert_eq!(texts(&world.take_replies()), Vec::<&str>::new(), "a running coordinator passes the job to its worker");

  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let stopped = graceful_stop_with(&world.coordinator, timeout, Message::new(Shutdown));
  world.coordinator.tell("job", world.probe.clone());
  world.coordinator.tell("job", world.probe.clone());

  assert!(world.drive_until(|_| stopped.is_completed()), "the graceful stop completes");
  assert!(
    matches!(stopped.try_await_result(Duration::ZERO), Ok(true)),
    "the coordinator's own Terminated completes it"
  );
  assert_eq!(
    texts(&world.take_replies()),
    vec!["service unavailable, shutting down", "service unavailable, shutting down"],
    "jobs that arrive after Shutdown are refused"
  );

  let coordinator = world.coordinator.clone();
  assert!(
    world.drive_until(|system| system.is_actor_terminated(&worker) && system.is_actor_terminated(&coordinator)),
    "the worker and the coordinator have both stopped"
  );
  world.terminate();
}
