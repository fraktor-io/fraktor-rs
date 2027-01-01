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

//! A work pulling producer controller that stops while two workers have not confirmed a message whose
//! drop panics (#4089). A second panic while the first one unwinds would abort the process, so the case
//! runs in a child process. Pekko leaves the messages to the garbage collector.

use std::{
  env,
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_typed_kernel::{
  delivery::{
    work_pulling_producer_controller::{RequestNext, WorkPullingProducerController, WorkerStats},
    ConsumerController,
  },
  receptionist::{Receptionist, ServiceKey},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const IN_CHILD: &str = "FRAKTOR_WORK_PULLING_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("work_pulling_drop_test::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

#[derive(Clone, Debug, Default)]
struct Drops {
  armed: Arc<AtomicBool>,
  count: Arc<AtomicUsize>,
}

/// A message whose drop panics once it is armed.
#[derive(Clone, Debug)]
struct Held(Drops);

impl Drop for Held {
  fn drop(&mut self) {
    if self.0.armed.load(Ordering::SeqCst) {
      self.0.count.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of a message panics (expected)");
    }
  }
}

#[test]
fn unconfirmed_messages_of_two_workers() {
  in_a_child_process("unconfirmed_messages_of_two_workers", || {
    let drops = Drops::default();
    let mut kit = ActorTestKit::new("WorkPullingDrop");
    let key = ServiceKey::<ConsumerController<Held>>::new("worker");
    let controller = kit.spawn(WorkPullingProducerController::create("p-1", key.clone()));
    let producer = kit.create_test_probe::<RequestNext<Held>>();
    controller.tell(WorkPullingProducerController::start(producer.actor_ref().clone()));
    let workers = [(); 2].map(|()| kit.create_test_probe::<ConsumerController<Held>>());
    for worker in &workers {
      kit.system().receptionist().tell(Receptionist::register(&key, worker.actor_ref().clone()));
    }
    let stats = kit.create_test_probe::<WorkerStats>();
    stats.await_assert_default(|| {
      controller.tell(WorkPullingProducerController::get_worker_stats(stats.actor_ref().clone()));
      assert_eq!(stats.receive_message().number_of_workers, 2);
    });
    // Each worker takes one message, because none of them asks for another one.
    for _ in &workers {
      producer.receive_message().send_next_to.tell(Held(drops.clone()));
    }
    let received = workers.each_ref().map(|worker| worker.receive_message());

    drops.armed.store(true, Ordering::SeqCst);
    kit.stop(&controller);

    assert!(drops.count.load(Ordering::SeqCst) >= 2, "the messages of both workers go with the controller");
    drops.armed.store(false, Ordering::SeqCst);
    drop(received);
    kit.shutdown_test_kit();
  });
}
