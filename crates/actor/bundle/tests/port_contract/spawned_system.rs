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

//! What `spawn_system` adds to a system on Tokio: its handle, which ends the system and joins the
//! driver. `tokio_system.rs` has the tests of the systems themselves.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::spawn_system;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::timeout;

const SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);

// A factor below 1 must not shrink the wait under the work of the shutdown.
fn upper_bound(limit: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(limit).max(limit)
}

#[test]
fn shutdown_completes_two_termination_observers() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
  let (running, (system_observer, first_callback, second_callback)) =
    spawn_system(runtime.handle(), "TokioObservers", ActorSystemSetup::empty(), |system| {
      let system_observer = system.when_terminated();
      let (first_tx, first_rx) = oneshot::channel();
      let (second_tx, second_rx) = oneshot::channel();
      system
        .register_on_termination(move || {
          first_tx.send(()).expect("the test receives the first callback");
        })
        .expect("a live system accepts the first termination callback");
      system
        .register_on_termination(move || {
          second_tx.send(()).expect("the test receives the second callback");
        })
        .expect("a live system accepts the second termination callback");
      (system_observer, first_rx, second_rx)
    });
  let handle_observer = running.when_terminated();
  let system_probe = system_observer.clone();
  let handle_probe = handle_observer.clone();
  let limit = upper_bound(SHUTDOWN_LIMIT);

  runtime.block_on(async {
    timeout(limit, running.shutdown()).await.expect("shutdown completes within the limit").expect("the driver joins");
    timeout(limit, system_observer).await.expect("the system observer completes");
    timeout(limit, handle_observer).await.expect("the handle observer completes");
    first_callback.await.expect("the first callback receives the send");
    second_callback.await.expect("the second callback receives the send");
  });
  assert!(system_probe.is_completed(), "the system observer completes after shutdown");
  assert!(handle_probe.is_completed(), "the handle observer completes after shutdown");
}

struct CountsItsStop(Arc<AtomicUsize>);

impl Actor for CountsItsStop {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

#[test]
fn shutdown_answers_with_the_end_of_the_root_guardian_once_every_actor_has_stopped() {
  for (actors, asked_before) in [(0, false), (1, false), (4, false), (4, true)] {
    let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
    let stopped = Arc::new(AtomicUsize::new(0));
    let (running, terminated) = spawn_system(runtime.handle(), "TokioEnd", ActorSystemSetup::empty(), |system| {
      for _ in 0..actors {
        let stopped = Arc::clone(&stopped);
        system.actor_of(Props::new(move || CountsItsStop(Arc::clone(&stopped))));
      }
      system.run_until_idle();
      if asked_before {
        system.terminate();
      }
      system.when_terminated()
    });

    let end = runtime
      .block_on(async { timeout(upper_bound(SHUTDOWN_LIMIT), running.shutdown()).await })
      .expect("shutdown completes within the limit")
      .expect("the driver joins");

    let case = format!("{actors} actors, termination asked for before: {asked_before}");
    assert_eq!(end.target().path().to_string(), "fraktor://TokioEnd/", "{case}");
    assert_eq!(terminated.result(), Some(end), "{case}");
    assert_eq!(stopped.load(Ordering::Acquire), actors, "{case}");
  }
}
