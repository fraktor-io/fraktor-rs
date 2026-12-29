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

use core::any::Any;
use core::num::NonZeroUsize;
use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;

use super::test_actor_ref_impl::StartSystem;
use super::TestActorRef;
use crate::event_filter::EventFilter;
use crate::fraktorspec::FraktorSpec;
use crate::test_kit_extension::TestKitSettings;

use core::any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RestartingActor {
  counter: i64,
  post_restart_called: bool,
}

impl Actor for RestartingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "expected");
    if let Some(value) = message.downcast_ref::<i64>() {
      self.counter += value;
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restart_called = true;
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.clone()))
  }
}

#[test]
fn p3_reads_and_handle_state_across_restarts() {
  let mut spec = FraktorSpec::new("TestActorRefRestarts");
  let sender = spec.test_actor();
  let reference = TestActorRef::new(spec.system_mut(), RestartingActor::default);
  let handle = &reference.handle;
  let failure = EventFilter::typed(any::type_name::<&str>()).with_message("expected").with_occurrences(1);

  assert_eq!(handle.generation(), 0);
  assert_eq!(handle.processed_sequence(), 0);
  // The default strategy restarts after a behaviour failure without a retry limit.
  for (index, numbers) in [&[5i64][..], &[2, -5], &[3, 4, 4]].into_iter().enumerate() {
    let restart = index as u64 + 1;
    for &number in numbers {
      reference.tell(number, sender.clone());
    }
    let before = reference.underlying_snapshot::<RestartingActor>();
    assert_eq!(before.counter, numbers.iter().sum::<i64>(), "before restart {restart}");
    let sequence = handle.processed_sequence();
    assert_eq!(sequence, 2 * restart - 1, "probe before restart {restart}");
    let generation = handle.generation();

    failure.intercept(spec.system_mut(), || reference.tell("boom", sender.clone()));
    assert_eq!(handle.generation(), generation + 1, "generation after restart {restart}");
    // Check before a fresh probe can hide a sequence reset during restart.
    assert_eq!(handle.processed_sequence(), sequence, "sequence after restart {restart}");

    let after = reference.underlying_snapshot::<RestartingActor>();
    assert_eq!(after, RestartingActor { counter: 0, post_restart_called: true }, "snapshot after restart {restart}");
    assert_eq!(handle.processed_sequence(), sequence + 1, "probe after restart {restart}");
  }
  spec.terminate();
}

fn system_with_pooled_default_dispatcher(name: &str) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

struct ShortStartTimeoutSystem<'a> {
  system: &'a mut ActorSystem,
  timeout: Duration,
}

impl StartSystem for ShortStartTimeoutSystem<'_> {
  fn weak_system(&self) -> WeakActorSystem {
    self.system.downgrade()
  }

  fn dead_letters_ref(&self) -> ActorRef {
    self.system.dead_letters()
  }

  fn start_timeout(&self) -> Option<Duration> {
    Some(self.timeout)
  }

  fn guardian_ref(&self) -> Option<ActorRef> {
    Some(self.system.guardian())
  }
}

#[test]
fn wait_for_start_times_out_within_default_timeout_when_pooled_factory_blocks() {
  let mut system = system_with_pooled_default_dispatcher("TestActorRefBlockedFactory");
  let settings = TestKitSettings::from_system(&system);
  let timeout = settings.dilated(Duration::from_millis(100));
  let entered_timeout = settings.dilated(Duration::from_secs(2));
  let done_timeout = timeout + settings.dilated(Duration::from_secs(1));
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let release_rx = Arc::new(Mutex::new(release_rx));

  let (done_tx, done_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let props = Props::new(move || {
      let _ = entered_tx.send(());
      let _ = release_rx.lock().expect("release lock").recv();
      RestartingActor::default()
    })
    .with_dispatcher(DEFAULT_DISPATCHER_ID);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      TestActorRef::from_props(ShortStartTimeoutSystem { system: &mut system, timeout }, props)
    }));
    let message = outcome.err().map(|payload| {
      payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
        .unwrap_or_default()
    });
    let _ = done_tx.send(message);
    system
  });

  entered_rx.recv_timeout(entered_timeout).expect("factory must start on pool worker");
  let result = done_rx.recv_timeout(done_timeout);
  let _ = release_tx.send(());
  let system = handle.join().expect("starter thread must join after factory unblocks");
  system.terminate();

  let panic_message = result
    .expect("TestActorRef::wait_for_start did not return within DefaultTimeout while factory was blocked")
    .expect("TestActorRef::wait_for_start must panic when factory blocks past DefaultTimeout");
  assert!(panic_message.contains("did not start in time"), "unexpected panic message: {panic_message}");
}

#[test]
fn wait_for_start_succeeds_on_pooled_dispatcher_when_factory_returns() {
  let mut system = system_with_pooled_default_dispatcher("TestActorRefPooledStart");
  let props = Props::new(RestartingActor::default).with_dispatcher(DEFAULT_DISPATCHER_ID);
  let reference = TestActorRef::from_props(&mut system, props);
  assert_eq!(reference.underlying_snapshot::<RestartingActor>(), RestartingActor::default());
  system.terminate();
}
