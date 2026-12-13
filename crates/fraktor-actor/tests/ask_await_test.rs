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

//! Awaiting an ask from async code, with no blocking wait, on a system whose
//! actors run on the standard library's threads and on one driven by Tokio
//! (#2449).

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const WAIT: Duration = Duration::from_secs(5);
const DEADLINE: Duration = Duration::from_millis(200);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// An actor that never replies.
struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Unparks the thread that polls the future.
struct Unpark(Thread);

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Polls `future` on this thread until it is ready, parking between polls,
/// and gives up after `limit` without polling again, so that a poll the limit
/// caused is not taken for a wake.
fn block_on<F: Future>(future: F, limit: Duration) -> Option<F::Output> {
  let waker = Waker::from(Arc::new(Unpark(thread::current())));
  let mut context = Context::from_waker(&waker);
  let mut future = pin!(future);
  let end = Instant::now() + limit;
  loop {
    if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
      return Some(output);
    }
    let now = Instant::now();
    if now >= end {
      return None;
    }
    thread::park_timeout(end - now);
    if Instant::now() >= end {
      return None;
    }
  }
}

/// A system whose default dispatcher runs its actors on a pool of threads, so
/// that nothing on the awaiting thread drives it.
fn pooled_system(name: &str) -> ActorSystem {
  let factory = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn an_ask_awaited_on_a_std_thread_resolves_to_the_reply() {
  let mut system = pooled_system("ask-await-std");
  let echo = system.actor_of(echo_actor_props());

  let reply = block_on(echo.ask_with_timeout("ping", Timeout::new(dilated(WAIT))), dilated(WAIT))
    .expect("the ask settles before the limit")
    .expect("the echo replies");

  assert_eq!(reply.downcast_ref::<&str>(), Some(&"ping"));
  drop(system.terminate_and_run());
}

#[test]
fn an_ask_awaited_on_a_std_thread_expires_at_its_deadline() {
  let mut system = pooled_system("ask-await-std-expiry");
  let silent = system.actor_of(Props::new(|| Silent));

  let started = Instant::now();
  let outcome = block_on(silent.ask_with_timeout("ping", Timeout::new(dilated(DEADLINE))), dilated(WAIT))
    .expect("the deadline settles the ask before the limit");

  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected the ask's timeout, got {outcome:?}");
  assert!(started.elapsed() >= dilated(DEADLINE), "the ask expired before its deadline");
  drop(system.terminate_and_run());
}

#[cfg(feature = "tokio")]
mod on_tokio {
  use fraktor_actor::adaptor::spawn_system;
  use tokio::runtime::Builder;
  use tokio::time::timeout;

  use super::{
    dilated, echo_actor_props, ActorSystemSetup, AskError, Duration, Instant, Props, Silent, Timeout, DEADLINE, WAIT,
  };

  #[test]
  fn an_ask_awaited_in_a_tokio_task_resolves_to_the_reply_or_its_timeout() {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a tokio runtime");
    let (spawned, (echo, silent)) =
      spawn_system(runtime.handle(), "ask-await-tokio", ActorSystemSetup::empty(), |system| {
        (system.actor_of(echo_actor_props()), system.actor_of(Props::new(|| Silent)))
      });

    runtime.block_on(async {
      let reply = timeout(dilated(WAIT), echo.ask("ping"))
        .await
        .expect("the ask settles before the limit")
        .expect("the echo replies");
      assert_eq!(reply.downcast_ref::<&str>(), Some(&"ping"));

      let started = Instant::now();
      let outcome = timeout(dilated(WAIT), silent.ask_with_timeout("ping", Timeout::new(dilated(DEADLINE))))
        .await
        .expect("the deadline settles the ask before the limit");
      assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected the ask's timeout, got {outcome:?}");
      let elapsed = started.elapsed();
      assert!(elapsed >= dilated(DEADLINE), "the ask expired before its deadline");
      assert!(elapsed < dilated(WAIT), "the ask was settled by the outer timeout's poll, not woken at its deadline");

      let pending = timeout(dilated(Duration::from_millis(50)), silent.ask("ping")).await;
      assert!(pending.is_err(), "an ask without a deadline stays pending");

      spawned.shutdown().await.expect("the driver joined").expect("the system terminated");
    });
  }
}
