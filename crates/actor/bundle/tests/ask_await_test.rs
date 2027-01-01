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
//! (#2449), and awaiting the `graceful_stop` and `resolve_one` built on it
//! (#1742).

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_selection::ResolveOneError;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{graceful_stop, graceful_stop_with, AskError};
use fraktor_actor_kernel::kernel::routing::AskTimeoutError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestKit;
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

#[test]
fn a_graceful_stop_awaited_on_a_std_thread_resolves_to_true_once_the_target_stops() {
  let mut kit = TestKit::new(pooled_system("graceful-stop-await"));
  let target = kit.system_mut().actor_of(echo_actor_props());
  kit.watch(&target);

  let stopped =
    block_on(graceful_stop(&target, dilated(WAIT)), dilated(WAIT)).expect("the target stops before the limit");

  assert!(matches!(stopped, Ok(true)), "expected the target's own Terminated, got {stopped:?}");
  assert_eq!(kit.expect_msg_terminated(WAIT).target().path(), target.path());
  kit.shutdown();
}

#[test]
fn a_graceful_stop_awaited_on_a_std_thread_fails_with_the_ask_timeout_when_the_target_lingers() {
  let mut kit = TestKit::new(pooled_system("graceful-stop-await-expiry"));
  let silent = kit.system_mut().actor_of(Props::new(|| Silent));

  let started = Instant::now();
  let outcome = block_on(graceful_stop_with(&silent, dilated(DEADLINE), Message::new("linger")), dilated(WAIT))
    .expect("the deadline settles the stop before the limit");

  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected the stop's timeout, got {outcome:?}");
  assert!(started.elapsed() >= dilated(DEADLINE), "the stop expired before its deadline");
  kit.shutdown();
}

#[test]
fn a_resolve_one_awaited_on_a_std_thread_resolves_to_the_test_actor_or_actor_not_found() {
  let mut kit = TestKit::new(pooled_system("resolve-one-await"));
  let test_actor = kit.test_actor();

  let resolved =
    block_on(kit.system().actor_selection(&test_actor.path()).resolve_one(Timeout::new(dilated(WAIT))), dilated(WAIT))
      .expect("the identification settles before the limit");
  assert_eq!(resolved, Ok(test_actor.clone()));

  // A missing path is answered on the sender's thread, so even with the long
  // resolve timeout it settles well before that timeout (#1748).
  let user_missing = kit.system().dead_letters().path().parent().with_child("user").with_child("missing");
  for missing in [user_missing, test_actor.path().with_child("missing")] {
    let started = Instant::now();
    let outcome =
      block_on(kit.system().actor_selection(&missing).resolve_one(Timeout::new(dilated(WAIT))), dilated(WAIT))
        .expect("the identification settles before the limit");
    let elapsed = started.elapsed();
    match outcome {
      | Err(ResolveOneError::NotFound(not_found)) => assert_eq!(not_found.path(), &missing),
      | other => panic!("expected ActorNotFound for {missing}, got {other:?}"),
    }
    assert!(elapsed < dilated(DEADLINE), "resolving {missing} should fail at once, took {elapsed:?}");
  }
  kit.shutdown();
}

#[test]
fn a_resolve_one_awaited_after_system_termination_is_refused_as_the_scheduler_has_shut_down() {
  let mut kit = TestKit::new(pooled_system("resolve-one-await-terminated"));
  let selection = kit.system().actor_selection(&kit.test_actor().path());
  kit.shutdown();

  let outcome = block_on(selection.resolve_one(Timeout::new(dilated(WAIT))), dilated(WAIT))
    .expect("the refused identification is settled at once");

  assert_eq!(
    outcome,
    Err(ResolveOneError::Refused(ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into())))
  );
}

#[test]
fn observer_timeout_returns_without_waiting_for_blocking_piped_function_ref() {
  let mut system = ActorSystem::new("ask-pipe-observer-nonblocking", Arc::new(ChannelBoundary::new()));
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});

  #[derive(Clone, Copy)]
  enum ObserverCase {
    Poll,
    IsCompleted,
    TryAwaitResult,
  }

  let cases = [
    (ObserverCase::Poll, "poll"),
    (ObserverCase::IsCompleted, "is_completed"),
    (ObserverCase::TryAwaitResult, "try_await_result"),
  ];
  for (case, name) in cases {
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<bool>();
    let release_rx = Mutex::new(release_rx);
    let recipient = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
      let _entered = entered_tx.send(());
      let _released = release_rx.lock().unwrap_or_else(|p| p.into_inner()).recv_timeout(dilated(WAIT));
      let is_timeout = message
        .downcast_ref::<Status>()
        .and_then(Status::cause)
        .is_some_and(|cause| cause.downcast_ref::<AskTimeoutError>().is_some());
      let _sent = done_tx.send(is_timeout);
    });

    let future = responder.ask_with_timeout("question", Timeout::new(dilated(Duration::from_millis(20))));
    future.pipe_to(recipient);
    // Only the scheduler ends the ask, on a tick after its deadline, and it does
    // so before it pipes. Once the recipient runs, the ask has settled, and the
    // recipient stays blocked until `release_tx` below.
    entered_rx.recv_timeout(dilated(WAIT)).expect("the deadline reaches the piped recipient");

    let before = Instant::now();
    match case {
      | ObserverCase::Poll => {
        let mut pinned = pin!(future);
        let outcome = pinned.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(outcome, Poll::Ready(Err(AskError::AskTimedOut(_)))), "poll must return AskTimedOut");
      },
      | ObserverCase::IsCompleted => {
        assert!(future.is_completed(), "is_completed must return true after deadline");
      },
      | ObserverCase::TryAwaitResult => {
        let outcome = future.try_await_result(dilated(WAIT));
        assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "try_await_result must return AskTimedOut");
      },
    }
    assert!(
      before.elapsed() < dilated(Duration::from_secs(1)),
      "{name} must return without waiting for the blocked pipe_to handler"
    );

    let _sent = release_tx.send(());
    assert_eq!(
      done_rx.recv_timeout(dilated(WAIT)),
      Ok(true),
      "{name}: the piped recipient must receive Status::failure(AskTimeoutError) on the dispatcher"
    );
  }

  // Also verify post-timeout pipe_to directly: no deadline timer is armed for
  // an already-expired ask, so synchronous delivery would block this thread.
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel::<bool>();
  let release_rx = Mutex::new(release_rx);
  let late_recipient = system.function_ref("late_pipe_to", move |_: Option<&ActorRef>, message: Message| {
    let _released = release_rx.lock().unwrap_or_else(|p| p.into_inner()).recv_timeout(dilated(WAIT));
    let is_timeout = message
      .downcast_ref::<Status>()
      .and_then(Status::cause)
      .is_some_and(|cause| cause.downcast_ref::<AskTimeoutError>().is_some());
    let _sent = done_tx.send(is_timeout);
  });
  let late_future = responder.ask_with_timeout("question", Timeout::new(dilated(Duration::from_millis(20))));
  assert!(
    matches!(late_future.try_await_result(dilated(WAIT)), Err(AskError::AskTimedOut(_))),
    "late_future must expire before pipe_to"
  );
  let before_pipe = Instant::now();
  late_future.pipe_to(late_recipient);
  assert!(
    before_pipe.elapsed() < dilated(Duration::from_secs(1)),
    "post-timeout pipe_to must dispatch asynchronously without waiting for the blocked handler"
  );
  let _sent = release_tx.send(());
  assert_eq!(
    done_rx.recv_timeout(dilated(WAIT)),
    Ok(true),
    "late_pipe_to must receive Status::failure(AskTimeoutError) on the dispatcher"
  );
  drop(system.terminate_and_run());
}

#[cfg(feature = "tokio")]
mod on_tokio {
  use fraktor_actor::adaptor::TokioRuntimeSetup;
  use tokio::runtime::Builder;
  use tokio::time::timeout;

  use super::{
    dilated, echo_actor_props, ActorSystem, AskError, Duration, Instant, Props, Silent, Timeout, DEADLINE, WAIT,
  };

  #[test]
  fn an_ask_awaited_in_a_tokio_task_resolves_to_the_reply_or_its_timeout() {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a tokio runtime");
    let setup = TokioRuntimeSetup::new(runtime.handle().clone());
    let mut system = ActorSystem::create_with_setup("ask-await-tokio", setup).expect("the system starts");
    let (echo, silent) = (system.actor_of(echo_actor_props()), system.actor_of(Props::new(|| Silent)));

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

      timeout(dilated(WAIT), system.terminate())
        .await
        .expect("the system ends within the limit")
        .expect("the system ends without a failure");
    });
  }
}
