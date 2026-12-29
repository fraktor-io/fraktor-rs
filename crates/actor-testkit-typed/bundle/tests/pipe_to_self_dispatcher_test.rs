// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests for `ActorContext::pipe_to_self` polling on the actor's
//! own dispatcher via `DetachedFuture` instead of `/system/pipe-to-self` (#2684).

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::DeadLetter,
    scheduler::{InlineTaskExecutor, TaskExecutor},
    setup::{ActorSystemSetup, BootstrapSetup},
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  event::EventClass,
  executor::ShardBoundary,
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behaviors, Signal},
  context::{ActorContext, PipedFailure},
  props::Props,
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime, TestKitSettings};

const POOL_DISPATCHER: &str = "pipe-pool-dispatcher";
const PINNED_DISPATCHER: &str = "pipe-pinned-dispatcher";
const REFUSING_DISPATCHER: &str = "pipe-refusing-dispatcher";

fn limit() -> Duration {
  TestKitSettings::new().dilated(Duration::from_secs(5))
}

fn threads() -> Arc<dyn DispatcherExecutorFactory> {
  ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary has threads")
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

/// Shared state of a controlled pending future.
#[derive(Default)]
struct ControlledState {
  done: bool,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct ControlledSource(Arc<Mutex<ControlledState>>);

impl ControlledSource {
  fn complete_under_lock(&self) {
    let mut state = self.0.lock().unwrap();
    state.done = true;
    if let Some(waker) = state.waker.take() {
      waker.wake();
    }
  }

  fn take_waker(&self) -> Waker {
    self.0.lock().unwrap().waker.take().expect("the first poll registered a waker")
  }
}

/// Future whose second poll can block on `gate` while reporting its poll thread.
struct GatedFuture {
  source: ControlledSource,
  entered_second_poll: Option<Sender<String>>,
  release_second_poll: Option<Receiver<()>>,
  poll_thread: Sender<String>,
  dropped_on: Option<Sender<ThreadId>>,
}

impl Future for GatedFuture {
  type Output = Result<&'static str, ()>;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let done = {
      let mut state = self.source.0.lock().unwrap();
      if state.done {
        true
      } else {
        let previous = state.waker.replace(context.waker().clone());
        drop(state);
        drop(previous);
        return Poll::Pending;
      }
    };
    if done {
      let current = thread_name();
      let _ = self.poll_thread.send(current.clone());
      if let Some(entered) = self.entered_second_poll.take() {
        let _ = entered.send(current);
      }
      if let Some(release) = self.release_second_poll.take() {
        release.recv_timeout(limit()).expect("second poll gate was released");
      }
      return Poll::Ready(Ok("done"));
    }
    Poll::Pending
  }
}

impl Drop for GatedFuture {
  fn drop(&mut self) {
    if let Some(tx) = self.dropped_on.take() {
      let _ = tx.send(thread::current().id());
    }
  }
}

/// Issue #2684 reproduction + Criterion 3:
/// On dispatcher threads with a standing `ManualTime` clock, a slow second poll
/// on actor 1 must not hold up actor 2's piped future.
#[test]
fn a_slow_poll_does_not_hold_up_another_actors_piped_future_while_the_clock_stands_still() {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5))
    .with_executor(POOL_DISPATCHER, threads(), Throughput::new(5));
  let setup = ManualTime::config().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let kit = ActorTestKit::with_setup("PipeSlowPollIsolation", setup);
  let _time = ManualTime::from_system(kit.system());

  let (source_one, source_two) = (ControlledSource::default(), ControlledSource::default());
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let (poll_tx_one, _poll_rx_one) = mpsc::channel();
  let (poll_tx_two, _poll_rx_two) = mpsc::channel();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let result_one: TestProbe<&'static str> = kit.create_test_probe();
  let result_two: TestProbe<&'static str> = kit.create_test_probe();

  let future_one = Mutex::new(Some(GatedFuture {
    source: source_one.clone(),
    entered_second_poll: Some(entered_tx),
    release_second_poll: Some(release_rx),
    poll_thread: poll_tx_one,
    dropped_on: None,
  }));
  let future_two = Mutex::new(Some(GatedFuture {
    source: source_two.clone(),
    entered_second_poll: None,
    release_second_poll: None,
    poll_thread: poll_tx_two,
    dropped_on: None,
  }));

  let piped_one = piped_probe.actor_ref().clone();
  let reply_one = result_one.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    let future = future_one.lock().unwrap().take().expect("starts once");
    context.pipe_to_self(future, |res| res.unwrap_or("err"));
    piped_one.tell("piped-1");
    let reply_one = reply_one.clone();
    Behaviors::receive_message(move |msg| {
      reply_one.tell(msg);
      Behaviors::same()
    })
  }));

  let piped_two = piped_probe.actor_ref().clone();
  let reply_two = result_two.actor_ref().clone();
  kit.spawn_with_props(
    Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
      let future = future_two.lock().unwrap().take().expect("starts once");
      context.pipe_to_self(future, |res| res.unwrap_or("err"));
      piped_two.tell("piped-2");
      let reply_two = reply_two.clone();
      Behaviors::receive_message(move |msg| {
        reply_two.tell(msg);
        Behaviors::same()
      })
    }),
    Props::empty().with_dispatcher_from_config(POOL_DISPATCHER),
  );

  let mut piped = [piped_probe.receive_message(), piped_probe.receive_message()];
  piped.sort_unstable();
  assert_eq!(piped, ["piped-1", "piped-2"]);

  // Complete actor 1 and wait until its second poll is blocked.
  source_one.complete_under_lock();
  entered_rx.recv_timeout(limit()).expect("actor 1 second poll started");

  // Complete actor 2 without advancing ManualTime: its result must arrive while
  // actor 1's second poll is still blocked.
  source_two.complete_under_lock();
  result_two.expect_message("done");

  // Now release actor 1's blocked poll.
  release_tx.send(()).expect("release channel open");
  result_one.expect_message("done");
}

/// Criteria 1 & 2:
/// With a standing `ManualTime` clock, piped futures poll on the actor's own
/// dispatcher (default, custom pool, pinned, calling-thread via detour, and
/// inline default EC via detour), and `/system/pipe-to-self` does not exist.
#[test]
fn a_piped_future_polls_on_the_actors_own_dispatcher_with_manual_time_and_no_system_poller() {
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_owned(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5))
    .with_executor(POOL_DISPATCHER, threads(), Throughput::new(5))
    .with_pinned(PINNED_DISPATCHER, threads())
    .with_config_if_absent(calling);
  let setup = ManualTime::config().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system_name = "PipeOwnDispatcher";
  let kit = ActorTestKit::with_setup(system_name, setup);
  let _time = ManualTime::from_system(kit.system());

  for (dispatcher_id, expected_prefix) in [
    (None, format!("{system_name}-{DEFAULT_DISPATCHER_ID}-")),
    (Some(POOL_DISPATCHER), format!("{system_name}-{POOL_DISPATCHER}-")),
    (Some(PINNED_DISPATCHER), format!("{system_name}-{PINNED_DISPATCHER}-")),
    (Some(CALLING_THREAD_DISPATCHER_ID), format!("{system_name}-{INTERNAL_DISPATCHER_ID}-")),
  ] {
    let source = ControlledSource::default();
    let (poll_tx, poll_rx) = mpsc::channel();
    let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
    let result_probe: TestProbe<&'static str> = kit.create_test_probe();
    let future = Mutex::new(Some(GatedFuture {
      source: source.clone(),
      entered_second_poll: None,
      release_second_poll: None,
      poll_thread: poll_tx,
      dropped_on: None,
    }));
    let piped_ref = piped_probe.actor_ref().clone();
    let reply_ref = result_probe.actor_ref().clone();
    let props = match dispatcher_id {
      | Some(id) => Props::empty().with_dispatcher_from_config(id),
      | None => Props::empty(),
    };
    kit.spawn_with_props(
      Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
        let future = future.lock().unwrap().take().expect("starts once");
        context.pipe_to_self(future, |res| res.unwrap_or("err"));
        piped_ref.tell("piped");
        let reply_ref = reply_ref.clone();
        Behaviors::receive_message(move |msg| {
          reply_ref.tell(msg);
          Behaviors::same()
        })
      }),
      props,
    );
    piped_probe.expect_message("piped");

    // Wake while holding the source's lock; do not advance ManualTime.
    source.complete_under_lock();
    let ran_on = poll_rx.recv_timeout(limit()).expect("future was polled without advancing ManualTime");
    assert!(
      ran_on.starts_with(&expected_prefix),
      "dispatcher {dispatcher_id:?} polled on {ran_on:?}, expected prefix {expected_prefix:?}"
    );
    result_probe.expect_message("done");
  }

  // Verify `/system/pipe-to-self` was never created.
  let poller_path = kit.system().path().root().with_child("system").with_child("pipe-to-self");
  let poller = kit.system().classic().resolve_actor_ref(&poller_path);
  assert!(poller.is_terminated(), "/system/pipe-to-self must not exist");
}

/// Criterion 2 (inline default execution context + ManualTime standing still):
/// Even when the default execution context runs tasks inline on the caller,
/// the internal dispatcher's threads take the poll off the waking stack without
/// moving `ManualTime`.
#[test]
fn a_piped_future_arrives_with_inline_default_ec_and_standing_manual_time() {
  let system_name = "PipeInlineManualTime";
  let inline: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let setup = ManualTime::config()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(inline));
  let kit = ActorTestKit::with_setup(system_name, setup);
  let _time = ManualTime::from_system(kit.system());

  let source = ControlledSource::default();
  let (poll_tx, poll_rx) = mpsc::channel();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let result_probe: TestProbe<&'static str> = kit.create_test_probe();
  let future = Mutex::new(Some(GatedFuture {
    source: source.clone(),
    entered_second_poll: None,
    release_second_poll: None,
    poll_thread: poll_tx,
    dropped_on: None,
  }));
  let piped_ref = piped_probe.actor_ref().clone();
  let reply_ref = result_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    let future = future.lock().unwrap().take().expect("starts once");
    context.pipe_to_self(future, |res| res.unwrap_or("err"));
    piped_ref.tell("piped");
    let reply_ref = reply_ref.clone();
    Behaviors::receive_message(move |msg| {
      reply_ref.tell(msg);
      Behaviors::same()
    })
  }));
  piped_probe.expect_message("piped");

  source.complete_under_lock();
  let ran_on = poll_rx.recv_timeout(limit()).expect("detour polled future without moving clock");
  assert!(
    ran_on.starts_with(&format!("{system_name}-{INTERNAL_DISPATCHER_ID}-")),
    "expected internal dispatcher detour, got {ran_on:?}"
  );
  result_probe.expect_message("done");
}

/// Criterion 5:
/// Dropping the last waker while holding the source's lock must not drop the
/// future on the dropping stack.
#[test]
fn a_source_that_drops_the_last_waker_under_its_lock_does_not_drop_the_future_on_that_stack() {
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5));
  let setup = ManualTime::config().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let kit = ActorTestKit::with_setup("PipeDropWakerUnderLock", setup);

  let source = ControlledSource::default();
  let (poll_tx, _poll_rx) = mpsc::channel();
  let (drop_tx, drop_rx) = mpsc::channel();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let future = Mutex::new(Some(GatedFuture {
    source: source.clone(),
    entered_second_poll: None,
    release_second_poll: None,
    poll_thread: poll_tx,
    dropped_on: Some(drop_tx),
  }));
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    let future = future.lock().unwrap().take().expect("starts once");
    context.pipe_to_self(future, |res| res.unwrap_or("err"));
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: &'static str| Behaviors::same())
  }));
  piped_probe.expect_message("piped");

  // The store holds its lock from the drop of the last waker until the future is gone,
  // so a drop on this stack cannot be mistaken for one that came after the unlock.
  let mut guard = source.0.lock().unwrap();
  drop(guard.waker.take().expect("the first poll left its waker"));
  let dropped_on = drop_rx.recv_timeout(limit()).expect("the future is dropped while the source holds its lock");
  drop(guard);
  assert_ne!(dropped_on, thread::current().id(), "the future was dropped on the stack of the source");
}

/// Dispatcher executor that refuses the next `refuse_remaining` submissions,
/// then forwards to `inner`.
#[derive(Clone)]
struct ToggleRefusingPool {
  refuse_remaining: Arc<AtomicUsize>,
  inner: Arc<dyn DispatcherExecutorFactory>,
}

struct ToggleRefusingExecutor {
  refuse_remaining: Arc<AtomicUsize>,
  inner: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for ToggleRefusingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.refuse_remaining.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(task).into());
    }
    self.inner.execute(task)
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

impl DispatcherExecutorFactory for ToggleRefusingPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ToggleRefusingExecutor {
      refuse_remaining: Arc::clone(&self.refuse_remaining),
      inner: self.inner.create(name),
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ToggleRefusingExecutor {
      refuse_remaining: Arc::clone(&self.refuse_remaining),
      inner: self.inner.create_pinned(name),
    })
  }
}

/// Criterion 6:
/// When the actor's dispatcher refuses a poll task, `map_result` receives a
/// failure (`PipedFailure::Panicked`), and the waking thread does not panic.
#[test]
fn a_refused_poll_delivers_a_failure_to_map_result_without_panicking_the_waking_thread() {
  let refuse_remaining = Arc::new(AtomicUsize::new(0));
  let pool = Arc::new(ToggleRefusingPool { refuse_remaining: Arc::clone(&refuse_remaining), inner: threads() });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5))
    .with_executor(REFUSING_DISPATCHER, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let kit = ActorTestKit::with_setup("PipeRefusedPoll", setup);

  let source = ControlledSource::default();
  let (poll_tx, _poll_rx) = mpsc::channel();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let result_probe: TestProbe<String> = kit.create_test_probe();
  let future = Mutex::new(Some(GatedFuture {
    source: source.clone(),
    entered_second_poll: None,
    release_second_poll: None,
    poll_thread: poll_tx,
    dropped_on: None,
  }));
  let piped_ref = piped_probe.actor_ref().clone();
  let reply_ref = result_probe.actor_ref().clone();
  kit.spawn_with_props(
    Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
      let future = future.lock().unwrap().take().expect("starts once");
      context.pipe_to_self(future, |res| match res {
        | Ok(v) => format!("ok:{v}"),
        | Err(PipedFailure::Failed(())) => "failed".to_owned(),
        | Err(PipedFailure::Panicked(err)) => format!("refused:{err}"),
      });
      piped_ref.tell("piped");
      let reply_ref = reply_ref.clone();
      Behaviors::receive_message(move |msg: String| {
        reply_ref.tell(msg);
        Behaviors::same()
      })
    }),
    Props::empty().with_dispatcher_from_config(REFUSING_DISPATCHER),
  );
  piped_probe.expect_message("piped");

  // Dispatcher retries a rejected task once (`Dispatcher.scala:103-118`), so
  // refusing the next 2 execute calls rejects the poll task while allowing the
  // subsequent AdaptMessage mailbox schedule to run immediately.
  refuse_remaining.store(2, Ordering::SeqCst);
  let waker = source.take_waker();
  let wake_join = thread::spawn(move || waker.wake()).join();
  assert!(wake_join.is_ok(), "waking a future whose dispatcher refuses must not panic the waking thread");
  let msg = result_probe.receive_message();
  assert!(msg.starts_with("refused:"), "expected refusal failure in map_result, got {msg:?}");
}

/// Criterion 7:
/// When the system terminates, a pending future on a threaded dispatcher goes
/// on until it completes, and its adapted result is sent to dead letters
/// without running `map_result`.
#[test]
fn a_pending_future_outlives_system_termination_and_delivers_to_dead_letters() {
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut kit = ActorTestKit::with_setup("PipeOutlivesSystem", setup);
  let outside = ActorTestKit::new("PipeOutlivesObserver");

  let (dead_tx, dead_rx) = mpsc::channel();
  let listener = outside.system().classic().downgrade().function_ref(
    "dead-letter-counter",
    move |_: Option<&ClassicActorRef>, msg| {
      if let Some(dead) = msg.downcast_ref::<DeadLetter>() {
        if dead.message().payload_type_name().contains("AdaptMessage") {
          let _ = dead_tx.send(());
        }
      }
    },
  );
  assert!(kit.system().classic().event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));

  let source = ControlledSource::default();
  let (poll_tx, poll_rx) = mpsc::channel();
  let map_runs = Arc::new(AtomicUsize::new(0));
  let map_counter = Arc::clone(&map_runs);
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let future = Mutex::new(Some(GatedFuture {
    source: source.clone(),
    entered_second_poll: None,
    release_second_poll: None,
    poll_thread: poll_tx,
    dropped_on: None,
  }));
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    let future = future.lock().unwrap().take().expect("starts once");
    let map_counter = Arc::clone(&map_counter);
    context.pipe_to_self(future, move |res| {
      map_counter.fetch_add(1, Ordering::SeqCst);
      res.unwrap_or("err")
    });
    piped_ref.tell("piped");
    Behaviors::receive_with_signal(|_, _: &'static str| Behaviors::same(), |_, _: &Signal| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);

  // Terminate the system while the future is still pending.
  kit.shutdown_test_kit();

  // Complete the future AFTER system termination: it must still be polled to
  // completion on its dispatcher thread, never run `map_result`, and send its
  // AdaptMessage to dead letters.
  source.complete_under_lock();
  let ran_on = poll_rx.recv_timeout(limit()).expect("pending future still polls to completion after system shutdown");
  assert!(
    ran_on.starts_with(&format!("PipeOutlivesSystem-{DEFAULT_DISPATCHER_ID}-")),
    "expected default dispatcher thread after shutdown, got {ran_on:?}"
  );
  dead_rx.recv_timeout(limit()).expect("completed future must send AdaptMessage to dead letters");
  assert_eq!(map_runs.load(Ordering::SeqCst), 0, "map_result must not run after termination");
}

/// Approved design:
/// The first poll runs inside `pipe_to_self`, so a ready future is handled
/// before a message the actor sends itself afterwards.
#[test]
fn a_ready_future_is_handled_before_a_message_the_actor_sends_itself_afterwards() {
  let kit = ActorTestKit::new("PipeReadyOrder");
  let probe: TestProbe<&'static str> = kit.create_test_probe();
  let reply_to = probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    context.pipe_to_self(ready(Ok::<&'static str, ()>("piped")), |res| res.unwrap_or("err"));
    context.self_ref().tell("after");
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |msg| {
      reply_to.tell(msg);
      Behaviors::same()
    })
  }));
  probe.expect_message("piped");
  probe.expect_message("after");
}
