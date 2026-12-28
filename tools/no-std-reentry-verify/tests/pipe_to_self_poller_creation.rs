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

//! Verifies `ActorContext::pipe_to_self` on a `no_std` host (`TestExecutionHost`)
//! without `/system/pipe-to-self` (#2684): ready futures deliver immediately,
//! pending futures run on the actor's dispatcher without blocking, survive
//! actor restarts, and dead-letter after actor stop.

use std::{
  env, fmt,
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_typed_kernel::{
  adapter::classic::ClassicActorSystemOps,
  behavior::{Behaviors, Signal, SupervisorStrategy},
  context::{ActorContext, PipedFailure},
  props::Props as TypedProps,
};
use no_std_reentry_verify as _;

const LIMIT: Duration = Duration::from_secs(5);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite())
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

struct ClockBoundary(Instant);

impl ShardBoundary for ClockBoundary {
  fn post(&self, _envelope: Envelope) {}
  fn poll(&self) -> Option<Envelope> {
    None
  }
  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }
  fn has_pending(&self) -> bool {
    false
  }
  fn close(&self) {}
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.0.elapsed())
  }
}

type FutureState = Mutex<(Option<&'static str>, Option<Waker>)>;

struct TrackedFuture {
  state: Arc<FutureState>,
  live: Arc<AtomicUsize>,
}

impl TrackedFuture {
  fn new(state: Arc<FutureState>, live: Arc<AtomicUsize>) -> Self {
    live.fetch_add(1, Ordering::SeqCst);
    Self { state, live }
  }
}

impl Future for TrackedFuture {
  type Output = Result<&'static str, &'static str>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut guard = self.state.lock().unwrap();
    if let Some(value) = guard.0.take() {
      Poll::Ready(Ok(value))
    } else {
      guard.1 = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

impl Drop for TrackedFuture {
  fn drop(&mut self) {
    self.live.fetch_sub(1, Ordering::SeqCst);
  }
}

struct DeadLetterCounter {
  target: Arc<Mutex<Option<ActorPath>>>,
  count: Arc<AtomicUsize>,
}

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      if self.target.lock().unwrap().as_ref() == Some(&dead.recipient().path())
        && dead.message().payload_type_name().contains("AdaptMessage")
      {
        self.count.fetch_add(1, Ordering::SeqCst);
      }
    }
    Ok(())
  }
}

#[derive(Clone)]
enum Cmd {
  PipeReady(&'static str),
  PipePending(Arc<FutureState>),
  Got(&'static str),
  Fail,
  Stop,
}

fn drive_until(system: &mut ActorSystem, mut cond: impl FnMut() -> bool, msg: &str) {
  let deadline = Instant::now() + dilated(LIMIT);
  while !cond() {
    system.run_until_idle();
    assert!(Instant::now() < deadline, "{msg}");
    thread::sleep(Duration::from_millis(1));
  }
}

#[test]
fn pipe_to_self_works_on_no_std_host_across_ready_pending_restart_and_stop() {
  let mut system = ActorSystem::with_setup("NoStdPipeToSelf", Arc::new(ClockBoundary(Instant::now())), ActorSystemSetup::empty());
  let handled = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let starts = Arc::new(AtomicUsize::new(0));
  let live = Arc::new(AtomicUsize::new(0));
  let stopped = Arc::new(AtomicBool::new(false));
  let dead_letters = Arc::new(AtomicUsize::new(0));
  let target_path = Arc::new(Mutex::new(None));

  let dl_target = Arc::clone(&target_path);
  let dl_count = Arc::clone(&dead_letters);
  let counter = system.actor_of(ClassicProps::new(move || DeadLetterCounter {
    target: Arc::clone(&dl_target),
    count: Arc::clone(&dl_count),
  }));
  system.event_stream().subscribe(Some(counter), EventClass::of::<DeadLetter>());

  let (h, s, l, st) = (Arc::clone(&handled), Arc::clone(&starts), Arc::clone(&live), Arc::clone(&stopped));
  let behavior = Behaviors::supervise(Behaviors::setup(move |_ctx| {
    s.fetch_add(1, Ordering::SeqCst);
    let (h, l, st) = (Arc::clone(&h), Arc::clone(&l), Arc::clone(&st));
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Cmd>, msg: Cmd| match msg {
        | Cmd::PipeReady(val) => {
          ctx.pipe_to_self(ready(Ok::<_, &'static str>(val)), |res| match res {
            | Ok(v) | Err(PipedFailure::Failed(v)) => Cmd::Got(v),
            | Err(PipedFailure::Panicked(err)) => panic!("unexpected panic: {err}"),
          });
          Ok(Behaviors::same())
        },
        | Cmd::PipePending(state) => {
          ctx.pipe_to_self(TrackedFuture::new(state, Arc::clone(&l)), |res| match res {
            | Ok(v) | Err(PipedFailure::Failed(v)) => Cmd::Got(v),
            | Err(PipedFailure::Panicked(err)) => panic!("unexpected panic: {err}"),
          });
          Ok(Behaviors::same())
        },
        | Cmd::Got(v) => {
          h.lock().unwrap().push(v);
          Ok(Behaviors::same())
        },
        | Cmd::Fail => Err(ActorError::from(fmt::Error)),
        | Cmd::Stop => Ok(Behaviors::stopped()),
      },
      move |_ctx, signal| {
        if matches!(signal, Signal::PostStop) {
          st.store(true, Ordering::SeqCst);
        }
        Ok(Behaviors::unhandled())
      },
    )
  }))
  .on_failure::<fmt::Error>(SupervisorStrategy::restart());

  let actor = system.spawn(behavior, "piping", &TypedProps::empty()).expect("actor spawns");
  *target_path.lock().unwrap() = Some(actor.path().clone());
  drive_until(&mut system, || starts.load(Ordering::SeqCst) == 1, "actor did not start");

  // 1. Ready future delivers immediately.
  actor.tell(Cmd::PipeReady("ready"));
  drive_until(&mut system, || *handled.lock().unwrap() == ["ready"], "ready pipe not handled");

  // 2. Pending future survives an actor restart and then delivers.
  let pending = Arc::new(FutureState::new((None, None)));
  actor.tell(Cmd::PipePending(Arc::clone(&pending)));
  drive_until(&mut system, || pending.lock().unwrap().1.is_some(), "pending pipe not polled");
  actor.tell(Cmd::Fail);
  drive_until(&mut system, || starts.load(Ordering::SeqCst) == 2, "actor did not restart");
  let waker = {
    let mut g = pending.lock().unwrap();
    g.0 = Some("after-restart");
    g.1.take().unwrap()
  };
  waker.wake();
  drive_until(
    &mut system,
    || *handled.lock().unwrap() == ["ready", "after-restart"] && live.load(Ordering::SeqCst) == 0,
    "pending pipe did not deliver after restart",
  );

  // 3. Pending future completed after actor stop dead-letters without leaking.
  let after_stop = Arc::new(FutureState::new((None, None)));
  actor.tell(Cmd::PipePending(Arc::clone(&after_stop)));
  drive_until(&mut system, || after_stop.lock().unwrap().1.is_some(), "second pending pipe not polled");
  actor.tell(Cmd::Stop);
  drive_until(&mut system, || stopped.load(Ordering::SeqCst), "actor did not stop");
  let waker = {
    let mut g = after_stop.lock().unwrap();
    g.0 = Some("dead");
    g.1.take().unwrap()
  };
  waker.wake();
  drive_until(
    &mut system,
    || dead_letters.load(Ordering::SeqCst) == 1 && live.load(Ordering::SeqCst) == 0,
    "completed future after stop did not dead-letter",
  );

  let terminated = system.terminate();
  drive_until(&mut system, || terminated.is_completed(), "system did not terminate");
}
