// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  cell::{Cell, RefCell},
  collections::{hash_map::RandomState, VecDeque},
  env,
  hash::{BuildHasher, Hasher},
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender, SyncSender},
    Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{
  define_execution_host, CompletionSignal, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
  WakeSignal,
};

pub(crate) const FACTORY_PANIC: &str = "factory unwound";
pub(crate) const STEP_LIMIT: Duration = Duration::from_secs(4);

#[derive(Clone, Copy, Debug)]
pub(crate) enum HostMode {
  NamedCatchable,
  AnonymousCatchable,
  AnonymousPassThrough,
  NoWaitSignal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitEvent {
  Waiting,
  WaitingForCompletion,
  Notified,
  Returned,
}

static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static MODE: Cell<HostMode> = const { Cell::new(HostMode::NamedCatchable) };
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
  static NEXT_WAIT: RefCell<Option<Sender<WaitEvent>>> = const { RefCell::new(None) };
}

pub(crate) fn observe_next_wait(events: Sender<WaitEvent>) {
  NEXT_WAIT.with(|slot| *slot.borrow_mut() = Some(events));
}

pub(crate) fn with_host_mode<T>(mode: HostMode, body: impl FnOnce() -> T) -> T {
  let previous = MODE.replace(mode);
  struct Restore(HostMode);
  impl Drop for Restore {
    fn drop(&mut self) {
      MODE.set(self.0);
    }
  }
  let _restore = Restore(previous);
  body()
}

struct Signal {
  raised: SyncSender<()>,
  listen: Mutex<Receiver<()>>,
  events: Option<Sender<WaitEvent>>,
}

impl Signal {
  fn record(&self, event: WaitEvent) {
    if let Some(events) = &self.events {
      let _ = events.send(event);
    }
  }
}

impl WakeSignal for Signal {
  fn notify(&self) {
    self.record(WaitEvent::Notified);
    let _ = self.raised.try_send(());
  }

  fn wait(&self, max: Duration) -> bool {
    self.record(WaitEvent::Waiting);
    self.listen.lock().expect("signal receiver").recv_timeout(max).is_ok()
  }
}

impl CompletionSignal for Signal {
  fn notify(&self) {
    WakeSignal::notify(self);
  }

  fn wait(&self) {
    self.record(WaitEvent::WaitingForCompletion);
    let receive = self.listen.lock().expect("signal receiver");
    receive.recv().expect("the sender stays alive while the signal is in use");
    self.raised.try_send(()).expect("the completion stays ready for any later wait");
  }
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    if matches!(MODE.get(), HostMode::AnonymousPassThrough) {
      body();
      Ok(())
    } else {
      panic::catch_unwind(AssertUnwindSafe(body))
    }
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    matches!(MODE.get(), HostMode::NamedCatchable | HostMode::NoWaitSignal).then(|| CONTEXT.with(|id| *id))
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    if matches!(MODE.get(), HostMode::NoWaitSignal) {
      return None;
    }
    let (raised, listen) = mpsc::sync_channel(1);
    let events = NEXT_WAIT.with(|slot| slot.borrow_mut().take());
    Some(Box::new(Signal { raised, listen: Mutex::new(listen), events }))
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    if matches!(MODE.get(), HostMode::NoWaitSignal) {
      return None;
    }
    let (raised, listen) = mpsc::sync_channel(1);
    let events = NEXT_WAIT.with(|slot| slot.borrow_mut().take());
    Some(Box::new(Signal { raised, listen: Mutex::new(listen), events }))
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for Host {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("extension tests do not schedule ask deadlines")
  }
}

define_execution_host!(Host, deadlines);

#[derive(Default)]
pub(crate) struct Boundary {
  names_context: bool,
  queue: Mutex<(bool, VecDeque<Envelope>)>,
  pub(crate) on_drop: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Boundary {
  pub(crate) fn with_contexts(names_context: bool) -> Self {
    Self { names_context, queue: Mutex::default(), on_drop: Mutex::default() }
  }
}

impl ShardBoundary for Boundary {
  fn reentry_context_id(&self) -> Option<usize> {
    self.names_context.then(|| CONTEXT.with(|id| *id))
  }

  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().unwrap();
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().unwrap().0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().unwrap().0
  }
}

impl Drop for Boundary {
  fn drop(&mut self) {
    if let Some(on_drop) = self.on_drop.get_mut().unwrap().take() {
      on_drop();
    }
  }
}

pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

pub(crate) fn receive<T>(receiver: &Receiver<T>, operation: &str) -> T {
  receiver.recv_timeout(dilated(STEP_LIMIT)).unwrap_or_else(|error| panic!("{operation}: {error:?}"))
}

pub(crate) fn panic_text(payload: PanicPayload) -> String {
  if let Some(message) = payload.downcast_ref::<String>() {
    return message.clone();
  }
  payload.downcast_ref::<&str>().copied().unwrap_or("non-string panic").to_owned()
}

pub(crate) fn spawn<T: Send + 'static>(
  mode: HostMode,
  body: impl FnOnce() -> T + Send + 'static,
) -> Receiver<Result<T, String>> {
  let (complete, result) = mpsc::channel();
  thread::spawn(move || {
    MODE.set(mode);
    let outcome = panic::catch_unwind(AssertUnwindSafe(body)).map_err(panic_text);
    drop(complete.send(outcome));
  });
  result
}
