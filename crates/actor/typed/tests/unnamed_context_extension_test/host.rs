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

//! An execution host whose threads say how it names them, and a boundary for a system on it.

use std::{
  any::Any,
  cell::{Cell, RefCell},
  collections::VecDeque,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc::{self, Receiver, Sender, SyncSender},
    LazyLock, Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{define_execution_host, CompletionSignal, ExecutionHost, PanicPayload};

pub(crate) const CREATOR: usize = 1;
pub(crate) const FOLLOWER: usize = 2;

thread_local! {
  /// What the host answers when this thread asks for its context.
  pub(crate) static CONTEXT: Cell<usize> = const { Cell::new(CREATOR) };
  /// Where this thread tells that it waits. A thread without it must not wait.
  static WAITS: RefCell<Option<Sender<()>>> = const { RefCell::new(None) };
}

/// Lets this thread wait for a creation, and tells `waits` when it does.
pub(crate) fn may_wait(waits: Sender<()>) {
  WAITS.set(Some(waits));
}

/// A signal for a wait that must not begin.
struct Unwanted;

impl CompletionSignal for Unwanted {
  fn notify(&self) {}

  fn wait(&self) {
    panic!("the follower waits for a creation that may be its own");
  }
}

/// A signal that tells of the wait before it begins.
struct Told {
  waits: Sender<()>,
  raise: SyncSender<()>,
  raised: Mutex<Receiver<()>>,
}

impl CompletionSignal for Told {
  fn notify(&self) {
    // A signal that is raised already stays raised.
    let _ = self.raise.try_send(());
  }

  fn wait(&self) {
    // A replay that has ended listens no more, and its caller still waits to the end.
    let _ = self.waits.send(());
    self.raised.lock().unwrap().recv().expect("the signal holds its own sender");
  }
}

struct Host(AtomicU64);

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.get())
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    let Some(waits) = WAITS.with_borrow(Clone::clone) else {
      return Some(Box::new(Unwanted));
    };
    let (raise, raised) = mpsc::sync_channel(1);
    Some(Box::new(Told { waits, raise, raised: Mutex::new(raised) }))
  }

  fn random_u64(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}

static HOST: Host = Host(AtomicU64::new(0));

define_execution_host!(HOST);

#[derive(Default)]
pub(crate) struct Boundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}
