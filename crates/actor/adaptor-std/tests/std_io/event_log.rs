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

//! What a selector posts, in its order.

use std::collections::VecDeque;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use fraktor_actor_port::io::{IoEvent, IoEventSink};

use crate::test_support::dilated;

type Hook = Box<dyn Fn(&IoEvent) + Send + Sync>;

/// What a selector posts, in its order.
#[derive(Default)]
pub struct EventLog {
  events: Mutex<VecDeque<IoEvent>>,
  arrived: Condvar,
}

/// The sink of a selector. The selector drops it when it has shut down.
struct LogSink {
  log: Arc<EventLog>,
  hook: Hook,
  /// Hangs up when the selector lets go of the sink.
  _life: Sender<()>,
}

impl EventLog {
  /// A sink that calls `hook` before notifying waiters of an event, and a channel that ends with the sink.
  pub fn sink(
    log: &Arc<Self>,
    hook: impl Fn(&IoEvent) + Send + Sync + 'static,
  ) -> (Box<dyn IoEventSink>, Receiver<()>) {
    let (life, end) = channel();
    (Box::new(LogSink { log: Arc::clone(log), hook: Box::new(hook), _life: life }), end)
  }

  fn events(&self) -> MutexGuard<'_, VecDeque<IoEvent>> {
    self.events.lock().expect("no test panics with the events")
  }

  /// The next event.
  pub fn next(&self) -> IoEvent {
    self.wait_for(1);
    self.events().pop_front().expect("an event comes")
  }

  /// Waits until `count` events are there that nobody has taken. Gives up after a while, so that the caller
  /// can tell which one is missing.
  pub fn wait_for(&self, count: usize) {
    let is_missing = |events: &mut VecDeque<IoEvent>| events.len() < count;
    let waited = self.arrived.wait_timeout_while(self.events(), dilated(Duration::from_secs(10)), is_missing);
    drop(waited.expect("no test panics with the events"));
  }

  /// Every event that nobody has taken.
  pub fn drain(&self) -> Vec<IoEvent> {
    self.events().drain(..).collect()
  }
}

impl IoEventSink for LogSink {
  fn post(&self, event: IoEvent) {
    struct Notify<'a>(&'a EventLog, Option<IoEvent>);
    impl Drop for Notify<'_> {
      fn drop(&mut self) {
        if let Some(event) = self.1.take() {
          self.0.events().push_back(event);
          self.0.arrived.notify_all();
        }
      }
    }
    let _notify = Notify(&self.log, Some(event.clone()));
    (self.hook)(&event);
  }
}
