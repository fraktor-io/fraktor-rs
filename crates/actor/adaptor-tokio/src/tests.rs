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

use core::{
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  env,
  process::Command,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, ThreadId},
};

use tokio::runtime::{Builder, Runtime};

mod bombs_test;

pub(crate) use bombs_test::in_a_child_process;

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

/// Waits until `reached`, for at most five seconds.
pub(crate) fn wait_until(what: &str, reached: impl Fn() -> bool) {
  let steps = 1_000;
  for _ in 0..steps {
    if reached() {
      return;
    }
    thread::sleep(dilated(Duration::from_secs(5)) / steps);
  }
  panic!("{what}");
}

/// Runs `test` once more in a process whose threads all get an impossibly large
/// stack, so that the system starts none of them. Returns whether this is that
/// process.
pub(crate) fn in_a_process_without_threads(test: &str) -> bool {
  const CHILD: &str = "FRAKTOR_TEST_WITHOUT_THREADS";
  if env::var_os(CHILD).is_some() {
    return true;
  }
  let child = Command::new(env::current_exe().expect("the test has a path"))
    .env(CHILD, "1")
    .env("RUST_MIN_STACK", (usize::MAX / 2).to_string())
    .args(["--exact", test, "--test-threads=1", "--nocapture"])
    .output()
    .expect("the second process runs");
  let (stdout, stderr) = (String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
  assert!(child.status.success() && stdout.contains("1 passed"), "stdout:\n{stdout}\nstderr:\n{stderr}");
  false
}

/// Holds the two threads of a runtime on their way to sleep, until the test lets each one go.
///
/// Tokio calls the hook after a thread has looked for work in vain, and before it notes that the
/// thread sleeps. The second thread looks while the first one is still searching, so Tokio lets it
/// go to sleep without another look at the queues.
pub(crate) struct Bedtime {
  threads: Mutex<Vec<ThreadId>>,
  gone: [Mutex<Receiver<()>>; 2],
}

impl Bedtime {
  /// The runtime with both threads held, and what lets the first and the second one go.
  pub(crate) fn runtime() -> (Runtime, [Sender<()>; 2]) {
    let ((go_first, first), (go_second, second)) = (channel(), channel());
    let gone = [Mutex::new(first), Mutex::new(second)];
    let bedtime = Arc::new(Self { threads: Mutex::new(Vec::new()), gone });
    let (starting, parking) = (AtomicUsize::new(0), Arc::clone(&bedtime));
    let first_is_held = Arc::clone(&bedtime);
    let runtime = Builder::new_multi_thread()
      .worker_threads(2)
      .on_thread_start(move || {
        if starting.fetch_add(1, Ordering::SeqCst) == 1 {
          wait_until("the first thread is held", || first_is_held.held() == 1);
        }
      })
      .on_thread_park(move || parking.hold())
      .build()
      .expect("a runtime");
    wait_until("both threads are held", || bedtime.held() == 2);
    (runtime, [go_first, go_second])
  }

  fn held(&self) -> usize {
    self.threads.lock().expect("no test panics").len()
  }

  fn hold(&self) {
    let place = {
      let mut threads = self.threads.lock().expect("no test panics");
      if threads.contains(&thread::current().id()) {
        return;
      }
      threads.push(thread::current().id());
      threads.len() - 1
    };
    if let Some(gone) = self.gone.get(place) {
      match gone.lock().expect("no test panics").recv() {
        | Ok(()) | Err(_) => {},
      }
    }
  }
}
