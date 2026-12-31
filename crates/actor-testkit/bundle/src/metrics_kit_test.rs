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

use crate::test_kit_extension::TestTimeFactor;
use core::time::Duration;
use std::cell::RefCell;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, TryLockError};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use super::metrics_kit_impl::ReporterThreadState;
use super::{MetricKey, MetricsKit, MetricsKitSettings};

mod metrics_registry_mbt_test;

const HANG_TIMEOUT: Duration = Duration::from_secs(10);
const EARLY_RETURN_WINDOW: Duration = Duration::from_millis(250);

thread_local! {
  static REPORTER_EXIT: RefCell<Option<ReporterExit>> = const { RefCell::new(None) };
}

struct ReporterExit(Arc<AtomicBool>);

impl Drop for ReporterExit {
  fn drop(&mut self) {
    self.0.store(true, Ordering::Release);
  }
}

struct BlockingWriter {
  first_write: Option<(Sender<()>, Receiver<()>)>,
  reporter_exited: Arc<AtomicBool>,
}

impl Write for BlockingWriter {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    if let Some((entered, release)) = self.first_write.take() {
      // Thread-local destruction marks thread exit, even though the kit
      // still owns its writer when the shutdown callers return.
      REPORTER_EXIT.with(|marker| *marker.borrow_mut() = Some(ReporterExit(Arc::clone(&self.reporter_exited))));
      match entered.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match release.recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

fn spawn_shutdown(kit: Arc<MetricsKit>, reporter_exited: Arc<AtomicBool>) -> (Receiver<bool>, JoinHandle<()>) {
  let (started, ready) = mpsc::sync_channel(0);
  let (finished, returned) = mpsc::channel();
  let caller = thread::spawn(move || {
    started.send(()).expect("signal shutdown caller start");
    kit.shutdown_metrics();
    match finished.send(reporter_exited.load(Ordering::Acquire)) {
      | Ok(()) | Err(_) => {},
    }
  });
  ready.recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT)).expect("shutdown caller started");
  (returned, caller)
}

fn wait_for_unlocked_join(kit: &MetricsKit) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(HANG_TIMEOUT);
  loop {
    match kit.shared.reporter_thread.try_lock() {
      | Ok(state) if matches!(*state, ReporterThreadState::Joining) => return,
      | Ok(state) if matches!(*state, ReporterThreadState::Finished) => {
        panic!("the reporter was marked finished while still blocked in the writer");
      },
      | Ok(_) | Err(TryLockError::WouldBlock) => {},
      | Err(TryLockError::Poisoned(error)) => panic!("reporter state lock poisoned: {error}"),
    }
    assert!(Instant::now() < deadline, "caller did not join the reporter without holding the state lock");
    thread::yield_now();
  }
}

#[test]
fn concurrent_shutdowns_both_wait_for_the_reporter_thread() {
  let (entered, writer_entered) = mpsc::channel();
  let (release, writer_release) = mpsc::channel();
  let reporter_exited = Arc::new(AtomicBool::new(false));
  let mut settings = MetricsKitSettings::default();
  settings.console.scheduled_report_interval = Duration::from_millis(1);
  let kit = Arc::new(MetricsKit::with_output(
    settings,
    Box::new(BlockingWriter {
      first_write: Some((entered, writer_release)),
      reporter_exited: Arc::clone(&reporter_exited),
    }),
  ));
  // Declare this after the kit, so unwinding releases the writer before
  // dropping the kit could try to join the reporter.
  let release_writer = release;
  kit.average_gauge(&MetricKey::from_string("avg-size")).expect("register gauge").add(4);
  writer_entered.recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT)).expect("reporter entered the writer");

  let (first_returned, first) = spawn_shutdown(Arc::clone(&kit), Arc::clone(&reporter_exited));
  wait_for_unlocked_join(&kit);

  let (second_returned, second) = spawn_shutdown(Arc::clone(&kit), Arc::clone(&reporter_exited));
  assert_eq!(
    second_returned.recv_timeout(TestTimeFactor::from_env().dilated(EARLY_RETURN_WINDOW)),
    Err(mpsc::RecvTimeoutError::Timeout),
    "the second shutdown returned while the reporter was still blocked in the writer"
  );
  wait_for_unlocked_join(&kit);
  for (name, returned) in [("first", &first_returned), ("second", &second_returned)] {
    assert_eq!(
      returned.try_recv(),
      Err(mpsc::TryRecvError::Empty),
      "the {name} shutdown returned while the reporter was still blocked in the writer"
    );
  }
  drop(release_writer);

  for (name, returned, caller) in [("first", first_returned, first), ("second", second_returned, second)] {
    assert!(
      returned
        .recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT))
        .expect("shutdown returned after writer release"),
      "the {name} shutdown returned before the reporter exited"
    );
    caller.join().expect("shutdown caller");
  }
}
