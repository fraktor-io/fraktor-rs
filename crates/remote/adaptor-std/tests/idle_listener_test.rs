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

//! A listener without a connection costs nothing (#3904).
//!
//! `SelectionHandler.scala:172-191` wakes the listener of Pekko when a connection waits. The counter below belongs to the
//! whole process, so this file has only one test.
#![cfg(unix)]

use std::{
  env,
  io::Error,
  mem::MaybeUninit,
  net::TcpStream,
  sync::{
    mpsc::{channel, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener, TcpBindConfig},
  RecordingFlightRecorder,
};
use fraktor_remote_port::tcp::{ConnectionAcceptor, RemoteTcpIncomingPort, RemoteTcpListenerPort};

const WINDOW: Duration = Duration::from_millis(300);
/// The test itself sleeps once in each window. A look every 10 ms would make about 30.
const FEW: i64 = 5;
/// An idle listener uses almost no CPU during `WINDOW`; a busy-loop uses roughly `WINDOW`.
const MAX_IDLE_CPU: Duration = Duration::from_millis(50);

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

struct Tells(Sender<()>);

impl ConnectionAcceptor for Tells {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    self.0.send(()).expect("the test listens");
  }
}

/// How often a thread of this process has left its processor. Each wake-up of a thread that waits again adds one.
#[cfg(not(target_vendor = "apple"))]
fn switches() -> i64 {
  let mut usage = MaybeUninit::<libc::rusage>::uninit();
  // SAFETY: `usage` has room for the `rusage` that the call writes.
  let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
  assert_eq!(status, 0, "{}", Error::last_os_error());
  // SAFETY: the call has succeeded, so it has written all of `usage`.
  unsafe { usage.assume_init() }.ru_nvcsw
}

/// How often a thread of this process has left its processor. `getrusage` of an Apple host does not count that.
#[cfg(target_vendor = "apple")]
fn switches() -> i64 {
  let mut info = MaybeUninit::<libc::proc_taskinfo>::uninit();
  let size = i32::try_from(size_of::<libc::proc_taskinfo>()).expect("a small structure");
  // SAFETY: `getpid` cannot fail, and `info` has room for the `size` bytes that the call writes.
  let written =
    unsafe { libc::proc_pidinfo(libc::getpid(), libc::PROC_PIDTASKINFO, 0, info.as_mut_ptr().cast(), size) };
  assert_eq!(written, size, "{}", Error::last_os_error());
  // SAFETY: the call has written all of `info`.
  unsafe { info.assume_init() }.pti_csw.into()
}

fn timeval_to_duration(tv: libc::timeval) -> Duration {
  let secs = u64::try_from(tv.tv_sec).unwrap_or(0);
  let micros = u64::try_from(tv.tv_usec).unwrap_or(0);
  Duration::from_secs(secs) + Duration::from_micros(micros)
}

/// Process user + system CPU time, which catches a busy-loop that makes few voluntary context switches.
fn cpu_time() -> Duration {
  let mut usage = MaybeUninit::<libc::rusage>::uninit();
  // SAFETY: `usage` has room for the `rusage` that the call writes.
  let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
  assert_eq!(status, 0, "{}", Error::last_os_error());
  // SAFETY: the call has succeeded, so it has written all of `usage`.
  let usage = unsafe { usage.assume_init() };
  timeval_to_duration(usage.ru_utime) + timeval_to_duration(usage.ru_stime)
}

/// The host may disturb a window, but a thread that wakes up again and again or busy-loops is in each of them.
fn assert_idle(moment: &str) {
  let mut windows = Vec::new();
  while windows.len() < 3 {
    let (before_switches, before_cpu) = (switches(), cpu_time());
    thread::sleep(dilated(WINDOW));
    let seen = switches() - before_switches;
    let cpu = cpu_time().saturating_sub(before_cpu);
    assert!(seen > 0, "the host does not count the sleep of this thread");
    if seen <= FEW && cpu <= MAX_IDLE_CPU {
      return;
    }
    windows.push((seen, cpu));
  }
  panic!("{moment}, the listener wakes up or busy-loops without a reason: {windows:?}");
}

#[test]
fn only_a_connection_wakes_a_listener() {
  let recorder = Arc::new(RecordingFlightRecorder::new());
  let listener = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0), &*recorder).expect("bind");
  let (address, (accepted, accepts)) = (listener.local_addr(), channel());
  let listener = StdBoundListener::new(listener, recorder);
  listener.listen(Box::new(Tells(accepted))).expect("it listens");
  assert_idle("before a connection");
  // The acceptor may reset the connection before the call comes back.
  drop(TcpStream::connect(address));
  accepts.recv_timeout(dilated(Duration::from_secs(10))).expect("an accepted connection");
  assert_idle("after a connection");
}
