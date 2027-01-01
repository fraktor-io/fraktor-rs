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

//! Only the bind of a listener needs descriptors (#3904).
//!
//! `TcpListener.scala:82-94` gives up a bind that fails, and `:154-163` closes its socket. Nothing that comes after the
//! bind can fail for want of a descriptor. The tests take the descriptors of the whole process, so this file has no others.
#![cfg(unix)]

use std::{
  env,
  fs::File,
  io::Error,
  net::{SocketAddr, TcpListener, TcpStream},
  sync::{
    mpsc::{channel, Sender},
    Arc, Mutex, MutexGuard, PoisonError,
  },
  time::Duration,
};

use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder,
};
use fraktor_remote_port::tcp::{ConnectionAcceptor, RemoteTcpIncomingPort, RemoteTcpListenerPort};

/// Enough for the test harness, and quickly used up.
const LIMIT: libc::rlim_t = 64;

static ALONE: Mutex<()> = Mutex::new(());

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

/// Lets one test at a time use up the descriptors, of which the process may have `LIMIT`.
fn alone() -> MutexGuard<'static, ()> {
  let alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
  let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
  // SAFETY: `limit` has room for the `rlimit` that the call writes.
  let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
  assert_eq!(read, 0, "{}", Error::last_os_error());
  limit.rlim_cur = LIMIT;
  // SAFETY: the call only reads `limit`.
  let written = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) };
  assert_eq!(written, 0, "{}", Error::last_os_error());
  alone
}

/// Opens files until the process has no free descriptor.
fn take_every_descriptor() -> Vec<File> {
  let mut taken = Vec::new();
  loop {
    match File::open("/dev/null") {
      | Ok(file) => taken.push(file),
      | Err(error) => {
        assert_eq!(error.raw_os_error(), Some(libc::EMFILE), "{error}");
        return taken;
      },
    }
  }
}

fn bind(port: u16, recorder: &RecordingFlightRecorder) -> Result<StdTcpListener, TcpTransportError> {
  StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", port), recorder)
}

/// An address where nobody listens.
fn free_address() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0").and_then(|unused| unused.local_addr()).expect("a free address")
}

struct Tells(Sender<()>);

impl ConnectionAcceptor for Tells {
  fn accepted(&self, incoming: Box<dyn RemoteTcpIncomingPort>) {
    drop(incoming);
    self.0.send(()).expect("the test listens");
  }
}

#[test]
fn a_bind_without_enough_descriptors_fails_and_frees_the_address() {
  let _alone = alone();
  let (address, recorder) = (free_address(), RecordingFlightRecorder::new());
  let mut taken = take_every_descriptor();
  // The socket that binds gets a descriptor, and with two of them one of the other sockets does, too.
  for free in 1..=2 {
    drop(taken.pop());
    let error = bind(address.port(), &recorder).expect_err("two descriptors are not enough");
    assert!(
      matches!(&error, TcpTransportError::FailedToBind(reason) if reason.contains(&format!("os error {}", libc::EMFILE))),
      "{free} free: {error}"
    );
    // That needs the address, and one of the descriptors that the bind has given back.
    drop(TcpListener::bind(address).expect("the bind has let go of the address"));
  }
  drop(taken.pop());
  drop(bind(address.port(), &recorder).expect("three descriptors are enough"));
  let told = recorder.events();
  assert_eq!(told.iter().filter(|event| event.starts_with("transport_bind_failed")).count(), 2, "{told:?}");
  assert_eq!(told.iter().filter(|event| event.starts_with("transport_started")).count(), 1, "{told:?}");
}

#[test]
fn a_bound_listener_listens_and_ends_without_a_free_descriptor() {
  let _alone = alone();
  let recorder = Arc::new(RecordingFlightRecorder::new());
  let listener = bind(0, &recorder).expect("bind");
  let (address, (accepted, accepts)) = (listener.local_addr(), channel());
  let listener = StdBoundListener::new(listener, recorder);
  let taken = take_every_descriptor();
  assert_eq!(listener.listen(Box::new(Tells(accepted))), Ok(()));
  drop(taken);
  // The acceptor may reset the connection before the call comes back.
  drop(TcpStream::connect(address));
  accepts.recv_timeout(dilated(Duration::from_secs(10))).expect("an accepted connection");
  let taken = take_every_descriptor();
  drop(listener);
  drop(taken);
  drop(TcpListener::bind(address).expect("the address is free as soon as the drop returns"));
}
