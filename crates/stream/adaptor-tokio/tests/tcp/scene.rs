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

//! A connection under test, and the raw socket of its peer.

use std::{
  env,
  future::Future,
  io::ErrorKind,
  mem::take,
  net::{Ipv4Addr, SocketAddr},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Weak,
  },
  time::{Duration, Instant},
};

use fraktor_stream_adaptor_tokio::tcp::{TokioTcpConnection, TokioTcpListener};
use fraktor_stream_port::tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort};
use serde::Deserialize;
use tokio::{
  io::AsyncWriteExt,
  net::TcpStream,
  runtime::{Builder, Runtime},
  task::yield_now,
  time::{sleep, timeout},
};

/// More than the loopback buffers of a peer that does not read can take.
pub(crate) const BIG: usize = 32 * 1024 * 1024;

pub(crate) fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  base.mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

pub(crate) fn wait() -> Duration {
  dilated(Duration::from_secs(5))
}

pub(crate) fn loopback() -> SocketAddr {
  (Ipv4Addr::LOCALHOST, 0).into()
}

/// How the connection looks from the socket of the peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum PeerView {
  #[serde(rename = "SeesOpen")]
  Open,
  #[serde(rename = "SeesEnd")]
  Ended,
  #[serde(rename = "SeesReset")]
  Reset,
}

/// Runs the connection on the thread of the test, so the connection only moves inside [`Self::tick`].
pub(crate) struct Scene {
  pub(crate) port: Option<TokioTcpConnection>,
  peer: Option<TcpStream>,
  pub(crate) peer_view: PeerView,
  pub(crate) peer_received: usize,
  pub(crate) accepted: usize,
  /// The bytes of the accepted writes.
  pub(crate) written: usize,
  pub(crate) refused: usize,
  pub(crate) acks: usize,
  pub(crate) received: Vec<Vec<u8>>,
  /// Every event but `Received` and `WriteAck`.
  pub(crate) reports: Vec<TcpConnectionEvent>,
  pub(crate) wake_ups: Arc<AtomicUsize>,
  /// The runtime of the connection.
  pub(crate) runtime: Option<Runtime>,
  /// The peer has a runtime of its own, and so outlives the one of the connection.
  peer_runtime: Runtime,
}

fn runtime() -> Runtime {
  Builder::new_current_thread().enable_all().build().expect("runtime")
}

impl Scene {
  pub(crate) fn new() -> Self {
    let (runtime, peer_runtime) = (runtime(), runtime());
    let wake_ups = Arc::new(AtomicUsize::new(0));
    let listener = runtime.block_on(TokioTcpListener::bind(loopback(), 1)).expect("bind");
    let peer = peer_runtime.block_on(TcpStream::connect(listener.local_address())).expect("connect");
    let accepted = runtime.block_on(listener.accept()).expect("accept");
    assert_eq!(accepted.remote_address(), peer.local_addr().expect("address of the peer"));
    let counter = Arc::clone(&wake_ups);
    let mut port = None;
    accepted.register(
      |connection| port = Some(connection),
      move || {
        counter.fetch_add(1, Ordering::Relaxed);
      },
    );
    Self {
      port,
      peer: Some(peer),
      peer_view: PeerView::Open,
      peer_received: 0,
      accepted: 0,
      written: 0,
      refused: 0,
      acks: 0,
      received: Vec::new(),
      reports: Vec::new(),
      wake_ups,
      runtime: Some(runtime),
      peer_runtime,
    }
  }

  fn run_peer<T>(&self, future: impl Future<Output = T>) -> T {
    self.peer_runtime.block_on(async { timeout(wait(), future).await.expect("in time") })
  }

  /// Tells whether the task of the connection still holds the wake-up.
  pub(crate) fn has_task(&self) -> bool {
    Arc::strong_count(&self.wake_ups) > 1
  }

  /// The number of references that hold the wake-up of the connection.
  pub(crate) fn watch_wake_up(&mut self) -> Weak<AtomicUsize> {
    Arc::downgrade(&take(&mut self.wake_ups))
  }

  pub(crate) fn write(&mut self, bytes: usize) {
    match self.port.as_mut().expect("port").write(vec![7; bytes]) {
      | Ok(()) => {
        self.accepted += 1;
        self.written += bytes;
      },
      | Err(_) => self.refused += 1,
    }
  }

  pub(crate) fn resume(&mut self) {
    self.port.as_mut().expect("port").resume_reading();
  }

  pub(crate) fn close(&mut self, command: TcpCloseCommand) {
    self.port.as_mut().expect("port").close(command);
  }

  pub(crate) fn peer_sends(&mut self, bytes: &[u8]) {
    let mut peer = self.peer.take().expect("peer");
    self.run_peer(peer.write_all(bytes)).expect("write of the peer");
    self.peer = Some(peer);
  }

  pub(crate) fn peer_ends(&mut self) {
    let mut peer = self.peer.take().expect("peer");
    self.run_peer(peer.shutdown()).expect("shutdown of the peer");
    self.peer = Some(peer);
  }

  pub(crate) fn peer_resets(&mut self) {
    let peer = self.peer.take().expect("peer");
    peer.set_zero_linger().expect("linger");
    drop(peer);
  }

  /// Lets the peer read what has arrived.
  pub(crate) fn peer_reads(&mut self) {
    let Some(peer) = self.peer.as_ref().filter(|_| self.peer_view == PeerView::Open) else { return };
    let mut buffer = vec![0; 256 * 1024];
    loop {
      match peer.try_read(&mut buffer) {
        | Ok(0) => self.peer_view = PeerView::Ended,
        | Ok(count) => {
          self.peer_received += count;
          continue;
        },
        | Err(error) if error.kind() == ErrorKind::ConnectionReset => self.peer_view = PeerView::Reset,
        | Err(error) => assert_eq!(error.kind(), ErrorKind::WouldBlock, "read of the peer: {error}"),
      }
      return;
    }
  }

  /// Lets the connection run for a moment, and takes its events.
  pub(crate) fn tick(&mut self) {
    if let Some(runtime) = &self.runtime {
      runtime.block_on(async { sleep(dilated(Duration::from_millis(1))).await });
    }
    // Yielding turns the IO driver of the peer.
    self.run_peer(yield_now());
    while let Some(event) = self.port.as_mut().and_then(TokioTcpConnection::poll_event) {
      match event {
        | TcpConnectionEvent::Received(bytes) => self.received.push(bytes),
        | TcpConnectionEvent::WriteAck => self.acks += 1,
        | event => self.reports.push(event),
      }
    }
  }

  /// Lets the connection run until `is_done`, and tells whether that happened in time.
  pub(crate) fn settle(&mut self, mut is_done: impl FnMut(&mut Self) -> bool) -> bool {
    let start = Instant::now();
    loop {
      self.tick();
      if is_done(self) {
        return true;
      }
      if start.elapsed() > wait() {
        return false;
      }
    }
  }
}
