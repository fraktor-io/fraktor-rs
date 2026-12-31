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

//! Counts the real sockets that a group of tests opens.

use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts the real sockets that a group of tests opens. A host has room for some thousands and keeps an ended
/// connection for a while, so a test must not open one for each of its steps.
#[derive(Debug)]
pub struct Opened {
  listeners: AtomicUsize,
  connections: AtomicUsize,
  datagrams: AtomicUsize,
}

impl Opened {
  /// Nothing yet.
  pub const fn new() -> Self {
    Self { listeners: AtomicUsize::new(0), connections: AtomicUsize::new(0), datagrams: AtomicUsize::new(0) }
  }

  /// Notes a listener, also one whose bind failed.
  pub fn add_listener(&self) {
    self.listeners.fetch_add(1, Ordering::SeqCst);
  }

  /// Notes a connection of the loopback, which has both of its ends on this host.
  pub fn add_connection(&self) {
    self.connections.fetch_add(1, Ordering::SeqCst);
  }

  /// Notes a datagram socket.
  pub fn add_datagram_socket(&self) {
    self.datagrams.fetch_add(1, Ordering::SeqCst);
  }

  /// Fails when more was opened than `endpoints` of TCP, `connections` and `datagrams`.
  pub fn assert_at_most(&self, endpoints: usize, connections: usize, datagrams: usize) {
    let (is_connections, is_datagrams) = (self.connections() <= connections, self.datagrams() <= datagrams);
    assert!(
      self.endpoints() <= endpoints && is_connections && is_datagrams,
      "{self}, and {endpoints}, {connections} and {datagrams} are allowed"
    );
  }

  fn endpoints(&self) -> usize {
    self.listeners.load(Ordering::SeqCst) + 2 * self.connections()
  }

  fn connections(&self) -> usize {
    self.connections.load(Ordering::SeqCst)
  }

  fn datagrams(&self) -> usize {
    self.datagrams.load(Ordering::SeqCst)
  }
}

impl Display for Opened {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let (endpoints, connections, datagrams) = (self.endpoints(), self.connections(), self.datagrams());
    write!(f, "{endpoints} TCP endpoints, {connections} connections and {datagrams} UDP sockets were opened")
  }
}
