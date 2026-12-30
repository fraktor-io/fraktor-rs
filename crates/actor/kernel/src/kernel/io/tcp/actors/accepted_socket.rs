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

//! An accepted socket on its way to its connection.

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_port::io::AcceptedTcpStream;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{Arc, LockCell};

/// An accepted socket on its way from the listener through a selection handler to its connection.
///
/// A message can be cloned, and the socket has one owner, so the first [`take`](Self::take) gets it. The
/// socket closes with the last clone when nobody takes it.
#[derive(Clone)]
pub(super) struct AcceptedSocket(Arc<LockCell<Option<Box<dyn AcceptedTcpStream>>>>);

impl AcceptedSocket {
  pub(super) fn new(stream: Box<dyn AcceptedTcpStream>, locks: &dyn LockFactory) -> Self {
    Self(Arc::new(LockCell::new(locks.new_lock(), "AcceptedSocket::stream", Some(stream))))
  }

  pub(super) fn take(&self) -> Option<Box<dyn AcceptedTcpStream>> {
    self.0.with(Option::take)
  }
}

impl fmt::Debug for AcceptedSocket {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("AcceptedSocket")
  }
}
