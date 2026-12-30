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

//! TCP on the sockets of the operating system.

use fraktor_actor_port::io::errors::IoError;
use fraktor_actor_port::io::ids::SelectorId;
use fraktor_actor_port::io::{IoEventSink, IoSelector, TcpTransport};

use crate::io::selector::StdIoSelector;

/// TCP on the sockets of the operating system. Each selector has a thread of its own.
///
/// It opens no files yet: [`open_file`](TcpTransport::open_file) is unsupported.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdTcpTransport;

impl StdTcpTransport {
  /// Makes the transport. It has nothing until a selector is opened.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl TcpTransport for StdTcpTransport {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    Ok(Box::new(StdIoSelector::open(id, sink)?))
  }
}
