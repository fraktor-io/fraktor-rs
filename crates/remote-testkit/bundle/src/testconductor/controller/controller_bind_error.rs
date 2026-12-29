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

use std::{
  error::Error,
  fmt,
  io::{self, ErrorKind},
  net::SocketAddr,
};

/// The controller cannot listen at its address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControllerBindError {
  /// The address.
  pub address: SocketAddr,
  /// The kind of the failure.
  pub kind: ErrorKind,
  /// The text of the failure.
  pub message: String,
}

impl ControllerBindError {
  pub(super) fn new(address: SocketAddr, error: &io::Error) -> Self {
    Self { address, kind: error.kind(), message: error.to_string() }
  }
}

impl fmt::Display for ControllerBindError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "cannot bind {}: {}", self.address, self.message)
  }
}

impl Error for ControllerBindError {}
