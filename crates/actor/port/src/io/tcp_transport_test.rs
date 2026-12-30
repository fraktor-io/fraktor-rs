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

//! Unit tests for [`TcpTransport`](super::TcpTransport).

use alloc::boxed::Box;

use super::{FilePath, IoError, IoErrorKind, IoEventSink, IoPhase, IoSelector, SelectorId, TcpTransport};

/// A host with neither sockets nor files.
struct BareHost;

impl TcpTransport for BareHost {
  fn open_selector(&self, _id: SelectorId, _sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Open))
  }
}

#[test]
fn a_host_without_files_refuses_to_open_one() {
  let refused = BareHost.open_file(&FilePath::new("data.bin")).err().map(|error| (error.kind(), error.phase()));
  assert_eq!(refused, Some((IoErrorKind::Unsupported, IoPhase::Open)));
}
