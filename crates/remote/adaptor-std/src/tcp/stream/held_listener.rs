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

//! A listening socket that tells of its end, whichever way it goes.

use fraktor_remote_port::RemoteFlightRecorderPort;

use super::address_release::AddressRelease;
use crate::tcp::StdTcpListener;

/// Completes its [`AddressRelease`] when it is dropped.
struct CompletesOnDrop(AddressRelease);

impl Drop for CompletesOnDrop {
  fn drop(&mut self) {
    self.0.complete();
  }
}

/// A listener and the promise of its end.
///
/// Rust drops the fields in this order, so the socket is closed before anybody hears of it
/// (`SelectionHandler.scala:255-272`). That holds for a thread that panics or does not start, too.
pub(super) struct HeldListener {
  pub(super) listener: StdTcpListener,
  release: CompletesOnDrop,
}

impl HeldListener {
  pub(super) const fn new(listener: StdTcpListener, release: AddressRelease) -> Self {
    Self { listener, release: CompletesOnDrop(release) }
  }

  /// Closes the socket, tells `recorder`, and then those who wait.
  pub(super) fn close(self, recorder: &dyn RemoteFlightRecorderPort) {
    let Self { listener, release } = self;
    listener.close(recorder);
    drop(release);
  }
}
