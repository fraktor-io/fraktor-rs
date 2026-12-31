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
use tokio::sync::watch::Sender;

use crate::tcp::TokioTcpListener;

/// A listener and the sender whose drop tells of its end (`unbindPromise`, `TcpStages.scala:77`).
///
/// Rust drops the fields in this order, so the socket is closed before anybody hears of it
/// (`SelectionHandler.scala:255-272`). That holds for a task that is aborted, that panics, or whose runtime ends, too.
pub(super) struct HeldListener {
  pub(super) listener: TokioTcpListener,
  release: Sender<()>,
}

impl HeldListener {
  pub(super) const fn new(listener: TokioTcpListener, release: Sender<()>) -> Self {
    Self { listener, release }
  }

  /// Closes the socket, tells `recorder`, and then those who wait.
  pub(super) fn close(self, recorder: &dyn RemoteFlightRecorderPort) {
    let Self { listener, release } = self;
    listener.close(recorder);
    drop(release);
  }
}
