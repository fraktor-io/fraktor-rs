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

//! An observer that waits for its connection.

use fraktor_remote_port::tcp::{RemoteTcpConnectionPort, RemoteTcpObserver};

/// Tells the observer that there will be no connection when the runtime drops the task that opens it.
pub(super) struct PendingObserver {
  observer: Option<Box<dyn RemoteTcpObserver>>,
}

impl PendingObserver {
  pub(super) const fn new(observer: Box<dyn RemoteTcpObserver>) -> Self {
    Self { observer: Some(observer) }
  }

  /// Hands over `connection` and returns the observer for its events.
  pub(super) fn connected(
    mut self,
    connection: Box<dyn RemoteTcpConnectionPort>,
  ) -> Option<Box<dyn RemoteTcpObserver>> {
    let observer = self.observer.take()?;
    observer.connected(connection);
    Some(observer)
  }

  pub(super) fn failed(mut self, reason: String) {
    if let Some(observer) = self.observer.take() {
      observer.connect_failed(reason);
    }
  }
}

impl Drop for PendingObserver {
  fn drop(&mut self) {
    if let Some(observer) = self.observer.take() {
      observer.connect_failed("the Tokio runtime has stopped".to_owned());
    }
  }
}
