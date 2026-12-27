// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Asynchronous injection into the outbound control stream.

use fraktor_stream_kernel::kernel::stage::callback::AsyncCallback;

/// Sends control messages to one materialization of the junction.
pub struct OutboundControlIngress<T>(AsyncCallback<T>);

impl<T> Clone for OutboundControlIngress<T> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<T: Send + 'static> OutboundControlIngress<T> {
  pub(crate) const fn new(callback: AsyncCallback<T>) -> Self {
    Self(callback)
  }

  /// Offers a message on the interpreter thread. A full control buffer drops the offer
  /// (Control.scala:235-250).
  pub fn send_control_message(&self, message: T) {
    self.0.invoke(message);
  }
}
