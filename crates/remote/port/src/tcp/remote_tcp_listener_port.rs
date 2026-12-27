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

//! A bound listener (`Tcp.ServerBinding`).

use alloc::{boxed::Box, string::String};
use core::{future::Future, pin::Pin};

use super::ConnectionAcceptor;

/// A listener that is bound to its address.
pub trait RemoteTcpListenerPort: Send + Sync {
  /// Hands every connection to `acceptor`, the ones that wait first. A call while it listens changes nothing.
  ///
  /// # Errors
  ///
  /// Returns why no connection will come. The listener has freed its address then.
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String>;

  /// Frees the address (`ServerBinding.unbind`). Ready once no connection comes any more. The call itself ends the
  /// listener, also when nobody polls the future.
  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}
