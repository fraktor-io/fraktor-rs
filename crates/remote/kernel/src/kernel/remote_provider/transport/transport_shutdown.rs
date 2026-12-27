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

//! The transport as the `RemotingTerminator` sees it (`RemoteActorRefProvider.scala:92`).

use core::future::Future;

use fraktor_actor_kernel::kernel::Done;

use super::{RemoteTransport, RemoteTransportError};
use crate::kernel::{shutdown::RemoteShutdownHandle, sync::Arc};

/// Hands the shutdown of a shared transport to the terminator.
pub(in crate::kernel::remote_provider) struct TransportShutdown(Arc<dyn RemoteTransport>);

impl TransportShutdown {
  pub(in crate::kernel::remote_provider) const fn new(transport: Arc<dyn RemoteTransport>) -> Self {
    Self(transport)
  }
}

impl RemoteShutdownHandle for TransportShutdown {
  type Error = RemoteTransportError;

  fn shutdown(&self) -> impl Future<Output = Result<Done, RemoteTransportError>> + Send + 'static {
    self.0.shutdown()
  }
}
