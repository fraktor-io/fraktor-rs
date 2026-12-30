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

//! The id of the TCP extension.

use alloc::boxed::Box;

use fraktor_actor_port::io::TcpTransport;

use super::{TcpExt, TcpSettings};
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::{ExtensionError, ExtensionId},
  },
  io::selection_handler::SelectionHandlerSettings,
  sync::Arc,
};

/// The id of the TCP extension, with the settings and the transport of the host.
///
/// Mirrors the object `Tcp`. The first lookup in a system starts the extension, and a later one gets the
/// same extension whatever id it uses.
pub struct TcpExtensionId {
  settings: TcpSettings,
  transport: Arc<dyn TcpTransport>,
}

impl TcpExtensionId {
  /// TCP with `settings` on `transport`.
  #[must_use]
  pub fn new(settings: TcpSettings, transport: Box<dyn TcpTransport>) -> Self {
    Self { settings, transport: Arc::from(transport) }
  }
}

impl ExtensionId for TcpExtensionId {
  type Ext = TcpExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<TcpExt, ExtensionError> {
    let settings = &self.settings;
    let transport = Arc::clone(&self.transport);
    let open_selector = Box::new(move |id, sink| transport.open_selector(id, sink));
    let selection = SelectionHandlerSettings::sharing(open_selector, system.locks())
      .with_max_channels_per_selector(settings.max_channels_per_selector())
      .with_selector_association_retries(settings.selector_association_retries)
      .with_worker_dispatcher(&settings.worker_dispatcher)
      .with_trace_logging(settings.trace_logging);
    TcpExt::start(system, settings.clone(), selection)
  }
}
