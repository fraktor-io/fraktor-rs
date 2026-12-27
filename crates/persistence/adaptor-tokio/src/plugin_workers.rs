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

//! Shared admission for all adapters using one runtime.

use std::sync::{mpsc::Sender, Arc, Mutex, PoisonError};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use tokio::runtime::Handle;

#[derive(Clone)]
pub(crate) struct PluginWorkers {
  pub(crate) handle: Handle,
  pub(crate) admission: Arc<Mutex<Option<Sender<()>>>>,
}

impl PluginWorkers {
  pub(crate) fn acquire(&self) -> Option<Sender<()>> {
    self.admission.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  pub(crate) fn begin_start(&self) -> Result<Sender<()>, ExtensionError> {
    self.acquire().ok_or_else(|| ExtensionError::new("RejectedExecutionException", "persistence runtime closed"))
  }

  pub(crate) fn close(&self) {
    self.admission.lock().unwrap_or_else(PoisonError::into_inner).take();
  }
}
