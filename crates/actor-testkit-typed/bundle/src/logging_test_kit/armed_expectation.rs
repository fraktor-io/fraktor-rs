// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The filter of one `expect`, armed until the `expect` ends.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use crate::logging_test_kit::{armed_filter::ArmedFilter, log_listener::LogListener};

/// The filter of one `expect`, armed on its system's listener until this
/// value is dropped.
///
/// Mirrors the `try`/`finally` of `LoggingTestKitImpl.expect`: the filter is
/// removed when the block ends, whether it returns or panics.
pub(crate) struct ArmedExpectation {
  listener: Arc<LogListener>,
  filter: Arc<ArmedFilter>,
}

impl ArmedExpectation {
  /// Arms `filter` on `system`.
  pub(crate) fn arm(system: &ActorSystem, filter: Arc<ArmedFilter>) -> Self {
    let listener = LogListener::arm(system, Arc::clone(&filter));
    Self { listener, filter }
  }
}

impl Drop for ArmedExpectation {
  fn drop(&mut self) {
    self.listener.disarm(&self.filter);
  }
}
