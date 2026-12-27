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

//! Where a panic goes that must not unwind into the caller.

use super::SubmitFailure;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::sync::Arc;

/// Runs `body`, and has `executor` report its panic.
pub(crate) fn report_panic_of(body: impl FnOnce(), executor: &Arc<dyn TaskExecutor>) {
  if let Err(payload) = catch_unwind(body) {
    SubmitFailure::Unwound(payload).report_to(executor);
  }
}
