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

use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind};
use crate::kernel::sync::Arc;

/// Runs `body`, and has `executor` report its panic.
pub(crate) fn report_panic_of(body: impl FnOnce(), executor: &Arc<dyn TaskExecutor>) {
  if let Err(payload) = catch_unwind(body) {
    report_panic(payload, executor);
  }
}

/// Has `executor` report the panic that `payload` comes from.
pub(crate) fn report_panic(payload: PanicPayload, executor: &Arc<dyn TaskExecutor>) {
  let (cause_type, message) = describe_panic_payload(payload.as_ref());
  ignore_unwind(|| executor.report_failure_with_cause(message.as_deref(), cause_type, Some(payload)));
}
