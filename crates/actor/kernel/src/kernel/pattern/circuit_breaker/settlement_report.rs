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

//! Who hears of a callback of a call that fails.

use alloc::boxed::Box;
use alloc::string::String;

use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::{ActorError, IntoCallbackResult};
use crate::kernel::execution_context::submit;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind, resume_panic};

/// Runs `settle`, a part of a call's settlement that Pekko runs as a completion
/// callback or as the task of the call timer on `context`
/// (`CircuitBreaker.scala:814-853`), and has `context` report an `Err` it
/// returns or a panic in it. What `settle` did before it failed stays done.
/// A host that cannot catch a panic lets it unwind; an `Err` is reported on
/// every host.
///
/// Such a callback is a task of `context` in Pekko, and a log handler that
/// throws on the report, or a cause whose message throws, fails that task. Here
/// the settlement runs where the call is polled, so a task of `context` fails
/// with the panic instead.
pub(super) fn settle_reported<R: IntoCallbackResult<()>>(context: &dyn TaskExecutor, settle: impl FnOnce() -> R) {
  let failure = match catch_unwind(|| settle().into_callback_result()) {
    | Ok(Ok(())) => return,
    | Ok(Err(error)) => Ok(error),
    | Err(payload) => Err(payload),
  };
  let report = || {
    let (message, cause_type, cause) = describe(failure);
    context.report_failure_with_cause(message.as_deref(), cause_type, Some(cause));
  };
  if let Err(payload) = catch_unwind(report) {
    ignore_unwind(|| drop(submit(context, Box::new(move || resume_panic(payload)))));
  }
}

fn describe(failure: Result<ActorError, PanicPayload>) -> (Option<String>, &'static str, PanicPayload) {
  match failure {
    | Ok(error) => (error.text(), error.cause_type(), Box::new(error)),
    | Err(payload) => {
      let (cause_type, message) = describe_panic_payload(payload.as_ref());
      (message, cause_type, payload)
    },
  }
}
