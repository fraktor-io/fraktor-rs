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

//! The kernel's uses of the execution host: catching a panic, raising it
//! again, and naming the caller's execution context.
//!
//! The kernel decides when to catch and what to do with a payload; the host
//! the final binary links decides how (`fraktor_actor_port::ExecutionHost`).

use fraktor_actor_port::{execution_context_id, execution_host, PanicPayload};

/// Runs `body`, and returns its payload instead when it unwinds.
use alloc::boxed::Box;
use alloc::string::String;
use core::any::{self, Any};
use core::mem;
use core::time::Duration;
pub(crate) fn catch_unwind<R>(body: impl FnOnce() -> R) -> Result<R, PanicPayload> {
  let mut body = Some(body);
  let mut result = None;
  execution_host().catch(&mut || {
    if let Some(body) = body.take() {
      result = Some(body());
    }
  })?;
  match result {
    | Some(result) => Ok(result),
    | None => panic!("the execution host returned without running the body"),
  }
}

/// Runs cleanup after a fatal delivery, keeping its original panic as the
/// one the caller receives. A cleanup panic's payload can also panic in `Drop`.
pub(crate) fn ignore_unwind(body: impl FnOnce()) {
  if let Err(payload) = catch_unwind(body) {
    if let Err(drop_failure) = catch_unwind(|| drop(payload)) {
      mem::forget(drop_failure);
    }
  }
}

/// Runs `settle` after `body` unwinds, then raises the original panic again.
pub(crate) fn settle_unwind<R>(body: impl FnOnce() -> R, settle: impl FnOnce()) -> R {
  match catch_unwind(body) {
    | Ok(result) => result,
    | Err(payload) => {
      settle();
      resume_panic(payload)
    },
  }
}

/// Names the type of a panic payload and the text it carries: `&str` and
/// `String` payloads by their own type and text, any other payload as a boxed
/// `Any` without text.
pub(crate) fn describe_panic_payload(payload: &(dyn Any + Send)) -> (&'static str, Option<String>) {
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (any::type_name::<&str>(), Some(String::from(*text)));
  }
  if let Some(text) = payload.downcast_ref::<String>() {
    return (any::type_name::<String>(), Some(text.clone()));
  }
  (any::type_name::<Box<dyn Any + Send>>(), None)
}

/// Raises `payload` as a panic, as the code that threw it did.
pub(crate) fn resume_panic(payload: PanicPayload) -> ! {
  execution_host().resume(payload)
}

/// Names the caller's execution context when the host can tell contexts
/// apart (on `std`, the thread).
pub(crate) fn context_id() -> Option<usize> {
  execution_context_id()
}

/// Draws a random number from the host's source of randomness.
pub(crate) fn random_u64() -> u64 {
  execution_host().random_u64()
}

/// Names the thread of the caller, when the host can name it.
pub(crate) fn current_thread_name() -> Option<String> {
  execution_host().current_thread_name()
}

/// Writes `line` to the standard output of the host, when it has one.
pub(crate) fn write_standard_out(line: &str) {
  execution_host().write_standard_out(line);
}

/// Writes `line` to the standard error of the host, when it has one.
pub(crate) fn write_standard_err(line: &str) {
  execution_host().write_standard_err(line);
}

/// Reads the host's monotonic wait clock, when it has one.
pub(crate) fn wait_time() -> Option<Duration> {
  execution_host().wait_time()
}
