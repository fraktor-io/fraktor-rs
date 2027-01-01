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
//! The typed layer contains the panics of its users through
//! [`catch_unwind`] and [`ignore_unwind`] as well.

use fraktor_actor_port::{execution_host, PanicPayload};

use alloc::boxed::Box;
use alloc::string::String;
use core::any::{self, Any};
use core::mem;
use core::time::Duration;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::OwnerRecord;

/// Runs `body`, and returns its payload instead when it unwinds.
///
/// # Errors
///
/// Returns the payload of the panic of `body`.
///
/// # Panics
///
/// Panics when the execution host returns without running `body`.
pub fn catch_unwind<R>(body: impl FnOnce() -> R) -> Result<R, PanicPayload> {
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
pub fn ignore_unwind(body: impl FnOnce()) {
  if let Err(payload) = catch_unwind(body) {
    if let Err(drop_failure) = catch_unwind(|| drop(payload)) {
      mem::forget(drop_failure);
    }
  }
}

/// Lends `value` to `body` and drops it behind it, keeping the panic of that drop inside.
///
/// A plain argument drops while a panic of `body` unwinds, and a drop that panics there aborts the
/// process. Here the panic of `body` reaches the caller, whatever the drop does. It is for a value of
/// the user, such as a caught failure, that is reported to other code of the user.
pub(crate) fn with_quiet_drop<T>(value: T, body: impl FnOnce(&T)) {
  let value = DropOneByOne(Some(value));
  if let Some(value) = value.as_ref() {
    body(value);
  }
}

/// Drops `values` one at a time. When the drop of one panics, the others are dropped before the
/// panic goes on, so that none of them panics into its unwind.
pub(crate) fn drop_each<T>(values: impl IntoIterator<Item = T>) {
  drop_each_with(values, drop);
}

/// Gives `values` to `drop_one` one at a time. When it unwinds, the values behind that one are
/// dropped before the panic goes on.
pub(crate) fn drop_each_with<T>(values: impl IntoIterator<Item = T>, mut drop_one: impl FnMut(T)) {
  let mut values = values.into_iter();
  while let Some(value) = values.next() {
    settle_unwind(|| drop_one(value), || drop_each_quietly(values.by_ref()));
  }
}

/// Drops `values` one at a time, and keeps every panic inside.
fn drop_each_quietly<T>(values: impl IntoIterator<Item = T>) {
  values.into_iter().for_each(|value| ignore_unwind(|| drop(value)));
}

/// Two values of one owner, such as an error and the failure below it. They go one by one, in their
/// order. The first panic goes on once both of them are gone, and a second one stays inside (#3907).
///
/// As two fields of the owner, the second one would panic into the unwind of the first one, which
/// ends the process. [`DropOneByOne`] keeps every panic inside, so it is for owners that nobody
/// expects to tell of one.
#[derive(Clone, Debug)]
pub(crate) struct DropBoth<A, B> {
  first: Option<A>,
  second: Option<B>,
}

impl<A, B> DropBoth<A, B> {
  pub(crate) const fn new(first: Option<A>, second: Option<B>) -> Self {
    Self { first, second }
  }

  pub(crate) const fn first(&self) -> Option<&A> {
    self.first.as_ref()
  }

  pub(crate) const fn second(&self) -> Option<&B> {
    self.second.as_ref()
  }
}

impl<A, B> Drop for DropBoth<A, B> {
  fn drop(&mut self) {
    let Self { first, second } = self;
    settle_unwind(|| drop(first.take()), || ignore_unwind(|| drop(second.take())));
    drop(second.take());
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

/// Names the caller's execution context: by the execution host (on `std`, the
/// thread), or else by `boundary`, which answers with `ShardBoundary::reentry_context_id`.
/// It is asked only when the host names nobody. It is a function, because this module lies below
/// the executor and does not know its boundary.
///
/// Returns `None` when neither names it, and never `Some(usize::MAX)`, the
/// number that names no context (`ExecutionHost::context_id`).
///
/// Every comparison of contexts above the locks asks here, on both sides. A
/// caller that has no boundary passes `None`, and then only the host counts. Two
/// sides that asked different sources did not know each other where only the
/// boundary names the contexts (#3952). The locks of `kernel::sync` lie below the
/// boundary and ask the host themselves (`OwnerRecord::caller`). `syn-check`'s
/// `direct-context-id` rejects a direct question to the host everywhere else.
#[inline]
pub(crate) fn effective_context_id(boundary: Option<&dyn Fn() -> Option<usize>>) -> Option<usize> {
  OwnerRecord::caller().or_else(|| OwnerRecord::named(boundary.and_then(|boundary| boundary())))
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
