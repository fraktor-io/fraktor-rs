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

//! Executor-independent persistence operations for synchronous workers.

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::doc_markdown)]

use core::{
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::PortFuture;

/// Polls a persistence operation on a worker whose producer can progress independently.
///
/// Give each operation a waker and a wait function sharing a latched notification.
/// A wake during polling must remain visible to `wait`. Consume the notification
/// once, coalesce duplicates and recheck after spurious returns. Check shutdown
/// and deadlines even if each poll wakes the worker immediately.
///
/// The worker must hold no external locks while polling, waiting or dropping the operation.
///
/// # Errors
///
/// Returns the host's wait error on shutdown or timeout. Interrupting a pending
/// write does not establish whether the store committed it.
pub fn drive<F: PortFuture, E>(
  operation: F,
  waker: &Waker,
  mut wait: impl FnMut() -> Result<(), E>,
) -> Result<F::Output, E> {
  let mut operation = pin!(operation);
  let mut cx = Context::from_waker(waker);
  loop {
    match operation.as_mut().poll(&mut cx) {
      | Poll::Ready(output) => return Ok(output),
      | Poll::Pending => wait()?,
    }
  }
}
