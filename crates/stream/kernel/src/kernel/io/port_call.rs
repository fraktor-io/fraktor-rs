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

//! Calls into an IO port with the stage's failure handling.

use alloc::boxed::Box;

use fraktor_stream_port::PortIoError;

use crate::kernel::error::StreamError;

/// Runs a port call, turning its error and a panic in the adaptor into a [`StreamError`], so the
/// stage state taken out of its `SharedCore` is always put back and the `IoResult` completes.
pub(crate) fn port_call<R>(call: impl FnOnce() -> Result<R, PortIoError>) -> Result<R, StreamError> {
  StreamError::catching(call).and_then(|outcome| outcome.map_err(StreamError::from_error))
}

/// Closes `port` and then drops it, each in its own guarded call, and keeps the first failure.
///
/// The port stays owned outside the call that closes it, so a panic in `close` does not drop the
/// port while unwinding: a panicking `Drop` then would abort the process.
pub(crate) fn close_port<P: ?Sized>(
  mut port: Box<P>,
  close: impl FnOnce(&mut P) -> Result<(), PortIoError>,
) -> Result<(), StreamError> {
  let closed = port_call(|| close(&mut port));
  let dropped = port_call(move || {
    drop(port);
    Ok(())
  });
  closed.and(dropped)
}
