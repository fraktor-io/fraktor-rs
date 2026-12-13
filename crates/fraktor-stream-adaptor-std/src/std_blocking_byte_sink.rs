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

//! A [`BlockingByteSinkPort`] over `std::io::Write` (`StreamConverters.fromOutputStream`).

use std::io::Write;

use fraktor_stream_port::{BlockingByteSinkPort, IoErrorKind, PortIoError};

use crate::io_error_conversion::to_port_error;

/// A writer the stage writes on its own thread.
pub struct StdBlockingByteSink {
  writer: Option<Box<dyn Write + Send>>,
}

impl StdBlockingByteSink {
  /// Wraps `writer`.
  #[must_use]
  pub fn new(writer: impl Write + Send + 'static) -> Self {
    Self { writer: Some(Box::new(writer)) }
  }

  fn writer(&mut self) -> Result<&mut (dyn Write + Send), PortIoError> {
    match self.writer.as_mut() {
      | Some(writer) => Ok(writer.as_mut()),
      | None => Err(PortIoError::new(IoErrorKind::Closed, "Stream closed")),
    }
  }
}

impl BlockingByteSinkPort for StdBlockingByteSink {
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    self.writer()?.write_all(bytes).map_err(|e| to_port_error(&e))
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    self.writer()?.flush().map_err(|e| to_port_error(&e))
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    match self.writer.take() {
      | Some(mut writer) => writer.flush().map_err(|e| to_port_error(&e)),
      | None => Ok(()),
    }
  }
}
