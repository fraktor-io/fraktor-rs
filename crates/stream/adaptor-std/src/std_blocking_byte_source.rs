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

//! A [`BlockingByteSourcePort`] over `std::io::Read` (`StreamConverters.fromInputStream`).

use std::io::{ErrorKind, Read};

use fraktor_stream_port::{BlockingByteSourcePort, IoErrorKind, PortIoError};

use crate::io_error_conversion::to_port_error;

/// A reader the stage reads on its own thread.
pub struct StdBlockingByteSource {
  reader: Option<Box<dyn Read + Send>>,
}

impl StdBlockingByteSource {
  /// Wraps `reader`.
  #[must_use]
  pub fn new(reader: impl Read + Send + 'static) -> Self {
    Self { reader: Some(Box::new(reader)) }
  }
}

impl BlockingByteSourcePort for StdBlockingByteSource {
  fn read(&mut self, buffer: &mut [u8]) -> Result<usize, PortIoError> {
    let reader = self.reader.as_mut().ok_or_else(|| PortIoError::new(IoErrorKind::Closed, "Stream closed"))?;
    loop {
      match reader.read(buffer) {
        | Err(error) if error.kind() == ErrorKind::Interrupted => {},
        | other => return other.map_err(|e| to_port_error(&e)),
      }
    }
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    drop(self.reader.take());
    Ok(())
  }
}
