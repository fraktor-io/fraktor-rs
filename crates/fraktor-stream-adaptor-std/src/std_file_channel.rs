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

//! A [`FileChannelPort`] over `std::fs::File`.

use std::{
  fs::File,
  io::{ErrorKind, Read, Seek, SeekFrom, Write},
};

use fraktor_stream_port::file::FileChannelPort;
use fraktor_stream_port::{IoErrorKind, PortIoError};

use crate::io_error_conversion::to_port_error;

/// An open file.
pub struct StdFileChannel {
  file: Option<File>,
}

impl StdFileChannel {
  /// Wraps an open `file`.
  #[must_use]
  pub const fn new(file: File) -> Self {
    Self { file: Some(file) }
  }

  fn file(&mut self) -> Result<&mut File, PortIoError> {
    self.file.as_mut().ok_or_else(|| PortIoError::new(IoErrorKind::Closed, "channel is closed"))
  }

  // Reads until `buffer` is full or the file ends, as the port's contract requires.
  fn fill(file: &mut File, buffer: &mut [u8]) -> Result<usize, PortIoError> {
    let mut filled = 0;
    while filled < buffer.len() {
      match file.read(&mut buffer[filled..]) {
        | Ok(0) => break,
        | Ok(read) => filled += read,
        | Err(error) if error.kind() == ErrorKind::Interrupted => {},
        | Err(error) => return Err(to_port_error(&error)),
      }
    }
    Ok(filled)
  }
}

impl FileChannelPort for StdFileChannel {
  // `FileChannel.read(dst, position)` does not move the channel's position, so the sequential
  // write position is restored after the read.
  fn read_at(&mut self, buffer: &mut [u8], position: u64) -> Result<usize, PortIoError> {
    let file = self.file()?;
    let current = file.stream_position().map_err(|e| to_port_error(&e))?;
    file.seek(SeekFrom::Start(position)).map_err(|e| to_port_error(&e))?;
    let filled = Self::fill(file, buffer);
    file.seek(SeekFrom::Start(current)).map_err(|e| to_port_error(&e))?;
    filled
  }

  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    self.file()?.write_all(bytes).map_err(|e| to_port_error(&e))
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    self.file()?.sync_all().map_err(|e| to_port_error(&e))
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    match self.file.take() {
      | Some(mut file) => file.flush().map_err(|e| to_port_error(&e)),
      | None => Ok(()),
    }
  }
}
