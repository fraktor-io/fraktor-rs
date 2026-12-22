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

//! A [`FileChannelOpenerPort`] over `std::fs` (`IOSources.scala:68-79`, `FileIO.toPath`).

use std::{
  fs::{self, OpenOptions},
  io::{Seek, SeekFrom},
};

use fraktor_stream_port::file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions};
use fraktor_stream_port::{IoErrorKind, PortIoError};

use crate::{io_error_conversion::to_port_error, StdFileChannel};

/// Opens files of the local file system.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdFileChannelOpener;

impl FileChannelOpenerPort for StdFileChannelOpener {
  fn open_read(&self, path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    let metadata = fs::metadata(path).map_err(|e| to_port_error(&e))?;
    if metadata.is_dir() {
      return Err(PortIoError::new(IoErrorKind::IsDirectory, format!("Path '{path}' is a directory")));
    }
    let file = fs::File::open(path).map_err(|e| to_port_error(&e))?;
    Ok(Box::new(StdFileChannel::new(file)))
  }

  fn open_write(
    &self,
    path: &str,
    options: FileWriteOptions,
    start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    if options.append && options.truncate {
      return Err(PortIoError::new(IoErrorKind::InvalidArgument, "APPEND + TRUNCATE_EXISTING not allowed"));
    }
    let mut open = OpenOptions::new();
    open.write(true);
    if options.append {
      open.append(true);
    }
    if options.create_new {
      open.create_new(true);
    } else if options.create {
      open.create(true);
    }
    if options.truncate {
      open.truncate(true);
    }
    let mut file = open.open(path).map_err(|e| to_port_error(&e))?;
    if start_position > 0 && !options.append {
      file.seek(SeekFrom::Start(start_position)).map_err(|e| to_port_error(&e))?;
    }
    Ok(Box::new(StdFileChannel::new(file)))
  }
}
