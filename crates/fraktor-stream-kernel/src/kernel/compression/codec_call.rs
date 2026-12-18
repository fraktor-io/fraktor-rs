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

//! Calls into a native codec port with the stages' failure handling.

use fraktor_stream_port::{IoErrorKind, PortIoError};

use crate::kernel::{
  compression::{zstd::ZstdError, DataFormatError},
  error::StreamError,
  io::{IllegalArgumentError, IllegalStateError},
};

/// Runs a codec call, turning a panic in the adaptor and the codec's error into a [`StreamError`]
/// of the exception type the original raises.
pub(crate) fn codec_call<R>(call: impl FnOnce() -> Result<R, PortIoError>) -> Result<R, StreamError> {
  StreamError::catching(call).and_then(|outcome| outcome.map_err(codec_error))
}

fn codec_error(error: PortIoError) -> StreamError {
  match error.kind() {
    | IoErrorKind::DataFormat => StreamError::from_error(DataFormatError::new(error.message())),
    | IoErrorKind::Zstd => StreamError::from_error(ZstdError::new(error.message())),
    | IoErrorKind::IllegalState => StreamError::from_error(IllegalStateError::new(error.message())),
    | IoErrorKind::InvalidArgument => StreamError::from_error(IllegalArgumentError::new(error.message())),
    | _ => StreamError::from_error(error),
  }
}
