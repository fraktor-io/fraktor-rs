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

//! Conversion of a port protocol violation into a stage failure.

use alloc::format;

use fraktor_stream_kernel_domain::port::PortProtocolError;

use crate::kernel::error::StreamError;

/// Turns a port protocol violation of a timed stage into the error that fails the stage.
pub(crate) fn protocol_failure(error: PortProtocolError) -> StreamError {
  StreamError::from_message(format!("port protocol violation: {error:?}"))
}
