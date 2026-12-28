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

//! Errors for input buffer size validation (`ActorMaterializer.scala:259-265`).

/// Validation errors for stream input buffer size settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputBufferError {
  /// `initial_input_buffer_size` was zero.
  InitialMustBePositive,
  /// `max_input_buffer_size` was zero or not a power of two.
  MaxMustBePowerOfTwo,
  /// `initial_input_buffer_size` exceeded `max_input_buffer_size`.
  InitialExceedsMax,
}
