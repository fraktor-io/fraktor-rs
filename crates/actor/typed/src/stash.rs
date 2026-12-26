// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Buffers that keep messages aside for a behavior to handle later.

mod caught_failure;
mod effector_unstash;
mod stash_buffer;
mod stash_overflow_exception;
mod unstash_exception;

pub(crate) use caught_failure::CaughtFailure;
#[doc(hidden)]
pub use effector_unstash::EffectorUnstash;
pub use stash_buffer::StashBuffer;
pub use stash_overflow_exception::StashOverflowException;
pub(crate) use unstash_exception::UnstashException;
