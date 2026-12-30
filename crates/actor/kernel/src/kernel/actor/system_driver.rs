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

//! Weak-reference driver for actor systems on single-threaded hosts.

#[cfg(test)]
mod caller_turn_test;
mod drive_end;
mod drive_step;
mod driver_attach_error;
mod system_driver_impl;
#[cfg(test)]
mod system_driver_test;

pub use drive_end::DriveEnd;
pub use drive_step::DriveStep;
pub use driver_attach_error::DriverAttachError;
pub use system_driver_impl::SystemDriver;
