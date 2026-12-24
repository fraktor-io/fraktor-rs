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

//! Execution contexts that wrap another context, ported from
//! `org.apache.pekko.util`.

mod panic_report;
mod serialized_suspendable_execution_context;

pub(crate) use panic_report::{report_panic, report_panic_of};
pub use serialized_suspendable_execution_context::SerializedSuspendableExecutionContext;
