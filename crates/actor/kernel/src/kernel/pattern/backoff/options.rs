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

//! The options of the backoff supervisors and the errors they are rejected with.
//!
//! Mirrors `org.apache.pekko.pattern.BackoffOptions` and its on-stop and
//! on-failure variants (`actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala`).

mod backoff_on_failure_options;
mod backoff_on_stop_options;
mod backoff_options;
mod backoff_options_error;

pub use backoff_on_failure_options::BackoffOnFailureOptions;
pub use backoff_on_stop_options::BackoffOnStopOptions;
pub use backoff_options::BackoffOptions;
pub use backoff_options_error::BackoffOptionsError;
