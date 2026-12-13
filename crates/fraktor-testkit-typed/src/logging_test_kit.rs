// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the log events a system publishes while a block of test code runs.
//!
//! Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.LoggingTestKit` and
//! `org.apache.pekko.actor.testkit.typed.LoggingEvent`.

mod armed_expectation;
mod armed_filter;
mod cause_filter;
mod listener_state;
mod log_listener;
mod logging_event;
mod logging_test_kit_value;

pub use logging_event::LoggingEvent;
pub use logging_test_kit_value::LoggingTestKit;
