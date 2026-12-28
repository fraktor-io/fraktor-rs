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

//! The filters a log publisher asks before it publishes an event.
//!
//! Mirrors `org.apache.pekko.event.LoggingFilter` and
//! `org.apache.pekko.event.DefaultLoggingFilter`, together with the setup that
//! names the filter an actor system uses.

mod default_logging_filter;
mod logging_filter;
mod logging_filter_setup;

pub use default_logging_filter::DefaultLoggingFilter;
pub use logging_filter::LoggingFilter;
pub use logging_filter_setup::LoggingFilterSetup;
