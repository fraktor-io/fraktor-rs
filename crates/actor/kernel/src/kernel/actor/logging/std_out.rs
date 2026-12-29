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

//! The loggers that print log events to standard output.
//!
//! Mirrors `org.apache.pekko.event.Logging.StdOutLogger`,
//! `org.apache.pekko.event.Logging.StandardOutLogger`, and
//! `org.apache.pekko.event.Logging.DefaultLogger`.

mod default_logger;
mod standard_out_logger;
mod std_out_logger;

pub use default_logger::DefaultLogger;
pub use standard_out_logger::StandardOutLogger;
pub use std_out_logger::StdOutLogger;
