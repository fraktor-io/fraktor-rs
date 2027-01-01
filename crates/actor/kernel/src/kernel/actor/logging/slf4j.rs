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

//! What a logger in the manner of `org.apache.pekko.event.slf4j.Slf4jLogger` logs for an event.

mod slf4j_mdc;
mod slf4j_record;
mod slf4j_system;

pub use slf4j_mdc::Slf4jMdc;
pub use slf4j_record::Slf4jRecord;
pub use slf4j_system::Slf4jSystem;
