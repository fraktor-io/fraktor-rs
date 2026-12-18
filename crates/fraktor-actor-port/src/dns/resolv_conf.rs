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

//! The host's `resolv.conf` settings and the parser that reads them.
//!
//! Mirrors the types of `org/apache/pekko/io/dns/internal/ResolvConfParser.scala`.

mod parse_error;
mod parser;
mod resolv_conf_value;

pub use parse_error::ResolvConfParseError;
pub use parser::ResolvConfParser;
pub use resolv_conf_value::ResolvConf;
