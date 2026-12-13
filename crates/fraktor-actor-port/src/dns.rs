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

//! The port for the host's DNS configuration, and the parsing of
//! `resolv.conf` and of a name server's address.

mod host_dns_configuration;
mod nameserver_address_error;
mod nameserver_address_parser;
mod resolv_conf;
mod resolv_conf_parse_error;
mod resolv_conf_parser;

pub use host_dns_configuration::HostDnsConfiguration;
pub use nameserver_address_error::NameserverAddressError;
pub use nameserver_address_parser::parse_nameserver_address;
pub use resolv_conf::ResolvConf;
pub use resolv_conf_parse_error::ResolvConfParseError;
pub use resolv_conf_parser::ResolvConfParser;
