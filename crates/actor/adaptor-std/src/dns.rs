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

//! The host's DNS configuration and its network interfaces as the operating
//! system gives them, and the platforms the configuration cannot be read on.

mod system_host_dns_configuration;
mod system_network_interfaces;
mod unsupported_host_dns_platform_error;
mod windows_adapter;
mod windows_ip_helper;

pub use system_host_dns_configuration::SystemHostDnsConfiguration;
pub use system_network_interfaces::SystemNetworkInterfaces;
pub use unsupported_host_dns_platform_error::UnsupportedHostDnsPlatformError;
