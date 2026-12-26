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

//! The error for a platform whose host DNS configuration cannot be read.

use core::fmt;
use std::error;

/// The reason [`SystemHostDnsConfiguration::new`](super::SystemHostDnsConfiguration::new)
/// would reject the host it runs on.
///
/// No platform is rejected any more: Windows, once rejected, now reads its
/// name servers from the IP Helper (issue #160). The type stays so that code
/// matching on the error still compiles. A host whose name servers cannot be
/// read can still set the `nameservers` setting explicitly with
/// the kernel's `NameserversSetting::Single` or `NameserversSetting::List`,
/// or pass its own
/// [`HostDnsConfiguration`](fraktor_actor_port::dns::HostDnsConfiguration) to the
/// kernel's `DnsSettingsValues::new`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnsupportedHostDnsPlatformError(());

impl fmt::Display for UnsupportedHostDnsPlatformError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(
      "reading the host DNS configuration is not supported on this platform; set the name servers explicitly",
    )
  }
}

impl error::Error for UnsupportedHostDnsPlatformError {}
