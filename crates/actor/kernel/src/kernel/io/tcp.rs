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

//! TCP for actors.
//!
//! Mirrors `org.apache.pekko.io.Tcp`. [`TcpExtensionId`] with [`manager_ref`](super::manager_ref) gives the
//! manager, which takes the commands of the [`protocol`]. The program names the transport of its host.

mod actors;
pub mod protocol;
mod tcp_ext;
mod tcp_extension_id;
mod tcp_settings;
mod tcp_settings_error;

pub use tcp_ext::TcpExt;
pub use tcp_extension_id::TcpExtensionId;
pub use tcp_settings::TcpSettings;
pub use tcp_settings_error::TcpSettingsError;
