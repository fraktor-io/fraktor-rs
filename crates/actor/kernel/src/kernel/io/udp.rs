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

//! UDP for actors.
//!
//! Mirrors `org.apache.pekko.io.Udp`. [`UdpExtensionId`] with
//! [`manager_ref`](super::manager_ref) gives the manager, which takes the commands of the [`protocol`]. The
//! program names the transport of its host. [`UdpSettings`] checks the numbers of `pekko.io.udp`.

mod actors;
pub mod protocol;
mod udp_ext;
mod udp_extension_id;
mod udp_settings;
mod udp_settings_config;
mod udp_settings_error;

pub use udp_ext::UdpExt;
pub use udp_extension_id::UdpExtensionId;
pub use udp_settings::UdpSettings;
pub use udp_settings_config::UdpSettingsConfig;
pub use udp_settings_error::UdpSettingsError;
