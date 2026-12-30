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

//! UDP with one peer for actors.
//!
//! Mirrors `org.apache.pekko.io.UdpConnected`. [`UdpConnectedExtensionId`] with
//! [`manager_ref`](super::manager_ref) gives the manager, which takes the commands of the [`protocol`].

mod actors;
pub mod protocol;
mod udp_connected_ext;
mod udp_connected_extension_id;
mod udp_connected_settings;

pub use udp_connected_ext::UdpConnectedExt;
pub use udp_connected_extension_id::UdpConnectedExtensionId;
pub use udp_connected_settings::UdpConnectedSettings;
