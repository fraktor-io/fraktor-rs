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

//! What the transports ask the operating system for.

mod addresses;
mod connecting;
mod errors;
#[cfg(target_vendor = "apple")]
mod kernel_queue;
mod options;
#[cfg(not(target_vendor = "apple"))]
mod poll_set;
mod readiness;
mod retrying;
mod sending;
#[cfg(all(test, unix))]
mod socket_set_test;
mod wake;

pub(super) use addresses::{address_in_family, local_address, shown_address};
pub(super) use connecting::{is_connected, start_connecting};
pub(super) use errors::{closed_error, io_error, is_missing_family};
#[cfg(target_vendor = "apple")]
pub(super) use kernel_queue::SocketSet;
pub(super) use options::{apply_tcp_options, apply_udp_options, close_with_reset};
#[cfg(not(target_vendor = "apple"))]
pub(super) use poll_set::SocketSet;
pub(super) use readiness::Readiness;
pub(super) use retrying::retried;
pub(super) use sending::send_bytes;
pub(super) use wake::wake_up;
