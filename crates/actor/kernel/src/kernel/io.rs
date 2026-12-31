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

//! I/O building blocks that do not depend on a platform.

mod buffer_allocation_error;
mod buffer_lease;
mod buffer_pool;
pub mod dns;
mod dns_ext;
mod dns_extension_id;
mod io_extension;
pub mod selection_handler;
pub mod tcp;
pub mod udp;
pub mod udp_connected;
mod udp_shared;

pub use buffer_allocation_error::BufferAllocationError;
pub use buffer_lease::BufferLease;
pub use buffer_pool::BufferPool;
pub use dns_ext::DnsExt;
pub use dns_extension_id::DnsExtensionId;
pub use io_extension::{manager_ref, IoExtension};
