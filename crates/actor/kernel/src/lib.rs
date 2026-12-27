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

//! The kernel of the actor system: the part that runs without the standard
//! library and reaches its environment through the ports of
//! `fraktor-actor-port` alone (#931 S10-3, #950).
//!
//! The root holds the `kernel` module (design D5), so a type's path is
//! `fraktor_actor_kernel::kernel::<module>::<type>`. The kernel defines no
//! execution host: the final binary links exactly one, which the bundle
//! `fraktor-actor` defines (design §2.8).

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
// The kernel's unit tests run on a host with std (#967, design §9.1).
#[cfg(test)]
extern crate std;

pub mod kernel;
