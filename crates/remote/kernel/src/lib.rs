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

//! The Artery remote kernel provides sans-IO state machines for TCP framing, the envelope header,
//! the handshake, and compression tables (#2404). It builds with `no_std` and `alloc` by default.
//! Enable the `std` feature to link the standard library on a supported host.
//!
//! The kernel reads and writes bytes only through `fraktor-remote-port`; the pure judgments
//! live in `fraktor-remote-kernel-domain` (`docs/design/remote-port-plan.md` §1-§2).

#![cfg_attr(not(feature = "std"), no_std)]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]

extern crate alloc;

pub mod kernel;
