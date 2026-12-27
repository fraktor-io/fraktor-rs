// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Leases: at most one owner at a time holds a named resource.
//!
//! The port of the `coordination` module of Apache Pekko v2.0.0. A [`Lease`](lease::Lease) is
//! implemented outside this crate, registered in a
//! [`CoordinationSetup`](lease::config::CoordinationSetup), and looked up through the
//! [`LeaseProvider`](lease::provider::LeaseProvider).

#![no_std]

extern crate alloc;

pub mod lease;
