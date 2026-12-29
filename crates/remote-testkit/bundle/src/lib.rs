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

//! Deterministic fake implementations of `fraktor-remote-port` traits for testing (#550).
//!
//! Provides [`FakeClock`], [`FakeTimer`], and [`FakeTransport`] so remoting unit specs and MBT
//! replays run deterministically without real wall-clock sleeps or OS sockets.
//!
//! The module [`testconductor`] has the controller and the barriers of multi-node tests (#459).

#![deny(
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

// The linked boundary symbols of a test that builds streams or actors.
extern crate fraktor_testkit as _;

mod fake_clock;
mod fake_timer;
mod fake_transport;
pub mod testconductor;

pub use fake_clock::FakeClock;
pub use fake_timer::FakeTimer;
pub use fake_transport::FakeTransport;
