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

//! Remote kernel modules: artery utilities, framing, envelope, control, control junction,
//! queue distribution, handshake, quarantine, compression, connection, failure detector,
//! instruments.
//!
//! The sketch and the heavy hitters behind [`compression`] are internal, as in Pekko
//! (`TopHeavyHitters.scala:22`, `CountMinSketch.java:21`). Another crate can name `compression`:
//!
//! ```no_run
//! use fraktor_remote_kernel::kernel::compression as _;
//! ```
//!
//! It cannot name `compress`:
//!
//! ```compile_fail,E0603
//! use fraktor_remote_kernel::kernel::compress as _;
//! ```

pub mod artery;
pub mod association;
pub(crate) mod compress;
pub mod compression;
pub mod connection;
pub mod control;
pub mod control_junction;
pub mod envelope;
pub mod event_log;
pub mod failure_detector;
pub mod flush;
pub mod framing;
pub mod handshake;
pub mod instrument;
pub mod large_message;
pub mod quarantine;
pub mod queue_distribution;
pub mod remote_daemon;
pub mod remote_deployer;
pub mod remote_deployment_watcher;
pub mod remote_provider;
pub mod remote_watcher;
pub mod routing;
pub mod serialization;
pub mod shutdown;
pub(crate) mod sync;
pub mod system_message;
pub mod timer;
