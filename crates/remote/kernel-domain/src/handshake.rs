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

//! Outbound handshake phases and inbound handshake admission (`Handshake.scala:43-63,81-219,242-335`).

mod callback_action;
mod handshake_acceptance;
mod handshake_kind;
mod handshake_phase;
mod input_disposition;
mod liveness_probe_interval;

#[cfg(test)]
#[path = "handshake_test.rs"]
mod tests;

pub use callback_action::CallbackAction;
pub use handshake_acceptance::HandshakeAcceptance;
pub use handshake_kind::HandshakeKind;
pub use handshake_phase::HandshakePhase;
pub use input_disposition::InputDisposition;
pub use liveness_probe_interval::LivenessProbeInterval;
