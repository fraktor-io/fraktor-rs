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

//! Admission and termination of Artery messages after deserialization.

mod inbound_admission_decision;
mod inbound_gate_action;
mod termination_hint_action;
mod termination_hint_decision;

#[cfg(test)]
#[path = "artery_handshake_stage_test.rs"]
mod tests;

pub use inbound_admission_decision::{decide_inbound_gate, notify_quarantine, registration_candidate};
pub use inbound_gate_action::InboundGateAction;
pub use termination_hint_action::TerminationHintAction;
pub use termination_hint_decision::on_termination_hint;
