// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Materialized control-stream endpoints (Control.scala:86-115,185-189).

mod control_message_subject;
mod outbound_control_ingress;

pub(crate) use control_message_subject::Registration;
pub use control_message_subject::{ControlMessageObserver, ControlMessageSubject};
pub use outbound_control_ingress::OutboundControlIngress;
