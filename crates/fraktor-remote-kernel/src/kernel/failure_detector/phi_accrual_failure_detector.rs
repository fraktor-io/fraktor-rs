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

//! Phi accrual failure detector, its settings, and its heartbeat history (`PhiAccrualFailureDetector.scala`).

mod heartbeat_history;
mod phi_accrual_failure_detector_value;
mod settings;

pub use heartbeat_history::HeartbeatHistory;
pub use phi_accrual_failure_detector_value::PhiAccrualFailureDetector;
pub use settings::PhiAccrualSettings;
