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

//! Remote deployment admission (`DaemonMsgCreateSerializer.scala:182-256`) and configuration
//! equality (`MiscMessageSerializerSpec.scala:127-128,195-205`).

mod argument_layout;
mod deployment_admission;
mod wire_config_eq;

#[cfg(test)]
#[path = "remote_deployment_test.rs"]
mod tests;

pub use argument_layout::ArgumentLayout;
pub use deployment_admission::DeploymentAdmission;
pub use wire_config_eq::wire_config_eq;
