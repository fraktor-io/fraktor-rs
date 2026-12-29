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

//! What the remote deployer decides about a deployment section, a router and a path
//! (`RemoteDeployer.scala:35-56`, `RemoteRouterConfig.scala:87-93`, `RemoteActorRefProvider.scala:454-473`).

mod deploy_parse_verdict;
mod path_head;
mod remote_node_name;
mod remote_path_strip;
mod router_fallback_verdict;
mod router_shape;
mod setting_form;
mod setting_reading;
mod target_nodes;

#[cfg(test)]
#[path = "remote_deployer_test.rs"]
mod tests;

pub use deploy_parse_verdict::DeployParseVerdict;
pub use path_head::PathHead;
pub use remote_node_name::RemoteNodeName;
pub use remote_path_strip::RemotePathStrip;
pub use router_fallback_verdict::RouterFallbackVerdict;
pub use router_shape::RouterShape;
pub use setting_form::SettingForm;
pub use setting_reading::SettingReading;
pub use target_nodes::TargetNodes;
