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

//! Deployment: the typed reading of `pekko.actor.deployment` sections
//! and the lookup of the resulting [`Deploy`] values by actor path.
//!
//! Mirrors `org.apache.pekko.actor.Deployer` and the values it produces
//! (`Deploy`, `Scope`, `LocalScope`). The original reads HOCON; the port takes typed
//! [`DeploymentSection`] values instead.

mod custom_router_registry;
mod default_resizer;
mod deploy_error;
mod deploy_value;
mod deployed_resizer;
mod deployed_router;
mod deployer_value;
mod deployment_section;
mod deployment_value;
mod deployment_value_error;
mod group_kind;
mod local_scope;
mod number_of_instances;
mod optimal_size_exploring_resizer_section;
mod resizer_section;
mod router_selection;
mod scope;
mod setting_tree;
mod typed_setting;

pub use custom_router_registry::CustomRouterRegistry;
pub use default_resizer::DefaultResizer;
pub use deploy_error::DeployError;
pub(crate) use deploy_value::classify_dispatcher_ref;
pub use deploy_value::{Deploy, DISPATCHER_SAME_AS_PARENT};
pub use deployed_resizer::DeployedResizer;
pub use deployed_router::DeployedRouter;
pub use deployer_value::Deployer;
pub use deployment_section::DeploymentSection;
pub use deployment_value::DeploymentValue;
pub use deployment_value_error::DeploymentValueError;
pub use group_kind::GroupKind;
pub use local_scope::LocalScope;
pub use number_of_instances::NumberOfInstances;
pub use optimal_size_exploring_resizer_section::OptimalSizeExploringResizerSection;
pub use resizer_section::ResizerSection;
pub use router_selection::{
  RouterSelection, BALANCING_POOL_FQCN, BROADCAST_GROUP_FQCN, BROADCAST_POOL_FQCN, CONSISTENT_HASHING_GROUP_FQCN,
  CONSISTENT_HASHING_POOL_FQCN, NO_ROUTER_FQCN, RANDOM_GROUP_FQCN, RANDOM_POOL_FQCN, ROUND_ROBIN_GROUP_FQCN,
  ROUND_ROBIN_POOL_FQCN, SCATTER_GATHER_GROUP_FQCN, SCATTER_GATHER_POOL_FQCN, SMALLEST_MAILBOX_POOL_FQCN,
  TAIL_CHOPPING_GROUP_FQCN, TAIL_CHOPPING_POOL_FQCN,
};
pub use scope::Scope;
