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

//! Pure judgments for built-in dispatchers, default-dispatcher `Pinned`
//! policy (#1566), parent dispatcher inheritance (`..`), bounded-mailbox
//! policies, and executor lifecycle.

mod actor_executor_placement;
mod application_claim;
mod creation_join;
mod default_dispatcher_policy;
mod dispatcher_kind_tag;
mod dispatcher_lifecycle;
mod dispatcher_lookup_verdict;
mod dispatcher_ref;
mod dispatcher_selection;
mod execution_context_target;
mod fifo_policy;
mod interceptor_target;
mod lifecycle_step;
pub mod mailbox;
mod module_dispatcher_policy;
mod observer_lifecycle;
mod push_timeout;
mod shutdown_schedule;
mod unavailable_executor;

#[cfg(test)]
mod creation_join_test;
#[cfg(test)]
mod dispatcher_ref_test;
#[cfg(test)]
mod dispatcher_selection_test;
#[cfg(test)]
mod interceptor_target_test;

pub use actor_executor_placement::ActorExecutorPlacement;
pub use application_claim::ApplicationClaim;
pub use creation_join::CreationJoin;
pub use default_dispatcher_policy::DefaultDispatcherPolicy;
pub use dispatcher_kind_tag::DispatcherKindTag;
pub use dispatcher_lifecycle::DispatcherLifecycle;
pub use dispatcher_lookup_verdict::DispatcherLookupVerdict;
pub use dispatcher_ref::DispatcherRef;
pub use dispatcher_selection::DispatcherSelection;
pub use execution_context_target::ExecutionContextTarget;
pub use fifo_policy::FifoPolicy;
pub use interceptor_target::InterceptorTarget;
pub use lifecycle_step::LifecycleStep;
pub use module_dispatcher_policy::ModuleDispatcherPolicy;
pub use observer_lifecycle::ObserverLifecycle;
pub use push_timeout::PushTimeout;
pub use shutdown_schedule::ShutdownSchedule;
pub use unavailable_executor::UnavailableExecutor;
