// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal behavior implementations for typed actors.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.BehaviorImpl`
//! and `InterceptorImpl`.

mod erased_interceptor_behavior;
mod erased_receive_behavior;
mod erased_stateful_behavior;
mod exclusive_borrow_cell;
mod exclusive_borrow_guard;
mod interceptor_behavior;
mod interceptor_decision;
mod log_messages_interceptor;
mod monitor_interceptor;
mod owned_behavior_state;
mod partial_any_receive;
mod receive_behavior;
mod stateful_behavior;
mod transform_messages_interceptor;
mod with_mdc_behavior_interceptor;

pub(crate) use erased_interceptor_behavior::ErasedInterceptorBehavior;
pub(crate) use erased_receive_behavior::ErasedReceiveBehavior;
pub(crate) use erased_stateful_behavior::ErasedStatefulBehavior;
use exclusive_borrow_cell::ExclusiveBorrowCell;
use exclusive_borrow_guard::ExclusiveBorrowGuard;
pub(crate) use interceptor_behavior::InterceptorBehavior;
pub(crate) use interceptor_decision::InterceptorDecision;
pub(crate) use log_messages_interceptor::LogMessagesInterceptor;
pub(crate) use monitor_interceptor::MonitorInterceptor;
use owned_behavior_state::OwnedBehaviorState;
pub(crate) use partial_any_receive::PartialAnyReceive;
pub(crate) use receive_behavior::ReceiveBehavior;
pub(crate) use stateful_behavior::StatefulBehavior;
pub(crate) use transform_messages_interceptor::TransformMessagesInterceptor;
pub(crate) use with_mdc_behavior_interceptor::WithMdcBehaviorInterceptor;
