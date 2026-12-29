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

//! Value objects of the actor system and its paths.

mod actor_path_uid;
pub mod actor_ref_provider;
mod address;
mod catch_up_tick_budget;
mod catch_up_turn;
mod clock_verdict;
mod dead_letter_shutdown_policy;
mod deploy_setting;
mod idle_ticks;
mod merge_shape;
mod pool_mailbox_decision;
mod pool_mailbox_setting;
mod selection_anchor;
mod selection_element_verdict;
mod setting_retention;
mod setting_shadowing;
mod setting_shape;
mod shutdown_hook_policy;
mod system_terminate_decision;
mod tasks_to_file;
mod wheel_slot;
mod wheel_turn;

pub use actor_path_uid::ActorPathUid;
pub use address::Address;
pub use catch_up_tick_budget::CatchUpTickBudget;
pub use catch_up_turn::CatchUpTurn;
pub use clock_verdict::ClockVerdict;
pub use dead_letter_shutdown_policy::DeadLetterShutdownPolicy;
pub use deploy_setting::DeploySetting;
pub use idle_ticks::idle_ticks;
pub use merge_shape::MergeShape;
pub use pool_mailbox_decision::PoolMailboxDecision;
pub use pool_mailbox_setting::PoolMailboxSetting;
pub use selection_anchor::SelectionAnchor;
pub use selection_element_verdict::SelectionElementVerdict;
pub use setting_retention::SettingRetention;
pub use setting_shadowing::SettingShadowing;
pub use setting_shape::SettingShape;
pub use shutdown_hook_policy::ShutdownHookPolicy;
pub use system_terminate_decision::SystemTerminateDecision;
pub use tasks_to_file::tasks_to_file;
pub use wheel_slot::WheelSlot;
pub use wheel_turn::WheelTurn;
