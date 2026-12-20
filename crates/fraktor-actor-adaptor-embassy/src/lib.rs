// SPDX-License-Identifier: Apache-2.0

//! `no_std + alloc` Embassy host adapter walking skeleton for `fraktor-actor-kernel` (#2063).
//!
//! Provides the runtime seam between `fraktor-actor-kernel` and an Embassy
//! single-executor event loop on Cortex-M microcontrollers (including RP2040
//! `thumbv6m-none-eabi` and RP2350 `thumbv7em-none-eabihf`) without pulling
//! board HAL crates into the core workspace:
//!
//! - [`EmbassyExecutionHost`] implements `fraktor_actor_port::ExecutionHost`
//!   under the `panic = "abort"` contract with pluggable monotonic clock,
//!   context identity, and hardware RNG hooks.
//! - [`EmbassyHost`] defines the hardware seam for monotonic time, timer
//!   arm/cancel, and executor pump notifications.
//! - [`EmbassyWakeSignal`], [`EmbassyTaskSpawner`], [`EmbassyTaskJoin`],
//!   [`EmbassyBoundary`], and [`EmbassyDriver`] drive `ActorSystem::drive_async`
//!   cooperatively.
//! - [`EmbassyProfile`] supplies bounded configuration defaults for
//!   RAM-constrained Cortex-M targets.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod embassy_boundary;
mod embassy_driver;
mod embassy_execution_host;
mod embassy_host;
mod embassy_profile;
mod task_join;
mod task_spawner;
mod wake_signal;

pub use embassy_boundary::EmbassyBoundary;
pub use embassy_driver::EmbassyDriver;
pub use embassy_execution_host::EmbassyExecutionHost;
pub use embassy_host::EmbassyHost;
pub use embassy_profile::EmbassyProfile;
pub use task_join::EmbassyTaskJoin;
pub use task_spawner::EmbassyTaskSpawner;
pub use wake_signal::EmbassyWakeSignal;
