// SPDX-License-Identifier: Apache-2.0

//! `no_std + alloc` Embassy host adapter for `fraktor-actor-kernel` (#2063).
//!
//! Provides the runtime seam between `fraktor-actor-kernel` and an Embassy
//! single-executor event loop on Cortex-M microcontrollers (including RP2040
//! `thumbv6m-none-eabi` and RP2350 `thumbv8m.main-none-eabihf`) without pulling
//! board HAL crates into the core workspace:
//!
//! - [`EmbassyExecutionHost`] implements `fraktor_actor_port::ExecutionHost`
//!   under the `panic = "abort"` contract with pluggable monotonic clock
//!   (including optional `embassy-time` `Instant::now` integration),
//!   context identity, and hardware RNG hooks.
//! - [`EmbassyHost`] defines the hardware seam for monotonic time, timer
//!   arm/cancel, and executor pump notifications.
//! - [`EmbassyClock`] (and `EmbassyTimeClock` under the optional
//!   `embassy-time` feature) implements `fraktor_actor_port::Clock`.
//! - [`EmbassyWakeSignal`], [`EmbassyTaskSpawner`], [`EmbassyTaskJoin`],
//!   [`EmbassyBoundary`], [`EmbassyRuntimeSetup`], and [`EmbassyPump`] drive
//!   an `ActorSystem` cooperatively through a weak-reference `SystemDriver`.
//! - [`EmbassyProfile`] supplies bounded configuration defaults and documents
//!   the ISR handoff, `Result`/`ActorError` supervision, and `-Tlink.x -Tfraktor-ext.x`
//!   linker contracts for RAM-constrained Cortex-M targets.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod clock;
mod embassy_boundary;
mod embassy_execution_host;
mod embassy_host;
mod embassy_profile;
mod pump;
mod pump_setup;
mod runtime_setup;
mod task_join;
mod task_spawner;
#[cfg(feature = "embassy-time")]
mod time_clock;
mod wake_signal;

pub use clock::EmbassyClock;
pub use embassy_boundary::EmbassyBoundary;
pub use embassy_execution_host::EmbassyExecutionHost;
pub use embassy_host::EmbassyHost;
pub use embassy_profile::EmbassyProfile;
pub use pump::EmbassyPump;
pub use runtime_setup::EmbassyRuntimeSetup;
pub use task_join::EmbassyTaskJoin;
pub use task_spawner::EmbassyTaskSpawner;
#[cfg(feature = "embassy-time")]
pub use time_clock::EmbassyTimeClock;
pub use wake_signal::EmbassyWakeSignal;
