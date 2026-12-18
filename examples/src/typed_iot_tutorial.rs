// SPDX-License-Identifier: Apache-2.0

//! Typed IoT tutorial actors shared by the `typed_iot_tutorial` example and its tests.
//!
//! Origin:
//! Pekko v2.0.0 `docs/src/test/scala/typed/tutorial_1/ActorHierarchyExperiments.scala`,
//! `docs/src/test/scala/typed/tutorial_2/IotSupervisor.scala`, and
//! `docs/src/test/scala/typed/tutorial_5/` (`Device`, `DeviceGroup`, `DeviceManager`, `DeviceGroupQuery`)

pub mod actor_hierarchy_experiments;
pub mod device;
pub mod device_coordinator;
pub mod device_group;
pub mod device_group_query;
mod iot_supervisor;

use std::sync::{Arc, Mutex, PoisonError};

pub use iot_supervisor::IotSupervisor;

fn record_event(log: &Arc<Mutex<Vec<String>>>, event: impl Into<String>) {
  log.lock().unwrap_or_else(PoisonError::into_inner).push(event.into());
}
