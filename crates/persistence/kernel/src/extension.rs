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

//! The extension that finds the persistence plugins of an actor system.

mod durable_state_store_extension_id;
mod durable_state_store_registry;
mod durable_state_store_registry_extension;
mod durable_state_store_settings;
mod lazy_value;
mod persistence_dispatchers;
mod persistence_extension;
mod persistence_settings;
mod persistence_setup;
mod persistence_value;
mod plugin_holder;
mod plugin_holder_extension_id;
mod plugin_log;
mod plugin_lookup_error;
mod plugin_settings;
mod runtime_plugin_config;
mod slice_range_error;
pub(crate) mod termination_drain;

pub use durable_state_store_registry::DurableStateStoreRegistry;
pub use durable_state_store_registry_extension::DurableStateStoreRegistryExtension;
pub use durable_state_store_settings::DurableStateStoreSettings;
pub use persistence_dispatchers::PersistenceDispatchers;
pub use persistence_extension::PersistenceExtension;
pub use persistence_settings::PersistenceSettings;
pub use persistence_setup::PersistenceSetup;
pub use persistence_value::Persistence;
pub use plugin_lookup_error::PluginLookupError;
pub use plugin_settings::PluginSettings;
pub use runtime_plugin_config::RuntimePluginConfig;
pub use slice_range_error::SliceRangeError;
