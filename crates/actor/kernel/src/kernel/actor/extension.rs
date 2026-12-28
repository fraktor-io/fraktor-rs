// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor system extensions: values created once per system, keyed by the
//! type of their id.
//!
//! Mirrors `org.apache.pekko.actor.Extension`, `ExtensionId` and the
//! extension registry of `ActorSystem`. Pekko loads extensions named by
//! class-name strings in its configuration; the port takes typed ids
//! instead (see [`ExtensionStartup`]), so naming an extension that does not
//! exist is a compile error rather than a load failure.

mod entry;
mod extension_creation_timeout;
mod extension_error;
mod extension_id;
mod extension_preparation;
mod extension_startup;
mod key;
mod library_extension;
mod pending_extension;
mod registration_mode;
mod waiter;
mod wasm_manifest;

pub(crate) use entry::ExtensionEntry;
pub use extension_creation_timeout::ExtensionCreationTimeout;
pub use extension_error::ExtensionError;
pub use extension_id::ExtensionId;
pub use extension_preparation::ExtensionPreparation;
pub use extension_startup::ExtensionStartup;
pub(crate) use key::ExtensionKey;
pub use library_extension::LibraryExtension;
#[cfg(not(all(target_arch = "wasm32", target_vendor = "unknown", target_os = "unknown", target_env = "")))]
#[doc(hidden)]
pub use library_extension::LIBRARY_EXTENSIONS;
pub(crate) use pending_extension::PendingExtension;
pub(crate) use registration_mode::ExtensionRegistrationMode;
pub(crate) use waiter::ExtensionWaiter;
pub use wasm_manifest::WasmManifest;

use core::any::Any;

#[cfg(test)]
#[path = "extension_test.rs"]
mod tests;

/// A value an actor system creates once and shares through its registry.
///
/// Mirrors `org.apache.pekko.actor.Extension`. The trait is a marker: the
/// registry only needs the value to be a concrete, shareable type.
pub trait Extension: Any + Send + Sync {}
