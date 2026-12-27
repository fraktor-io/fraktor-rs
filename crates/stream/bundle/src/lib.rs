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

//! The stream bundle: wires the std adaptors' ports into the kernel's IO stages for users (#1900).

#![deny(missing_docs, clippy::missing_safety_doc, clippy::missing_errors_doc, clippy::missing_panics_doc)]

#[cfg(test)]
mod tests;

pub mod dsl;
#[cfg(feature = "config")]
mod materializer_settings_config_ext;

#[cfg(feature = "config")]
pub use materializer_settings_config_ext::MaterializerSettingsConfigExt;
