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

//! HOCON configuration mapping for `fraktor.persistence.*` (#1029, #2800).

mod persistence_config_error;
mod persistence_setup_config_ext;
mod persistence_setup_overrides;
mod plugin_config_resolver;

pub use persistence_config_error::PersistenceConfigError;
pub use persistence_setup_config_ext::PersistenceSetupConfigExt;
pub use persistence_setup_overrides::PersistenceSetupOverrides;
pub use plugin_config_resolver::PluginConfigResolver;
