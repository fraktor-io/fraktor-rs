// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Configuration and settings of an actor system.

mod debug_settings;
mod fatal_error_settings;
mod log_configuration;
mod logging_settings;
mod scheduler_settings;
mod settings;
mod shutdown_hooks_settings;
mod unstarted_push_timeout;

pub use debug_settings::DebugSettings;
pub use fatal_error_settings::FatalErrorSettings;
pub(crate) use log_configuration::{system_log_source, SYSTEM_LOG_CLASS};
pub use logging_settings::LoggingSettings;
pub(crate) use scheduler_settings::check_max_delay;
pub use scheduler_settings::scheduler_check_max_delay;
pub use scheduler_settings::SchedulerSettings;
pub use settings::Settings;
pub use shutdown_hooks_settings::ShutdownHooksSettings;
pub use unstarted_push_timeout::UnstartedPushTimeout;
