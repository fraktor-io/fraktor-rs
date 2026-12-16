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

//! Stream attributes (`Attributes.scala`, `StreamSubscriptionTimeout.scala`).

mod async_boundary_attribute;
mod attribute;
mod attributes_bundle;
mod cancellation_strategy_attribute;
mod dispatcher_attribute;
mod input_buffer_attribute;
mod log_levels_attribute;
mod max_fixed_buffer_size_attribute;
mod name_attribute;
mod stream_attributes;
mod subscription_timeout_attribute;
mod subscription_timeout_mode;
mod supervision_strategy_attribute;
mod sync_processing_limit_attribute;

pub use async_boundary_attribute::AsyncBoundaryAttribute;
pub use attribute::Attribute;
pub use attributes_bundle::Attributes;
pub use cancellation_strategy_attribute::CancellationStrategyAttribute;
pub use dispatcher_attribute::DispatcherAttribute;
pub use input_buffer_attribute::InputBufferAttribute;
pub use log_levels_attribute::LogLevelsAttribute;
pub use max_fixed_buffer_size_attribute::MaxFixedBufferSizeAttribute;
pub use name_attribute::NameAttribute;
pub use stream_attributes::StreamAttributes;
pub use subscription_timeout_attribute::SubscriptionTimeoutAttribute;
pub use subscription_timeout_mode::SubscriptionTimeoutMode;
pub use supervision_strategy_attribute::SupervisionStrategyAttribute;
pub use sync_processing_limit_attribute::SyncProcessingLimitAttribute;
