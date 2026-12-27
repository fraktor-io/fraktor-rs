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

//! What the effect of a durable state command handler asks its host to do
//! (`Running.scala:225-263,374-407`).

mod command_disposition;
mod effect_plan;
mod primary_effect;
mod side_effect_outcome;
mod store_operation;

#[cfg(test)]
#[path = "durable_state_test.rs"]
mod tests;

pub use command_disposition::CommandDisposition;
pub use effect_plan::EffectPlan;
pub use primary_effect::PrimaryEffect;
pub use side_effect_outcome::SideEffectOutcome;
pub use store_operation::StoreOperation;
