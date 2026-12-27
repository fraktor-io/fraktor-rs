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

//! Journal, command and continuation decisions for typed effects.
mod effect_dispatch_plan;
mod effect_kind;
mod side_effect_kind;

#[cfg(test)]
#[path = "effect_bridge_test.rs"]
mod tests;

pub use effect_dispatch_plan::{classify_effect_dispatch, EffectDispatchPlan};
pub use effect_kind::EffectKind;
pub use side_effect_kind::SideEffectKind;
