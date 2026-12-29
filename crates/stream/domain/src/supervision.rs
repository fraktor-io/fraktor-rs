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

//! Pure supervision directives and the state that they keep or reset (`Supervision.scala:20-90`).

mod previous_element;
mod recover_budget_error;
mod recover_with_budget;
mod supervision_directive;
mod supervision_outcome;

#[cfg(test)]
#[path = "supervision_test.rs"]
mod tests;

pub use previous_element::PreviousElement;
pub use recover_budget_error::RecoverBudgetError;
pub use recover_with_budget::RecoverWithBudget;
pub use supervision_directive::SupervisionDirective;
pub use supervision_outcome::SupervisionOutcome;
