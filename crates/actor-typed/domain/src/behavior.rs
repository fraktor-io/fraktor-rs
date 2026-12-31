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

//! How a typed actor moves on to the behavior an input returned, and what an
//! interceptor does with that input.

mod actor_ownership_verdict;
mod behavior_tag;
mod canonical_step;
mod interceptor_decision;
mod next_behavior_step;

pub use actor_ownership_verdict::ActorOwnershipVerdict;
pub use behavior_tag::BehaviorTag;
pub use canonical_step::CanonicalStep;
pub use interceptor_decision::InterceptorDecision;
pub use next_behavior_step::NextBehaviorStep;
