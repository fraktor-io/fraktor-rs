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

//! `recover` and `recoverWith` / `recoverWithRetries` (`Recover`, `RecoverWith`,
//! `Ops.scala:279-326`, `Ops.scala:2355-2435`): the stages and the source a recovery switches to.

mod recover_source;
mod recover_stage;
mod recover_with_stage;

pub use recover_source::RecoverSource;
pub use recover_stage::RecoverStage;
pub use recover_with_stage::RecoverWithStage;
