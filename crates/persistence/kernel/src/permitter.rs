// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Bounds how many persistent actors recover at the same time (`/system/recoveryPermitter`).

mod recovery_permit_granted;
mod recovery_permitter;
mod recovery_permitter_error;
mod request_recovery_permit;
mod return_recovery_permit;

pub use recovery_permit_granted::RecoveryPermitGranted;
pub use recovery_permitter::RecoveryPermitter;
pub use recovery_permitter_error::RecoveryPermitterError;
pub use request_recovery_permit::RequestRecoveryPermit;
pub use return_recovery_permit::ReturnRecoveryPermit;
