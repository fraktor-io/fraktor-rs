// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure serialization decisions shared by the kernel and its Lean model.

mod binding_candidates;
mod binding_choice;
pub mod decompression;
mod marker_verdict;
mod serializer_id_verdict;
mod serializer_warnings;
mod verification_verdict;

pub use binding_candidates::BindingCandidates;
pub use binding_choice::BindingChoice;
pub use marker_verdict::MarkerVerdict;
pub use serializer_id_verdict::SerializerIdVerdict;
pub use serializer_warnings::SerializerWarnings;
pub use verification_verdict::VerificationVerdict;
