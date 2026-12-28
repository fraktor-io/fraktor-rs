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

//! The judgments on the bytes of a byte string.

mod fragment_length_verdict;
mod fragment_verdict;
mod numeric_read_verdict;
mod proxy_identity;
mod written_length_verdict;

pub use fragment_length_verdict::FragmentLengthVerdict;
pub use fragment_verdict::FragmentVerdict;
pub use numeric_read_verdict::NumericReadVerdict;
pub use proxy_identity::ProxyIdentity;
pub use written_length_verdict::WrittenLengthVerdict;
