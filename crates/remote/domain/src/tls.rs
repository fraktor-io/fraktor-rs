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

//! Judgments about the certificates of the TLS engines (`remote/artery/tcp/ssl/`).

mod attribute_place;
mod common_name_choice;
mod common_name_encoding;
mod der_element;
mod exact_bytes;
mod peer_subject_verdict;

#[cfg(test)]
#[path = "tls_test.rs"]
mod tests;

pub use attribute_place::AttributePlace;
pub use common_name_choice::CommonNameChoice;
pub use common_name_encoding::CommonNameEncoding;
pub use der_element::DerElement;
pub use exact_bytes::ExactBytes;
pub use peer_subject_verdict::PeerSubjectVerdict;
