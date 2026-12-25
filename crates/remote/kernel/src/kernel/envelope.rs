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

//! Envelope headers and the inbound decoder stage (`EnvelopeBufferPool.scala:94-579`, `Codecs.scala`).

mod decode_result;
mod decoder_phase;
mod envelope_buffer;
mod envelope_buffer_pool;
mod envelope_decoder;
mod envelope_error;
mod envelope_header;
mod header_ref;
mod inbound_envelope;
mod outbound_envelope;

pub use decode_result::DecodeResult;
pub use decoder_phase::DecoderPhase;
pub use envelope_buffer::EnvelopeBuffer;
pub use envelope_buffer_pool::EnvelopeBufferPool;
pub use envelope_decoder::EnvelopeDecoder;
pub use envelope_error::EnvelopeError;
pub use envelope_header::EnvelopeHeader;
pub use header_ref::HeaderRef;
pub use inbound_envelope::InboundEnvelope;
pub use outbound_envelope::OutboundEnvelope;
