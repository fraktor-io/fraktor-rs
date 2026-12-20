// SPDX-License-Identifier: Apache-2.0

//! Raw-input and chunk-split property-based tests for `fraktor-stream-kernel-domain`
//! framing, `ByteStringParser`, and gzip header/CRC-32 decisions (#1377, Part of #9).
//!
//! Properties mirror the stage 10B Lean theorems in `tools/lean/StreamDomain/Proofs.lean`
//! and run through `fraktor-testkit-pbt` with fixed seeds, shrinking, and deterministic
//! replay while keeping `fraktor-stream-kernel-domain` strictly dependency-free.

mod byte_string_parser_pbt;
mod chunk_generators;
mod framing_pbt;
mod gzip_pbt;
mod negative_controls;
