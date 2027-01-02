// SPDX-License-Identifier: Apache-2.0

//! Manifest schema, transitive `.qnt` closure hashing, and dual SHA-256 verification.

mod cache_error;
mod cache_verifier;
mod manifest;
mod manifest_entry;
mod mutant_edit;
mod qnt_closure;
mod sha256;
mod trace_kind;

pub use cache_error::CacheError;
pub use cache_verifier::CacheVerifier;
pub use manifest::Manifest;
pub use manifest_entry::ManifestEntry;
pub use mutant_edit::MutantEdit;
pub use qnt_closure::QntClosure;
pub use sha256::Sha256Digest;
pub use trace_kind::TraceKind;
