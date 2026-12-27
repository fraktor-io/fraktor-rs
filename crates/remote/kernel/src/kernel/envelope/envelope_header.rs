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

//! The whole envelope header: the fixed part, the metadata container, and the literals
//! (`EnvelopeBufferPool.scala:421-523`).

use alloc::{string::String, vec::Vec};
use core::str;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  envelope_header::{FixedHeader, HeaderTag, LeWord},
};

use super::{EnvelopeError, HeaderRef};
use crate::kernel::compression::InboundCompression;

/// The header `HeaderBuilder` writes before the serialized message, with literals of type `T`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvelopeHeader<T = Arc<str>> {
  /// The protocol version.
  pub version: u8,
  /// The ActorRef compression table version.
  pub actor_ref_table_version: u8,
  /// The class-manifest compression table version.
  pub manifest_table_version: u8,
  /// The UID of the sending system.
  pub origin_uid: u64,
  /// The serializer identifier.
  pub serializer: u32,
  /// The sender; `None` is written and read as the empty literal (`emptyAsNull`).
  pub sender: Option<HeaderRef<T>>,
  /// The recipient; `None` is written and read as the empty literal (`emptyAsNull`).
  pub recipient: Option<HeaderRef<T>>,
  /// The class manifest.
  pub manifest: HeaderRef<T>,
  /// The remote-instrument metadata, when present.
  pub metadata: Option<Vec<u8>>,
}

impl<T: AsRef<str>> EnvelopeHeader<T> {
  /// Appends the header to `out` (`writeHeader`); the payload follows it.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidLiteral`] for a literal longer than 65535 bytes.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), EnvelopeError> {
    let start = out.len();
    let mut section = FixedHeader::WIDTH;
    if let Some(metadata) = &self.metadata {
      section += 4 + metadata.len();
    }
    // The tags stand before the literals, so the literals are checked and laid out first.
    let references = [self.sender.as_ref(), self.recipient.as_ref(), Some(&self.manifest)];
    let [sender_tag, recipient_tag, manifest_tag] = [
      Self::tag(references[0], &mut section)?,
      Self::tag(references[1], &mut section)?,
      Self::tag(references[2], &mut section)?,
    ];
    out.reserve(section);
    let fixed = FixedHeader {
      version: self.version,
      flags: if self.metadata.is_some() { FixedHeader::METADATA_PRESENT_FLAG } else { 0 },
      actor_ref_table_version: self.actor_ref_table_version,
      manifest_table_version: self.manifest_table_version,
      origin_uid: self.origin_uid,
      serializer: self.serializer,
      sender_tag,
      recipient_tag,
      manifest_tag,
    };
    out.extend_from_slice(&fixed.encode());
    if let Some(metadata) = &self.metadata {
      let width = u32::try_from(metadata.len()).map_err(|_| EnvelopeError::InvalidLiteral)?;
      out.extend_from_slice(&LeWord::encode(width));
      out.extend_from_slice(metadata);
    }
    for text in references.into_iter().filter_map(Self::literal) {
      // `tag` has checked that the length fits.
      out.extend_from_slice(&(text.len() as u16).to_le_bytes());
      out.extend_from_slice(text.as_bytes());
    }
    debug_assert_eq!(out.len() - start, section);
    Ok(())
  }

  /// The text that is written for `reference`: none for an id, and the empty literal for no reference.
  fn literal(reference: Option<&HeaderRef<T>>) -> Option<&str> {
    match reference {
      | Some(HeaderRef::Compressed(_)) => None,
      | Some(HeaderRef::Literal(text)) => Some(text.as_ref()),
      | None => Some(""),
    }
  }

  /// The tag of `reference`. A literal takes its place at the end of `section`.
  fn tag(reference: Option<&HeaderRef<T>>, section: &mut usize) -> Result<u32, EnvelopeError> {
    if let Some(HeaderRef::Compressed(index)) = reference {
      return Ok(HeaderTag::compressed(*index));
    }
    let text = Self::literal(reference).unwrap_or_default();
    if u16::try_from(text.len()).is_err() || !text.is_ascii() {
      return Err(EnvelopeError::InvalidLiteral);
    }
    let offset = u32::try_from(*section).map_err(|_| EnvelopeError::InvalidLiteral)?;
    *section += 2 + text.len();
    Ok(offset)
  }
}

impl EnvelopeHeader {
  /// Replaces the ids of the recipient and the sender by their paths in the peer's table. A message
  /// with an id that the table cannot resolve, or whose origin or stream has no table, is
  /// dropped (`Codecs.scala:462-471`).
  pub(crate) fn resolve_actor_refs(
    &mut self,
    mut refs: Option<&mut InboundCompression<Arc<str>>>,
  ) -> Result<(), EnvelopeError> {
    let version = TableVersion::from_wire(self.actor_ref_table_version);
    for reference in [&mut self.recipient, &mut self.sender].into_iter().flatten() {
      if let HeaderRef::Compressed(index) = reference {
        let path =
          refs.as_deref_mut().and_then(|refs| refs.decompress(self.origin_uid, version, *index).ok().flatten());
        *reference = HeaderRef::Literal(path.ok_or(EnvelopeError::UnknownActorRef)?);
      }
    }
    Ok(())
  }

  /// The class manifest, read from the peer's table when the frame carries its id. The id of an
  /// origin or a stream without tables is unknown.
  pub(crate) fn resolve_manifest(
    &self,
    manifests: Option<&mut InboundCompression<Arc<str>>>,
  ) -> Result<Arc<str>, EnvelopeError> {
    match &self.manifest {
      | HeaderRef::Literal(text) => Ok(Arc::clone(text)),
      | HeaderRef::Compressed(index) => {
        let version = TableVersion::from_wire(self.manifest_table_version);
        let resolved =
          manifests.and_then(|manifests| manifests.decompress(self.origin_uid, version, *index).ok().flatten());
        resolved.ok_or(EnvelopeError::UnknownManifest)
      },
    }
  }

  /// Reads the header at the start of `bytes` (`parseHeader`) and returns it with the offset of
  /// the payload. Literals are read in order after the metadata container, as `readLiteral` does.
  ///
  /// # Errors
  ///
  /// The [`EnvelopeError`] of a short, newer, or truncated header.
  pub fn decode(bytes: &[u8]) -> Result<(Self, usize), EnvelopeError> {
    let fixed = FixedHeader::decode(bytes).map_err(EnvelopeError::Header)?;
    let mut position = FixedHeader::WIDTH;
    let metadata = if fixed.has_metadata() {
      let width = LeWord::decode(Self::word_at(bytes, position)?) as usize;
      let start = position + 4;
      let end = start.checked_add(width).filter(|end| *end <= bytes.len()).ok_or(EnvelopeError::TruncatedSection)?;
      position = end;
      Some(bytes[start..end].to_vec())
    } else {
      None
    };
    let sender = Self::empty_as_none(Self::reference(fixed.sender_tag, bytes, &mut position)?);
    let recipient = Self::empty_as_none(Self::reference(fixed.recipient_tag, bytes, &mut position)?);
    let manifest = Self::reference(fixed.manifest_tag, bytes, &mut position)?;
    let header = Self {
      version: fixed.version,
      actor_ref_table_version: fixed.actor_ref_table_version,
      manifest_table_version: fixed.manifest_table_version,
      origin_uid: fixed.origin_uid,
      serializer: fixed.serializer,
      sender,
      recipient,
      manifest,
      metadata,
    };
    Ok((header, position))
  }

  fn reference(tag: u32, bytes: &[u8], position: &mut usize) -> Result<HeaderRef, EnvelopeError> {
    if HeaderTag::is_compressed(tag) {
      return Ok(HeaderRef::Compressed(HeaderTag::compressed_index(tag)));
    }
    let start = *position;
    let length_bytes = bytes.get(start..start + 2).ok_or(EnvelopeError::TruncatedSection)?;
    // EnvelopeBufferPool.scala:528-536 reads the length with the signed getShort, so a length of
    // 0x8000 or more is negative and ByteBuffer.get rejects it.
    let length = usize::try_from(i16::from_le_bytes([length_bytes[0], length_bytes[1]]))
      .map_err(|_| EnvelopeError::InvalidLiteral)?;
    let text = bytes.get(start + 2..start + 2 + length).ok_or(EnvelopeError::TruncatedSection)?;
    *position = start + 2 + length;
    let literal = if text.is_empty() {
      Arc::<str>::default()
    } else if text.is_ascii() {
      Arc::from(str::from_utf8(text).map_err(|_| EnvelopeError::InvalidLiteral)?)
    } else {
      Arc::from(text.iter().map(|byte| Self::literal_char(*byte)).collect::<String>())
    };
    Ok(HeaderRef::Literal(literal))
  }

  /// `emptyAsNull` (`EnvelopeBufferPool.scala:500,510,524-526`): the empty literal is no reference.
  fn empty_as_none(reference: HeaderRef) -> Option<HeaderRef> {
    match reference {
      | HeaderRef::Literal(text) if text.is_empty() => None,
      | other => Some(other),
    }
  }

  /// `bytes(i).asInstanceOf[Char]` of `readLiteral` (`EnvelopeBufferPool.scala:537-542`): the
  /// signed byte widens to a UTF-16 unit, so 0x80..=0xFF read as U+FF80..=U+FFFF.
  fn literal_char(byte: u8) -> char {
    char::from_u32(if byte < 0x80 { u32::from(byte) } else { 0xFF00 | u32::from(byte) })
      .unwrap_or(char::REPLACEMENT_CHARACTER)
  }

  fn word_at(bytes: &[u8], position: usize) -> Result<[u8; 4], EnvelopeError> {
    match bytes.get(position..position + 4) {
      | Some(word) => Ok([word[0], word[1], word[2], word[3]]),
      | None => Err(EnvelopeError::TruncatedSection),
    }
  }
}
