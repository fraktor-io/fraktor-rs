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

//! Internal crash-safe atomic file I/O, directory sync, checksummed framing, and binary codecs.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
  collections::BTreeSet,
  fmt::Write as FmtWrite,
  fs::{self, File, OpenOptions},
  io::{self, ErrorKind, Write},
  path::{Path, PathBuf},
  process, str,
  sync::{
    atomic::{AtomicU64, Ordering},
    Mutex, OnceLock,
  },
};

#[cfg(test)]
#[path = "atomic_io_test.rs"]
mod tests;

const FRAME_HEADER_LEN: usize = 12;
const LOG_FRAME_DELIM: u8 = 0x00;
const LOG_HEADER_RAW_LEN: usize = 16;
const LOG_HEADER_COBS_LEN: usize = LOG_HEADER_RAW_LEN + 1;
static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_ROOTS: OnceLock<Mutex<BTreeSet<PathBuf>>> = OnceLock::new();
static PENDING_ANCESTOR_SYNCS: OnceLock<Mutex<BTreeSet<PathBuf>>> = OnceLock::new();

pub(crate) struct RootLock {
  lock_file: Option<File>,
  canonical: PathBuf,
}

impl RootLock {
  pub(crate) fn acquire(dir: &Path) -> io::Result<Self> {
    ensure_dir_durable(dir)?;
    let canonical = fs::canonicalize(dir)?;
    let registry = ACTIVE_ROOTS.get_or_init(|| Mutex::new(BTreeSet::new()));
    {
      let mut active = registry.lock().unwrap_or_else(|e| e.into_inner());
      if !active.insert(canonical.clone()) {
        return Err(io::Error::new(
          ErrorKind::WouldBlock,
          format!("storage root already open: {}", canonical.display()),
        ));
      }
    }
    let lock_path = canonical.join(".fraktor.lock");
    let lock_file = match OpenOptions::new().create(true).write(true).truncate(false).open(&lock_path) {
      | Ok(file) => file,
      | Err(err) => {
        release_root_entry(&canonical);
        return Err(err);
      },
    };
    if let Err(err) = lock_file.try_lock() {
      release_root_entry(&canonical);
      return Err(io::Error::new(
        ErrorKind::WouldBlock,
        format!("storage root locked by another owner ({}): {err}", canonical.display()),
      ));
    }
    Ok(Self { lock_file: Some(lock_file), canonical })
  }

  pub(crate) fn canonical_root(&self) -> &Path {
    &self.canonical
  }
}

impl Drop for RootLock {
  fn drop(&mut self) {
    drop(self.lock_file.take());
    release_root_entry(&self.canonical);
  }
}

fn release_root_entry(canonical: &Path) {
  if let Some(registry) = ACTIVE_ROOTS.get() {
    registry.lock().unwrap_or_else(|e| e.into_inner()).remove(canonical);
  }
}

pub(crate) fn crc32(bytes: &[u8]) -> u32 {
  let mut crc = 0xFFFF_FFFF_u32;
  for &byte in bytes {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = (crc >> 1) ^ (0xEDB8_8320 & 0u32.wrapping_sub(crc & 1));
    }
  }
  !crc
}

pub(crate) fn encode_entity_key(persistence_id: &str) -> String {
  if persistence_id.is_empty() {
    return String::from("empty");
  }
  let raw = persistence_id.as_bytes();
  if raw.len() <= 64 {
    let mut out = String::with_capacity(raw.len() * 2);
    for byte in raw {
      write!(&mut out, "{byte:02x}").expect("a String takes every write");
    }
    return out;
  }
  let (mut h1, mut h2) = (0xCBF2_9CE4_8422_2325_u64, 0x8422_2325_CBF2_9CE4_u64);
  for &byte in raw {
    h1 = (h1 ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01B3);
    h2 = (h2 ^ u64::from(byte.wrapping_add(1))).wrapping_mul(0x0000_0100_0000_01B3);
  }
  format!("h_{h1:016x}{h2:016x}")
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
  #[cfg(unix)]
  File::open(dir)?.sync_all()?;
  #[cfg(not(unix))]
  let _dir = dir;
  Ok(())
}

pub(crate) fn ensure_dir_durable(dir: &Path) -> io::Result<()> {
  ensure_dir_durable_with(dir, sync_dir)
}

fn ensure_dir_durable_with(dir: &Path, mut sync: impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
  let existing_ancestor = find_existing_ancestor(dir)?;
  fs::create_dir_all(dir)?;
  let canonical = fs::canonicalize(dir)?;
  let ancestors = collect_same_dev_ancestors(&canonical)?;
  let mut required = snapshot_pending_ancestors(&ancestors);
  required.insert(canonical);
  if let Some(existing) = existing_ancestor {
    for anc in &ancestors {
      required.insert(anc.clone());
      if anc == &existing {
        break;
      }
    }
  }
  for (idx, anc) in ancestors.iter().enumerate() {
    match sync(anc) {
      | Ok(()) => {
        clear_pending_ancestor(anc);
      },
      | Err(err) if !required.contains(anc) && is_tolerated_ancestor_sync_error(&err) => {
        let has_higher_required = ancestors[idx + 1..].iter().any(|higher| required.contains(higher));
        if !has_higher_required {
          break;
        }
      },
      | Err(err) => {
        let remaining_required: Vec<PathBuf> =
          ancestors[idx..].iter().filter(|path| required.contains(path.as_path())).cloned().collect();
        record_pending_ancestors(&remaining_required);
        return Err(err);
      },
    }
  }
  Ok(())
}

fn find_existing_ancestor(dir: &Path) -> io::Result<Option<PathBuf>> {
  if dir.exists() {
    return Ok(None);
  }
  let mut cursor = dir.to_path_buf();
  while !cursor.exists() {
    match cursor.parent() {
      | Some(parent) if !parent.as_os_str().is_empty() => cursor = parent.to_path_buf(),
      | _ => {
        cursor = PathBuf::from(".");
        break;
      },
    }
  }
  Ok(Some(fs::canonicalize(&cursor)?))
}

fn collect_same_dev_ancestors(canonical: &Path) -> io::Result<Vec<PathBuf>> {
  #[cfg(unix)]
  let root_dev = fs::metadata(canonical)?.dev();
  let mut ancestors = Vec::new();
  for anc in canonical.ancestors() {
    if anc.as_os_str().is_empty() {
      break;
    }
    #[cfg(unix)]
    if anc != canonical {
      match fs::metadata(anc) {
        | Ok(meta) if meta.dev() != root_dev => break,
        | Ok(_) => {},
        | Err(err) if err.kind() == ErrorKind::PermissionDenied => break,
        | Err(err) => return Err(err),
      }
    }
    ancestors.push(anc.to_path_buf());
  }
  Ok(ancestors)
}

fn is_tolerated_ancestor_sync_error(err: &io::Error) -> bool {
  matches!(
    err.kind(),
    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem | ErrorKind::InvalidInput | ErrorKind::Unsupported
  )
}

fn pending_ancestor_syncs() -> &'static Mutex<BTreeSet<PathBuf>> {
  PENDING_ANCESTOR_SYNCS.get_or_init(|| Mutex::new(BTreeSet::new()))
}

fn snapshot_pending_ancestors(ancestors: &[PathBuf]) -> BTreeSet<PathBuf> {
  let Some(lock) = PENDING_ANCESTOR_SYNCS.get() else {
    return BTreeSet::new();
  };
  let pending = lock.lock().unwrap_or_else(|e| e.into_inner());
  let mut matched = BTreeSet::new();
  for anc in ancestors {
    if pending.contains(anc.as_path()) {
      matched.insert(anc.clone());
    }
  }
  matched
}

fn record_pending_ancestors(paths: &[PathBuf]) {
  if paths.is_empty() {
    return;
  }
  let existing_entries: Vec<PathBuf> = {
    let pending = pending_ancestor_syncs().lock().unwrap_or_else(|e| e.into_inner());
    pending.iter().cloned().collect()
  };
  let stale: Vec<PathBuf> = existing_entries.into_iter().filter(|path| !path.exists()).collect();
  let mut pending = pending_ancestor_syncs().lock().unwrap_or_else(|e| e.into_inner());
  for path in stale {
    pending.remove(&path);
  }
  for path in paths {
    pending.insert(path.clone());
  }
}

fn clear_pending_ancestor(path: &Path) {
  if let Some(lock) = PENDING_ANCESTOR_SYNCS.get() {
    lock.lock().unwrap_or_else(|e| e.into_inner()).remove(path);
  }
}

pub(crate) fn cleanup_temp_files(dir: &Path) -> io::Result<()> {
  ensure_dir_durable(dir)?;
  let mut removed = false;
  for entry in fs::read_dir(dir)? {
    let path = entry?.path();
    if path.is_file() && path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with(".tmp")) {
      fs::remove_file(&path)?;
      removed = true;
    }
  }
  if removed {
    sync_dir(dir)?;
  }
  Ok(())
}

pub(crate) fn atomic_write_file(
  dir: &Path,
  target: &Path,
  bytes: &[u8],
  sync_parent: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
  let seq = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
  let name = target.file_name().and_then(|n| n.to_str()).ok_or_else(|| invalid("target missing filename"))?;
  let tmp = dir.join(format!("{name}.{}.{seq}.tmp", process::id()));
  let written = (|| -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()
  })();
  // The caller needs the first error, not that of the cleanup, here and below.
  if let Err(err) = written {
    drop(fs::remove_file(&tmp));
    return Err(err);
  }
  if let Err(err) = fs::rename(&tmp, target) {
    drop(fs::remove_file(&tmp));
    return Err(err);
  }
  sync_parent(dir)
}

pub(crate) fn encode_frame(magic: [u8; 4], body: &[u8]) -> io::Result<Vec<u8>> {
  let len = u32::try_from(body.len()).map_err(|_| invalid("frame exceeds u32 length"))?;
  let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
  frame.extend_from_slice(&magic);
  frame.extend_from_slice(&len.to_le_bytes());
  frame.extend_from_slice(&crc32(body).to_le_bytes());
  frame.extend_from_slice(body);
  Ok(frame)
}

pub(crate) fn decode_single_frame(magic: [u8; 4], data: &[u8]) -> io::Result<&[u8]> {
  let Some((body, next)) = decode_next_frame(magic, data, 0)? else {
    return Err(invalid("empty framed file"));
  };
  if next != data.len() {
    return Err(invalid("trailing bytes after single frame"));
  }
  Ok(body)
}

fn decode_next_frame(magic: [u8; 4], data: &[u8], offset: usize) -> io::Result<Option<(&[u8], usize)>> {
  if offset == data.len() {
    return Ok(None);
  }
  let remaining = data.len().checked_sub(offset).ok_or_else(|| invalid("frame offset out of bounds"))?;
  let magic_len = remaining.min(magic.len());
  if data[offset..offset + magic_len] != magic[..magic_len] {
    return Err(invalid("invalid frame magic"));
  }
  let header_end = offset.checked_add(FRAME_HEADER_LEN).ok_or_else(|| invalid("header overflow"))?;
  if header_end > data.len() {
    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated frame header"));
  }
  let len = u32::from_le_bytes(data[offset + 4..offset + 8].try_into().map_err(|_| invalid("len"))?) as usize;
  let expected = u32::from_le_bytes(data[offset + 8..header_end].try_into().map_err(|_| invalid("crc"))?);
  let body_end = header_end.checked_add(len).ok_or_else(|| invalid("frame length overflow"))?;
  if body_end > data.len() {
    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated frame payload"));
  }
  if crc32(&data[header_end..body_end]) != expected {
    return Err(invalid("corrupted frame payload checksum"));
  }
  Ok(Some((&data[header_end..body_end], body_end)))
}

/// Append a delimited frame. The encoded header has fixed width, so the body can go
/// directly to its final position before its encoded length is known.
pub(crate) fn encode_log_frame_into(magic: [u8; 4], body: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
  let start = out.len();
  // Leave room for small changes in a short record, such as another manifest digit.
  let frame_capacity = 1 + LOG_HEADER_COBS_LEN + body.len() + body.len() / 254 + 1;
  out.reserve(frame_capacity.max(128));
  out.push(LOG_FRAME_DELIM);
  let header_start = out.len();
  let body_start = header_start + LOG_HEADER_COBS_LEN;
  out.resize(body_start, 0);
  cobs_encode_into(body, out);
  let Ok(cobs_len) = u32::try_from(out.len() - body_start) else {
    out.truncate(start);
    return Err(invalid("log frame exceeds u32 length"));
  };
  let mut header = [0u8; LOG_HEADER_RAW_LEN];
  header[0..4].copy_from_slice(&magic);
  header[4..8].copy_from_slice(&cobs_len.to_le_bytes());
  header[8..12].copy_from_slice(&crc32(body).to_le_bytes());
  let header_crc = crc32(&header[0..12]);
  header[12..16].copy_from_slice(&header_crc.to_le_bytes());
  // A 16-byte header never reaches the 254-byte run limit. Each zero ends a run,
  // and the final run contributes the single extra byte, even if it is empty.
  let mut cursor = header_start;
  for run in header.split(|&byte| byte == 0) {
    out[cursor] = (run.len() + 1) as u8;
    cursor += 1;
    out[cursor..cursor + run.len()].copy_from_slice(run);
    cursor += run.len();
  }
  Ok(())
}

pub(crate) fn decode_next_log_frame(
  magic: [u8; 4],
  data: &[u8],
  offset: usize,
) -> io::Result<Option<(Vec<u8>, usize)>> {
  if offset == data.len() {
    return Ok(None);
  }
  if data.get(offset).copied() != Some(LOG_FRAME_DELIM) {
    return Err(invalid("invalid log frame delimiter"));
  }
  let body_start = offset + 1;
  let next_delim = data[body_start..].iter().position(|&b| b == LOG_FRAME_DELIM).map(|rel| body_start + rel);
  let chunk_end = next_delim.unwrap_or(data.len());
  let at_eof = next_delim.is_none();
  let chunk = &data[body_start..chunk_end];
  if chunk.len() < LOG_HEADER_COBS_LEN {
    if !at_eof {
      return Err(invalid("torn log frame header before suffix"));
    }
    validate_truncated_log_header_prefix(magic, chunk)?;
    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated log frame header"));
  }
  let (cobs_body_len, expected_crc) = decode_log_header(magic, &chunk[..LOG_HEADER_COBS_LEN])?;
  let expected_chunk_len =
    LOG_HEADER_COBS_LEN.checked_add(cobs_body_len).ok_or_else(|| invalid("log frame length overflow"))?;
  if chunk.len() < expected_chunk_len {
    if !at_eof {
      return Err(invalid("torn log frame payload before suffix"));
    }
    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated log frame payload"));
  }
  if chunk.len() > expected_chunk_len {
    return Err(invalid("trailing bytes in log frame"));
  }
  let body = cobs_decode(&chunk[LOG_HEADER_COBS_LEN..expected_chunk_len])?;
  if crc32(&body) != expected_crc {
    return Err(invalid("corrupted log frame payload checksum"));
  }
  Ok(Some((body, chunk_end)))
}

fn validate_truncated_log_header_prefix(magic: [u8; 4], chunk: &[u8]) -> io::Result<()> {
  if chunk.is_empty() {
    return Ok(());
  }
  let first_code = usize::from(chunk[0]);
  if !(magic.len() + 1..=LOG_HEADER_COBS_LEN).contains(&first_code) {
    return Err(invalid("invalid log frame magic"));
  }
  let magic_len = (chunk.len() - 1).min(magic.len());
  if chunk[1..1 + magic_len] != magic[..magic_len] {
    return Err(invalid("invalid log frame magic"));
  }
  let mut idx = 0usize;
  while idx < chunk.len() {
    let code = usize::from(chunk[idx]);
    if code == 0 || idx + code > LOG_HEADER_COBS_LEN {
      return Err(invalid("invalid log frame header encoding"));
    }
    idx += code;
  }
  Ok(())
}

fn decode_log_header(magic: [u8; 4], encoded: &[u8]) -> io::Result<(usize, u32)> {
  let header = cobs_decode(encoded)?;
  if header.len() != LOG_HEADER_RAW_LEN {
    return Err(invalid("corrupted log frame header length"));
  }
  if header[0..4] != magic {
    return Err(invalid("invalid log frame magic"));
  }
  let expected_header_crc = u32::from_le_bytes(header[12..16].try_into().map_err(|_| invalid("header crc"))?);
  if crc32(&header[0..12]) != expected_header_crc {
    return Err(invalid("corrupted log frame header checksum"));
  }
  let cobs_body_len = u32::from_le_bytes(header[4..8].try_into().map_err(|_| invalid("len"))?) as usize;
  let body_crc = u32::from_le_bytes(header[8..12].try_into().map_err(|_| invalid("crc"))?);
  Ok((cobs_body_len, body_crc))
}

fn cobs_encode_into(input: &[u8], out: &mut Vec<u8>) {
  let mut code_idx = out.len();
  out.push(0);
  let mut code = 1u8;
  for &byte in input {
    if byte == 0 {
      out[code_idx] = code;
      code_idx = out.len();
      out.push(0);
      code = 1;
    } else {
      out.push(byte);
      code += 1;
      if code == 0xFF {
        out[code_idx] = code;
        code_idx = out.len();
        out.push(0);
        code = 1;
      }
    }
  }
  out[code_idx] = code;
}

fn cobs_decode(input: &[u8]) -> io::Result<Vec<u8>> {
  if input.is_empty() {
    return Err(invalid("empty COBS frame"));
  }
  let mut out = Vec::with_capacity(input.len());
  let mut idx = 0usize;
  while idx < input.len() {
    let code = input[idx];
    if code == 0 {
      return Err(invalid("unexpected zero byte in COBS data"));
    }
    idx += 1;
    let copy_len = usize::from(code - 1);
    let end = idx.checked_add(copy_len).ok_or_else(|| invalid("COBS length overflow"))?;
    if end > input.len() {
      return Err(invalid("truncated COBS block"));
    }
    if input[idx..end].contains(&0) {
      return Err(invalid("unexpected zero byte in COBS block"));
    }
    out.extend_from_slice(&input[idx..end]);
    idx = end;
    if code < 0xFF && idx < input.len() {
      out.push(0);
    }
  }
  Ok(out)
}

pub(crate) fn invalid(msg: &str) -> io::Error {
  io::Error::new(ErrorKind::InvalidData, msg)
}

pub(crate) fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
  let len = u32::try_from(bytes.len()).map_err(|_| invalid("byte field too large"))?;
  buf.extend_from_slice(&len.to_le_bytes());
  buf.extend_from_slice(bytes);
  Ok(())
}

pub(crate) fn write_str(buf: &mut Vec<u8>, text: &str) -> io::Result<()> {
  write_bytes(buf, text.as_bytes())
}

pub(crate) struct Cursor<'a> {
  bytes: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  pub(crate) const fn new(bytes: &'a [u8]) -> Self {
    Self { bytes, pos: 0 }
  }

  pub(crate) const fn is_exhausted(&self) -> bool {
    self.pos == self.bytes.len()
  }

  fn read_exact(&mut self, len: usize) -> io::Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or_else(|| invalid("cursor overflow"))?;
    if end > self.bytes.len() {
      return Err(invalid("unexpected end of record"));
    }
    let slice = &self.bytes[self.pos..end];
    self.pos = end;
    Ok(slice)
  }

  pub(crate) fn read_u8(&mut self) -> io::Result<u8> {
    Ok(self.read_exact(1)?[0])
  }

  pub(crate) fn read_u32(&mut self) -> io::Result<u32> {
    Ok(u32::from_le_bytes(self.read_exact(4)?.try_into().map_err(|_| invalid("u32"))?))
  }

  pub(crate) fn read_i32(&mut self) -> io::Result<i32> {
    Ok(i32::from_le_bytes(self.read_exact(4)?.try_into().map_err(|_| invalid("i32"))?))
  }

  pub(crate) fn read_u64(&mut self) -> io::Result<u64> {
    Ok(u64::from_le_bytes(self.read_exact(8)?.try_into().map_err(|_| invalid("u64"))?))
  }

  fn read_slice(&mut self) -> io::Result<&'a [u8]> {
    let len = self.read_u32()? as usize;
    self.read_exact(len)
  }

  pub(crate) fn read_bytes(&mut self) -> io::Result<Vec<u8>> {
    Ok(self.read_slice()?.to_vec())
  }

  pub(crate) fn read_str_slice(&mut self) -> io::Result<&'a str> {
    str::from_utf8(self.read_slice()?).map_err(|err| io::Error::new(ErrorKind::InvalidData, err))
  }

  pub(crate) fn read_str(&mut self) -> io::Result<String> {
    String::from_utf8(self.read_bytes()?).map_err(|err| io::Error::new(ErrorKind::InvalidData, err))
  }
}
