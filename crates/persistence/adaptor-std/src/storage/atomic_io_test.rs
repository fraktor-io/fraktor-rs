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

use std::{
  env, fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use super::{
  crc32, encode_log_frame_into, ensure_dir_durable_with, invalid, sync_dir, Cursor, LOG_FRAME_DELIM,
  LOG_HEADER_COBS_LEN, LOG_HEADER_RAW_LEN,
};

#[test]
fn cursor_borrows_validated_text_from_the_frame() {
  let bytes = [2, 0, 0, 0, 0xc3, 0xa9, 0, 0, 0, 0];
  let mut cursor = Cursor::new(&bytes);
  let text = cursor.read_str_slice().unwrap();
  assert_eq!(text, "é");
  assert_eq!(text.as_ptr(), bytes[4..].as_ptr());
  assert_eq!(cursor.read_str_slice().unwrap(), "");
  assert!(cursor.is_exhausted());

  for malformed in [[1, 0, 0, 0, 0xff], [2, 0, 0, 0, b'a']] {
    assert_eq!(Cursor::new(&malformed).read_str_slice().unwrap_err().kind(), ErrorKind::InvalidData);
  }
}

static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-atomic-io-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

#[test]
fn retry_after_failed_ancestor_sync_still_syncs_new_and_existing_ancestors() {
  let temp = TempDir::new("retry-ancestor-sync");
  let existing = temp.path().join("existing");
  fs::create_dir_all(&existing).expect("create existing dir");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");
  let root = existing.join("new").join("root");

  let mut first_synced = Vec::new();
  let first_err = ensure_dir_durable_with(&root, |dir| {
    first_synced.push(dir.to_path_buf());
    if dir == canonical_new {
      return Err(io::Error::other("simulated sync_dir failure on new"));
    }
    sync_dir(dir)
  })
  .expect_err("first open must fail when syncing newly created ancestor fails");
  assert_eq!(first_err.kind(), ErrorKind::Other);
  assert!(root.is_dir(), "create_dir_all leaves directories present after sync failure");
  assert!(first_synced.contains(&canonical_root));
  assert!(first_synced.contains(&canonical_new));
  assert!(!first_synced.contains(&canonical_existing));

  let mut second_synced = Vec::new();
  let second_err = ensure_dir_durable_with(&root, |dir| {
    second_synced.push(dir.to_path_buf());
    if dir == canonical_new {
      return Err(io::Error::new(ErrorKind::PermissionDenied, "simulated persistent permission failure on new"));
    }
    sync_dir(dir)
  })
  .expect_err("retry must not ignore permission failure on pending required ancestor");
  assert_eq!(second_err.kind(), ErrorKind::PermissionDenied);
  assert!(second_synced.contains(&canonical_new));

  let mut retry_synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    retry_synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("retry succeeds once all ancestor syncs succeed");
  assert!(retry_synced.contains(&canonical_root));
  assert!(retry_synced.contains(&canonical_new));
  assert!(retry_synced.contains(&canonical_existing));
}

#[test]
fn existing_directory_still_syncs_ancestors_without_prior_process_state() {
  let temp = TempDir::new("cold-existing-ancestor-sync");
  let existing = temp.path().join("existing");
  let root = existing.join("new").join("root");
  fs::create_dir_all(&root).expect("pre-create nested directory");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");

  let err = ensure_dir_durable_with(&root, |dir| {
    if dir == canonical_new {
      return Err(io::Error::other("simulated EIO on existing ancestor"));
    }
    sync_dir(dir)
  })
  .expect_err("cold open must propagate real I/O errors when syncing ancestors");
  assert_eq!(err.kind(), ErrorKind::Other);

  let mut synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("cold open succeeds and syncs ancestor chain");
  assert!(synced.contains(&canonical_root));
  assert!(synced.contains(&canonical_new));
  assert!(synced.contains(&canonical_existing));
}

#[test]
fn tolerates_permission_denied_on_non_required_system_ancestor() {
  let temp = TempDir::new("system-ancestor-boundary");
  let existing = temp.path().join("existing");
  fs::create_dir_all(&existing).expect("create existing dir");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");
  let restricted_parent = canonical_existing.parent().expect("existing parent").to_path_buf();
  let root = existing.join("new").join("root");

  let mut synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    if dir == restricted_parent {
      return Err(io::Error::new(ErrorKind::PermissionDenied, "simulated execute-only parent"));
    }
    synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("execute-only ancestor above created tree should stop walk cleanly");
  assert!(synced.contains(&canonical_root));
  assert!(synced.contains(&canonical_new));
  assert!(synced.contains(&canonical_existing));
  assert!(!synced.contains(&restricted_parent));
}

// Independent reference for the original on-disk encoding.
fn legacy_frame(magic: [u8; 4], body: &[u8]) -> io::Result<Vec<u8>> {
  let cobs_body = cobs_encode(body);
  let cobs_len = u32::try_from(cobs_body.len()).map_err(|_| invalid("log frame exceeds u32 length"))?;
  let mut header = [0u8; LOG_HEADER_RAW_LEN];
  header[0..4].copy_from_slice(&magic);
  header[4..8].copy_from_slice(&cobs_len.to_le_bytes());
  header[8..12].copy_from_slice(&crc32(body).to_le_bytes());
  let header_crc = crc32(&header[0..12]);
  header[12..16].copy_from_slice(&header_crc.to_le_bytes());
  let cobs_header = cobs_encode(&header);
  let mut frame = Vec::with_capacity(1 + LOG_HEADER_COBS_LEN + cobs_body.len());
  frame.push(LOG_FRAME_DELIM);
  frame.extend_from_slice(&cobs_header);
  frame.extend_from_slice(&cobs_body);
  Ok(frame)
}

fn cobs_encode(input: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(input.len() + input.len() / 254 + 2);
  let mut code_idx = 0usize;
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
  out
}

#[test]
fn encode_log_frame_into_matches_legacy_wire_format_and_preserves_prefix() {
  let mut frames = vec![8, 6, 7];
  let mut expected = frames.clone();
  for body in [vec![], vec![0], vec![0, 1, 0, 0, 2, 0], vec![1; 253], vec![7; 254], vec![8; 509], (0..=255).collect()] {
    expected.extend(legacy_frame(*b"FJ01", &body).unwrap());
    encode_log_frame_into(*b"FJ01", &body, &mut frames).unwrap();
    assert_eq!(frames, expected);
  }
}
