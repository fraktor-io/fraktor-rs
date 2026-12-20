// SPDX-License-Identifier: Apache-2.0

use std::{env, fs, path::PathBuf, process};

use super::{FailureRecord, PersistenceError, SequenceCodec};

fn temp_file(name: &str) -> PathBuf {
  env::temp_dir().join(format!("fraktor-testkit-pbt-{}-{name}", process::id()))
}

#[test]
fn encode_decode_round_trips_multiline_failure_and_sequence() {
  let record =
    FailureRecord::new("example\\prop", 0x0000_0000_D0B1_E000, 400, "line1\nline2\\end\rcr", vec![10_u32, 20, 30]);
  assert_eq!(record.version(), FailureRecord::<u32>::FORMAT_VERSION);
  let encoded = record.encode().expect("encode succeeds");
  let decoded = FailureRecord::<u32>::decode(&encoded).expect("decode succeeds");
  assert_eq!(decoded, record);
}

#[test]
fn write_and_read_file_round_trips() {
  let path = temp_file("record_round_trip.pbt");
  let record = FailureRecord::new("disk_prop", 0xABCD, 50, "mismatch", vec![1_u8, 2, 3]);
  record.write_to_path(&path).expect("write succeeds");
  let loaded = FailureRecord::<u8>::read_from_path(&path).expect("read succeeds");
  drop(fs::remove_file(&path));
  assert_eq!(loaded, record);
}

#[test]
fn decode_rejects_missing_separator_bad_version_and_length_mismatch() {
  assert_eq!(FailureRecord::<u8>::decode("format-version: 1\n"), Err(PersistenceError::MissingSeparator));

  let wrong_ver = "\
format-version: 99
property: p
seed: 0x1
original-len: 2
minimal-len: 0
failure: boom
---
";
  assert_eq!(
    FailureRecord::<u8>::decode(wrong_ver),
    Err(PersistenceError::UnsupportedVersion { found: 99, expected: 1 })
  );

  let wrong_len = "\
format-version: 1
property: p
seed: 0x1
original-len: 2
minimal-len: 2
failure: boom
---
1
";
  assert_eq!(FailureRecord::<u8>::decode(wrong_len), Err(PersistenceError::LengthMismatch { declared: 2, actual: 1 }));
}

#[test]
fn encode_rejects_embedded_newline_in_item() {
  struct BadItem;
  impl SequenceCodec for BadItem {
    fn encode_line(&self) -> String {
      "bad\nline".to_owned()
    }

    fn decode_line(_: &str) -> Result<Self, String> {
      Ok(Self)
    }
  }

  let record = FailureRecord::new("p", 1, 1, "f", vec![BadItem]);
  assert!(matches!(record.encode(), Err(PersistenceError::InvalidLine { line: 1, .. })));
}
