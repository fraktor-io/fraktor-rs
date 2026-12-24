// SPDX-License-Identifier: Apache-2.0

use super::Sha256Digest;

#[test]
fn matches_nist_fips_180_4_test_vectors() {
  assert_eq!(Sha256Digest::hash_hex(b""), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  assert_eq!(Sha256Digest::hash_hex(b"abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  assert_eq!(
    Sha256Digest::hash_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
    "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
  );
}

#[test]
fn streaming_chunked_updates_match_one_shot_digest() {
  let payload = vec![b'a'; 1_000];
  let mut streaming = Sha256Digest::new();
  for chunk in payload.chunks(37) {
    streaming.update(chunk);
  }
  assert_eq!(streaming.finalize_hex(), Sha256Digest::hash_hex(&payload));
}

#[test]
fn validates_lowercase_64_hex_format() {
  let valid = Sha256Digest::hash_hex(b"hello");
  assert!(Sha256Digest::is_valid_hex(&valid));
  assert!(!Sha256Digest::is_valid_hex(&valid.to_ascii_uppercase()));
  assert!(!Sha256Digest::is_valid_hex(&valid[..63]));
}
