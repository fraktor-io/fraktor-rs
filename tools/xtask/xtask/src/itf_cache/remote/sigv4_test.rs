// SPDX-License-Identifier: Apache-2.0
use super::{authorization, hmac, Credentials, SignedRequest};
use crate::itf_cache::domain::compute_sha256_hex;

/// The example "GET Object" of the Amazon S3 API reference, "Signature Calculations for the
/// Authorization Header: Transferring Payload in a Single Chunk". The signature does not cover the
/// access key ID, so the test uses a neutral one.
#[test]
fn the_published_get_object_example_has_its_signature() {
  let credentials = Credentials {
    access_key_id:     "example-key-id".to_owned(),
    secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
  };
  let empty = compute_sha256_hex(b"");
  let request = SignedRequest {
    method:         "GET",
    path:           "/test.txt",
    headers:        &[
      ("host", "examplebucket.s3.amazonaws.com"),
      ("range", "bytes=0-9"),
      ("x-amz-content-sha256", &empty),
      ("x-amz-date", "20130524T000000Z"),
    ],
    payload_sha256: &empty,
    timestamp:      "20130524T000000Z",
  };
  assert_eq!(
    authorization(&request, &credentials, "us-east-1"),
    "AWS4-HMAC-SHA256 Credential=example-key-id/20130524/us-east-1/s3/aws4_request, \
     SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
     Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
  );
}

/// Test cases 2 and 6 of RFC 4231: a short key, and one longer than a block.
#[test]
fn hmac_matches_rfc_4231() {
  let hex = |bytes: [u8; 32]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
  let short = hmac(b"Jefe", b"what do ya want for nothing?");
  assert_eq!(hex(short), "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
  let long = hmac(&[0xaa; 131], b"Test Using Larger Than Block-Size Key - Hash Key First");
  assert_eq!(hex(long), "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
}
