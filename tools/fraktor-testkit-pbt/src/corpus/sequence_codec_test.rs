// SPDX-License-Identifier: Apache-2.0

use super::SequenceCodec;

#[test]
fn primitive_codecs_round_trip() {
  assert_eq!(bool::decode_line(&true.encode_line()), Ok(true));
  assert_eq!(u8::decode_line(&255_u8.encode_line()), Ok(255));
  assert_eq!(u16::decode_line(&65_000_u16.encode_line()), Ok(65_000));
  assert_eq!(u32::decode_line(&42_u32.encode_line()), Ok(42));
  assert_eq!(u64::decode_line(&9_000_000_000_u64.encode_line()), Ok(9_000_000_000));
  assert_eq!(usize::decode_line(&123_usize.encode_line()), Ok(123));
  assert_eq!(i32::decode_line(&(-77_i32).encode_line()), Ok(-77));
  assert_eq!(i64::decode_line(&(-9_000_000_000_i64).encode_line()), Ok(-9_000_000_000));
}

#[test]
fn byte_vec_codec_round_trips_and_rejects_malformed_hex() {
  let empty: Vec<u8> = Vec::new();
  assert_eq!(empty.encode_line(), "hex:");
  assert_eq!(Vec::<u8>::decode_line("hex:"), Ok(empty));

  let payload = vec![0x00, 0x0a, 0xde, 0xad, 0xbe, 0xef];
  let encoded = payload.encode_line();
  assert_eq!(encoded, "hex:000adeadbeef");
  assert_eq!(Vec::<u8>::decode_line(&encoded), Ok(payload));

  assert!(Vec::<u8>::decode_line("00ff").is_err());
  assert!(Vec::<u8>::decode_line("hex:abc").is_err());
  assert!(Vec::<u8>::decode_line("hex:zz").is_err());
}

#[test]
fn string_codec_round_trips_and_rejects_invalid_utf8() {
  assert_eq!(String::new().encode_line(), "utf8:");
  assert_eq!(String::decode_line("utf8:"), Ok(String::new()));

  let sample = String::from("a-\n\r\0é\u{0660}");
  let encoded = sample.encode_line();
  assert!(!encoded.contains('\n') && !encoded.contains('\r'));
  assert_eq!(String::decode_line(&encoded), Ok(sample));

  assert!(String::decode_line("hex:61").is_err());
  assert!(String::decode_line("utf8:ff").is_err());
}
