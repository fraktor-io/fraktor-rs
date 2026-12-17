// SPDX-License-Identifier: Apache-2.0

//! Feeds the Protobuf payloads of the Artery handshake (`HandshakeReq`,
//! `HandshakeRsp`, `UniqueAddress`, `Address`) to their decoders. The first
//! byte picks the decoder; the rest is the message. A message that decodes
//! encodes again and decodes to the same value.

#![no_main]

use fraktor_actor as _;
use fraktor_remote_kernel::kernel::control::{HandshakeReq, HandshakeRsp, UniqueAddress};
use libfuzzer_sys::fuzz_target;

// A control message fits one ordinary frame.
const MAX_INPUT: usize = 256 * 1024;

fuzz_target!(|data: &[u8]| {
  let Some((&selector, message)) = data.split_first() else {
    return;
  };
  if message.len() > MAX_INPUT {
    return;
  }
  match selector % 4 {
    | 0 => {
      if let Ok(request) = HandshakeReq::decode(message) {
        let encoded = request.encode().expect("a decoded HandshakeReq encodes");
        assert_eq!(HandshakeReq::decode(&encoded).ok(), Some(request));
      }
    },
    | 1 => {
      if let Ok(response) = HandshakeRsp::decode(message) {
        let encoded = response.encode().expect("a decoded HandshakeRsp encodes");
        assert_eq!(HandshakeRsp::decode(&encoded).ok(), Some(response));
      }
    },
    | 2 => {
      if let Ok(unique) = UniqueAddress::decode(message) {
        let encoded = unique.encode().expect("a decoded UniqueAddress encodes");
        assert_eq!(UniqueAddress::decode(&encoded).ok(), Some(unique));
      }
    },
    | _ => {
      if let Ok(address) = UniqueAddress::decode_address(message) {
        let encoded = UniqueAddress::encode_address(&address).expect("a decoded Address encodes");
        assert_eq!(UniqueAddress::decode_address(&encoded).ok(), Some(address));
      }
    },
  }
});
