// SPDX-License-Identifier: Apache-2.0

//! Byte format of frames, which every edge link shares.
//!
//! A frame is a seven-byte header followed by its payload. All numbers are big-endian.
//!
//! | Offset | Size | Field |
//! |---|---|---|
//! | 0 | 1 | Frame kind: 1 `Handshake`, 2 `HandshakeAck`, 3 `HandshakeReject`, 4 `Data`, 5 `CreditGrant`, 6 `Ping`, 7 `Pong` |
//! | 1 | 4 | Sequence number |
//! | 5 | 2 | Payload length in bytes |
//! | 7 | length | Payload |

mod edge_frame_decoder;
mod edge_wire_codec;
mod frame_header;

pub use edge_frame_decoder::EdgeFrameDecoder;
pub use edge_wire_codec::EdgeWireCodec;
use frame_header::FrameHeader;
