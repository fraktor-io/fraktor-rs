// SPDX-License-Identifier: Apache-2.0

//! Tests of the gateway over real TCP, TLS, and WebSocket connections, with an actor system and an edge device.

mod ask_replies_mbt_test;
mod ask_replies_test;
mod connection_test;
mod fixtures;
mod host;
mod hub_lifecycle_mbt_test;
mod raw_device;
mod replay;
mod session_mbt_test;
mod test_time;
mod tls_and_hub_test;
mod websocket_close_mbt_test;
mod websocket_device;
mod websocket_test;
