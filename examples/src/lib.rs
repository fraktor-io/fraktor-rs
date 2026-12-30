// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for runnable `fraktor-examples` binaries, output verification,
//! and the `no_std` embedded actor kernel example.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(feature = "std")]
pub mod adaptor_greeter;
#[cfg(feature = "std")]
pub mod classic_aggregator;
#[cfg(feature = "std")]
pub mod classic_backoff_supervisor;
#[cfg(feature = "std")]
pub mod classic_consistent_hashing_router;
#[cfg(feature = "std")]
pub mod classic_dispatcher_selection;
#[cfg(feature = "std")]
pub mod classic_graceful_stop;
#[cfg(feature = "std")]
pub mod classic_iot_tutorial;
#[cfg(feature = "std")]
pub mod classic_logging;
#[cfg(feature = "std")]
pub mod classic_mailbox_selection;
#[cfg(feature = "std")]
pub mod classic_mini_bank_account;
#[cfg(feature = "std")]
pub mod classic_mini_chatroom;
#[cfg(feature = "std")]
pub mod classic_per_session_child;
#[cfg(feature = "std")]
pub mod classic_pipe_to;
#[cfg(feature = "std")]
pub mod classic_tail_chopping;
#[cfg(feature = "std")]
pub mod coordination_lease;
#[cfg(feature = "std")]
pub mod edge_gateway_lifecycle;
#[cfg(feature = "std")]
mod json_adapter;
pub mod no_std_minimal;
#[cfg(feature = "std")]
pub mod persistence_durable_state_typed;
#[cfg(feature = "std")]
pub mod persistence_event_sourced_typed;
#[cfg(feature = "std")]
pub mod stream_collecting_subscriber;
#[cfg(feature = "std")]
pub mod stream_graph_dsl;
#[cfg(feature = "std")]
pub mod stream_io_framing_compression;
#[cfg(feature = "std")]
pub mod stream_io_support;
#[cfg(feature = "std")]
pub mod stream_kill_switch_hub;
#[cfg(feature = "std")]
pub mod stream_linear_operators_cookbook;
#[cfg(feature = "std")]
pub mod stream_supervision_error_handling;
#[cfg(feature = "std")]
pub mod stream_support;
#[cfg(feature = "std")]
pub mod stream_tcp_echo;
#[cfg(feature = "std")]
pub mod stream_typed_actor_flow_ask;
#[cfg(feature = "std")]
pub mod stream_typed_actor_sink_ack;
#[cfg(feature = "std")]
pub mod stream_typed_actor_source_backpressure;
#[cfg(feature = "std")]
pub mod stream_typed_interop;
#[cfg(feature = "std")]
pub mod stream_typed_pubsub_materializer;
#[cfg(test)]
mod tests;
#[cfg(feature = "std")]
pub mod typed_actor_ask;
#[cfg(feature = "std")]
pub mod typed_actor_ask_with_status;
#[cfg(feature = "std")]
pub mod typed_adapted_response;
#[cfg(feature = "std")]
pub mod typed_adaptor_greeter;
#[cfg(feature = "std")]
pub mod typed_aggregator;
#[cfg(feature = "std")]
pub mod typed_consistent_hashing_router;
#[cfg(feature = "std")]
pub mod typed_coordinated_shutdown;
#[cfg(feature = "std")]
pub mod typed_event_stream;
#[cfg(feature = "std")]
pub mod typed_graceful_stop;
#[cfg(feature = "std")]
pub mod typed_hotswap_become;
#[cfg(feature = "std")]
pub mod typed_iot_tutorial;
#[cfg(feature = "std")]
pub mod typed_logging;
#[cfg(feature = "std")]
pub mod typed_manual_time;
#[cfg(feature = "std")]
pub mod typed_mini_bank_account;
#[cfg(feature = "std")]
pub mod typed_mini_chatroom;
#[cfg(feature = "std")]
pub mod typed_mini_rate_limiter;
#[cfg(feature = "std")]
pub mod typed_per_session_child;
#[cfg(feature = "std")]
pub mod typed_pipe_to_self;
#[cfg(feature = "std")]
pub mod typed_props;
#[cfg(feature = "std")]
pub mod typed_pubsub_topic;
#[cfg(feature = "std")]
pub mod typed_receive_timeout;
#[cfg(feature = "std")]
pub mod typed_receptionist;
#[cfg(feature = "std")]
pub mod typed_routers;
#[cfg(feature = "std")]
pub mod typed_scheduler;
#[cfg(feature = "std")]
pub mod typed_standalone_ask;
#[cfg(feature = "std")]
pub mod typed_supervision_backoff;
#[cfg(feature = "std")]
pub mod typed_supervision_bubbling;
#[cfg(feature = "std")]
pub mod typed_supervision_lifecycle;
#[cfg(feature = "std")]
pub mod typed_supervision_strategies;
#[cfg(feature = "std")]
pub mod typed_tail_chopping;
#[cfg(feature = "std")]
pub mod typed_timer_buncher;

#[cfg(feature = "std")]
use std::io::{self, Write};

/// Runs an example entry point against standard output without using `println!`.
///
/// Each write locks the output for itself. The example does not keep the lock,
/// because the threads of its actor system may log to the same output, and the
/// end of the system waits for them.
///
/// # Errors
///
/// Returns any I/O error raised while writing or flushing standard output.
#[cfg(feature = "std")]
pub fn run_example<F>(entry: F) -> io::Result<()>
where
  F: FnOnce(&mut dyn Write) -> io::Result<()>,
{
  let mut stdout = io::stdout();
  entry(&mut stdout)?;
  stdout.flush()
}

/// Runs an async example entry point against standard output, as [`run_example`]
/// does for a synchronous one.
///
/// # Errors
///
/// Returns any I/O error raised while writing or flushing standard output.
#[cfg(feature = "std")]
pub async fn run_example_async<F>(entry: F) -> io::Result<()>
where
  F: AsyncFnOnce(&mut dyn Write) -> io::Result<()>,
{
  let mut stdout = io::stdout();
  entry(&mut stdout).await?;
  stdout.flush()
}

/// Compares actual example stdout against its expected output file contents.
///
/// # Errors
///
/// Returns a diagnostic message containing both expected and actual output when they differ.
#[cfg(feature = "std")]
pub fn verify_output(example: &str, actual: &str, expected: &str) -> Result<(), String> {
  let normalized_actual = actual.replace("\r\n", "\n");
  let normalized_expected = expected.replace("\r\n", "\n");
  if normalized_actual == normalized_expected {
    return Ok(());
  }
  Err(format!(
    "example `{example}` stdout mismatch\n--- expected ---\n{normalized_expected}--- actual ---\n{normalized_actual}"
  ))
}
