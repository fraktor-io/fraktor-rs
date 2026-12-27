// SPDX-License-Identifier: Apache-2.0
//! The `cargo test` commands of the quint job's MBT part and the shard of each.

/// The matrix of `scripts/ci_quint_parts.py` has the same number of shards.
pub(super) const SHARDS: usize = 6;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Shards {
  /// Each shard takes every `SHARDS`th test.
  Each,
  One(usize),
}

/// `cargo test <args> <filter> -- --ignored`, whose list is recorded under `step` of
/// `mbt-replays/`.
#[derive(Clone, Copy, Debug)]
pub(super) struct Suite {
  pub(super) shards: Shards,
  pub(super) step:   &'static str,
  pub(super) args:   &'static [&'static str],
  pub(super) filter: Option<&'static str>,
}

impl Suite {
  pub(super) fn runs_on(&self, shard: usize) -> bool {
    match self.shards {
      | Shards::Each => true,
      | Shards::One(owner) => owner == shard,
    }
  }

  pub(super) fn package(&self) -> Option<&'static str> {
    self.args.iter().position(|arg| *arg == "-p").map(|at| self.args[at + 1])
  }

  pub(super) fn command(&self) -> Vec<&'static str> {
    let mut command = vec!["cargo", "test"];
    command.extend(self.args);
    command.extend(self.filter);
    command.extend(["--", "--ignored"]);
    command
  }
}

/// In the order in which a shard builds them and its pool starts their tests. The actor kernel is
/// last: its tests are many and short, so they fill the CPUs beside the few long tests of the other
/// suites.
pub(super) const SUITES: &[Suite] = &[
  Suite {
    shards: Shards::One(1),
    step:   "quint-connect MBT",
    args:   &["-p", "fraktor-testkit", "--lib"],
    filter: Some("_mbt_test::"),
  },
  Suite {
    shards: Shards::One(1),
    step:   "Testkit external MBT",
    args:   &[
      "-p",
      "fraktor-testkit",
      "--test",
      "executor_timer_deadline_mbt_test",
      "--test",
      "test_actor_ref_non_actor_supervisor_mbt_test",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(4),
    step:   "Typed actor MBT",
    args:   &["-p", "fraktor-testkit-typed", "--test", "quint_replays", "--test", "typed_supervision_mbt_test"],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Persistence std driver MBT",
    args:   &["-p", "fraktor-persistence-adaptor-std", "--lib", "--test", "quint_replays"],
    filter: None,
  },
  Suite {
    shards: Shards::One(4),
    step:   "Stream kernel MBT",
    args:   &["-p", "fraktor-stream-kernel", "--test", "quint_replays"],
    filter: None,
  },
  Suite {
    shards: Shards::One(4),
    step:   "Stream bundle MBT",
    args:   &["-p", "fraktor-stream", "--test", "hub_contract", "--test", "stream_supervisor_hierarchy_mt_mbt"],
    filter: None,
  },
  Suite {
    shards: Shards::One(3),
    step:   "Edge session and gateway proxy MBT",
    args:   &["-p", "fraktor-edge-kernel", "--test", "edge_kernel"],
    filter: Some("_mbt_test::"),
  },
  Suite {
    shards: Shards::One(6),
    step:   "Remote kernel MBT",
    args:   &[
      "-p",
      "fraktor-remote-kernel",
      "--test",
      "daemon_msg_create_serializer_spec",
      "--test",
      "flush_on_shutdown_spec",
      "--test",
      "large_messages_stream_spec",
      "--test",
      "remote_compression_advertise_mbt_test",
      "--test",
      "remote_compression_drop_mbt_test",
      "--test",
      "remote_compression_sampling_mbt_test",
      "--test",
      "remote_compression_wire_mbt_test",
      "--test",
      "remote_envelope_buffer_pool_mbt_test",
      "--test",
      "remote_inbound_deserialization_mbt_test",
      "--test",
      "remote_instruments_mbt_test",
      "--test",
      "remote_quarantine_notice_mbt_test",
      "--test",
      "remote_subscriptions_mbt_test",
      "--test",
      "remote_system_message_mbt_test",
      "--test",
      "remote_timer_spec",
      "--test",
      "remote_unified_association_mbt_test",
      "--test",
      "remote_watcher_mbt_test",
      "--test",
      "restart_counter_spec",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(6),
    step:   "Remote bundle MBT",
    args:   &["-p", "fraktor-remote", "--features", "tokio", "--test", "remote_tls_spec"],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Embassy host signal MBT",
    args:   &["-p", "fraktor-actor-adaptor-embassy", "--test", "embassy_host_signal_mbt"],
    filter: None,
  },
  Suite {
    shards: Shards::One(2),
    step:   "Std adaptor MBT",
    args:   &[
      "-p",
      "fraktor-actor-adaptor-std",
      "--features",
      "tracing",
      "--lib",
      "--test",
      "runnable_mbt_test",
      "--test",
      "std_affinity_pool_mbt_test",
      "--test",
      "std_fork_join_blocking_mbt_test",
      "--test",
      "std_fork_join_executor_mbt_test",
      "--test",
      "std_thread_life_mbt_test",
      "--test",
      "std_thread_pool_mbt_test",
      "--test",
      "std_thread_pool_factory_mbt_test",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Tokio adaptor MBT",
    args:   &["-p", "fraktor-actor-adaptor-tokio", "--test", "tokio_tick_driver_mbt_test"],
    filter: None,
  },
  Suite {
    shards: Shards::One(5),
    step:   "Persistence kernel MBT",
    args:   &["-p", "fraktor-persistence-kernel", "--test", "quint_replays"],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Persistence typed effector MBT",
    args:   &["-p", "fraktor-persistence-typed", "--test", "effector"],
    filter: None,
  },
  Suite {
    shards: Shards::One(2),
    step:   "Edge TCP gateway MBT",
    args:   &["-p", "fraktor-edge-adaptor-tokio", "--test", "tcp_gateway"],
    filter: Some("_mbt_test::"),
  },
  Suite {
    shards: Shards::One(3),
    step:   "Actor kernel MBT",
    args:   &["-p", "fraktor-actor-kernel", "--test", "lend_cell_mbt_test", "--test", "adapter_creation_mbt_test"],
    filter: None,
  },
  Suite {
    shards: Shards::One(2),
    step:   "Actor bundle MBT",
    args:   &[
      "-p",
      "fraktor-actor",
      "--test",
      "actor_mailbox_spec",
      "--test",
      "actor_selection_ask_mbt",
      "--test",
      "auto_receive",
      "--test",
      "balancing_team_pool_mbt",
      "--test",
      "dispatcher_after_drop_mbt",
      "--test",
      "dispatcher_execution_context_mbt_test",
      "--test",
      "given_execution_context_mbt_test",
      "--test",
      "mailbox_contract",
      "--test",
      "outside_watch_threads_mbt_test",
      "--test",
      "custom_guardian_mbt_test",
      "--test",
      "pool_cell_watch_mbt_test",
      "--test",
      "router_resizer_start_mbt_test",
      "--test",
      "thread_names_mbt_test",
      "--test",
      "scheduler_task_hand_over_mbt_test",
      "--test",
      "scheduler_thread_mbt_test",
      "--test",
      "system_clock_requirement_mbt_test",
      "--test",
      "module_dispatchers_mbt_test",
      "--test",
      "guardian_delivery_mbt_test",
      "--test",
      "last_messages_mbt_test",
      "--test",
      "system_termination_mbt_test",
      "--test",
      "event_stream_unsubscriber_contract_mbt_test",
      "--test",
      "rejected_actor_start_mbt_test",
      "--test",
      "top_level_attach_mbt_test",
      "--test",
      "restart_stash_overflow_mbt_test",
      "--test",
      "panicking_watcher_termination_mbt_test",
      "--test",
      "calling_thread_sender_panic_mbt_test",
      "--test",
      "coordinated_shutdown_dispatcher_mbt_test",
      "--test",
      "user_boundary_end_mbt_test",
      "--test",
      "boundary_close_replay_test",
      "--test",
      "termination_callback_end_replay_test",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "ITF cache domain MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "itf_cache_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "ITF cache mutant guard MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "itf_cache_mutant_guard_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Spec layout domain MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "spec_layout_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Quint PR checks domain MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "quint_pr_checks_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Spec version domain MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "qnt_spec_lint_version_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Proof part domain MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "proof_part_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Evidence audit MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "workflow-verify",
      "--test",
      "selection_mbt",
    ],
    filter: None,
  },
  Suite {
    shards: Shards::One(1),
    step:   "Config kernel MBT",
    args:   &["-p", "fraktor-config-kernel", "--test", "quint_replays"],
    filter: None,
  },
  Suite {
    shards: Shards::One(4),
    step:   "Typed delivery MBT",
    args:   &["--locked", "-p", "fraktor-testkit-typed", "--test", "reliable_delivery_spec"],
    filter: None,
  },
  Suite {
    shards: Shards::Each,
    step:   "quint-connect MBT",
    args:   &[
      "--locked",
      "--manifest-path",
      "tools/kernel-source-tests/Cargo.toml",
      "--lib",
      "--no-default-features",
      "--features",
      "test-support,blocking-api",
    ],
    filter: Some("_mbt_test::"),
  },
];
