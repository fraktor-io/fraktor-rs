# #206 / #218 Known Exceptions (94 Files Without Resolved Upstream File)

English | [日本語](./issue-206-known-exceptions.ja.md)

- Scope: [Issue #206](https://github.com/fraktor-io/fraktor-rs/issues/206), [Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218), [PR #215](https://github.com/fraktor-io/fraktor-rs/pull/215)
- Basis: Design [`docs/design/issue-206-license-policy.md`](./issue-206-license-policy.md), Assumption 7.2, §1.3, §3.1, §3.4.4 (C6)
- Count: 94 files total (85 needing verification, 9 with strong evidence but unresolved upstream file)

All 94 files below carry an `Apache-2.0` header as Apache Pekko derivatives, but no single corresponding upstream file could be identified mechanically.
Every file includes at least ASF attribution (identifying it as a derivative of Apache Pekko) and the default notice matching upstream `NOTICE` (Akka-derived form and `Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>`, plus any applicable third-party notice block).
Because the upstream files have not been verified one by one, **copyright years and holders remain unverified** for all 94 files. Once an upstream file is identified, fill in the upstream-file column (`原典ファイル`) in [`issue-206-file-origin.tsv`](./issue-206-file-origin.tsv) and reapply the header (`--remove` followed by `--apply --manifest`).

| # | Path | Evidence Type | Why Upstream File Is Unresolved | Year and Copyright Holder |
|--:|:---|:---|:---|:---|
| 1 | `crates/fraktor-actor/src/kernel/actor_system/wait_drivers.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 2 | `crates/fraktor-actor/src/adaptor/random_id_generator_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 3 | `crates/fraktor-actor/src/adaptor/status_reply_ack.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 4 | `crates/fraktor-actor/src/adaptor/system_clock.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 5 | `crates/fraktor-actor/src/adaptor/system_host_dns_configuration.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 6 | `crates/fraktor-actor/src/adaptor/system_host_dns_configuration_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 7 | `crates/fraktor-actor/src/adaptor/unsupported_id_generator_policy_error.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 8 | `crates/fraktor-actor/src/adaptor/unwind_catcher.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 9 | `crates/fraktor-actor/src/adaptor/windows_adapter.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 10 | `crates/fraktor-actor/src/adaptor/windows_adapter_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 11 | `crates/fraktor-actor/src/kernel/actor_system/actor_system_value_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 12 | `crates/fraktor-actor/src/kernel/address/address_value.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 13 | `crates/fraktor-actor/src/kernel/byte_iterator/byte_order.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 14 | `crates/fraktor-actor/src/kernel/byte_string/byte_string_input_stream_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 15 | `crates/fraktor-actor/src/kernel/byte_string/end_of_stream_error.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 16 | `crates/fraktor-actor/src/kernel/byte_string/index_out_of_bounds_error.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 17 | `crates/fraktor-actor/src/kernel/byte_string/mark_not_supported_error.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 18 | `crates/fraktor-actor/src/kernel/clock.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 19 | `crates/fraktor-actor/src/kernel/double_linked_list/node_id.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 20 | `crates/fraktor-actor/src/kernel/executor/function_boundary.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 21 | `crates/fraktor-actor/src/kernel/executor/noop_boundary.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 22 | `crates/fraktor-actor/src/kernel/executor/shard_boundary.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 23 | `crates/fraktor-actor/src/kernel/frequency_list/frequency_list_value_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 24 | `crates/fraktor-actor/src/kernel/frequency_sketch/bits_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 25 | `crates/fraktor-actor/src/kernel/frequency_sketch/counter_bits.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 26 | `crates/fraktor-actor/src/kernel/frequency_sketch/counter_matrix.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 27 | `crates/fraktor-actor/src/kernel/frequency_sketch/fast_frequency_sketch_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 28 | `crates/fraktor-actor/src/kernel/frequency_sketch/frequency_sketch_value_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 29 | `crates/fraktor-actor/src/kernel/frequency_sketch/hasher_seal.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 30 | `crates/fraktor-actor/src/kernel/frequency_sketch/murmur3.rs` | Third-party code mention | References third-party code used by Pekko (`scala-library`, `hash-prospector`) (rule 4) | Unverified |
| 31 | `crates/fraktor-actor/src/kernel/frequency_sketch/reset_size.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 32 | `crates/fraktor-actor/src/kernel/frequency_sketch/sketch_depth.rs` | Upstream correspondence/port wording (Pekko not named) | Contains "corresponding to", "the ported", "original `X`", or cross-line "the original" (H1 rule 3) | Unverified |
| 33 | `crates/fraktor-actor/src/kernel/frequency_sketch/sketch_width.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 34 | `crates/fraktor-actor/src/kernel/frequency_sketch/string_hash_code.rs` | Upstream path | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 35 | `crates/fraktor-actor/src/kernel/frequency_sketch/string_hasher_test.rs` | Third-party code mention | References third-party code used by Pekko (`scala-library`, `hash-prospector`) (rule 4) | Unverified |
| 36 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_config.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 37 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_config_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 38 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_error.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 39 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 40 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_values.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 41 | `crates/fraktor-actor/src/kernel/io/dns/dns_settings_values_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 42 | `crates/fraktor-actor/src/kernel/io/dns/domain_name_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 43 | `crates/fraktor-actor/src/kernel/io/dns/host_dns_configuration.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 44 | `crates/fraktor-actor/src/kernel/io/dns/id_generation_error.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 45 | `crates/fraktor-actor/src/kernel/io/dns/message_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 46 | `crates/fraktor-actor/src/kernel/io/dns/nameservers_setting.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 47 | `crates/fraktor-actor/src/kernel/io/dns/ndots_setting.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 48 | `crates/fraktor-actor/src/kernel/io/dns/record_class_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 49 | `crates/fraktor-actor/src/kernel/io/dns/resolv_conf_parser_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 50 | `crates/fraktor-actor/src/kernel/io/dns/resource_record_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 51 | `crates/fraktor-actor/src/kernel/io/dns/search_domains_setting.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 52 | `crates/fraktor-actor/src/kernel/io/dns/ttl_setting.rs` | Mirrors (upstream not named) | States correspondence to "original" without explicitly naming Pekko | Unverified |
| 53 | `crates/fraktor-actor/src/kernel/io/dns/ttl_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 54 | `crates/fraktor-actor/src/kernel/io/dns/wire_reader.rs` | Upstream path | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 55 | `crates/fraktor-actor/src/kernel/io/dns/wire_reader_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 56 | `crates/fraktor-actor/src/kernel/pretty_duration/pretty_duration_input.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 57 | `crates/fraktor-actor/src/kernel/supervision/failure_catcher.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 58 | `crates/fraktor-actor/src/kernel/supervision/restart_limit.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 59 | `crates/fraktor-actor/src/kernel/supervision/run_outcome.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 60 | `crates/fraktor-actor/src/kernel/switch/locked_switch.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 61 | `crates/fraktor-actor/src/kernel/switch/revert_guard.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 62 | `crates/fraktor-actor/src/kernel/switch/switch_value_test.rs` | Upstream correspondence/port wording (Pekko not named) | Contains "corresponding to", "the ported", "original `X`", or cross-line "the original" (H1 rule 3) | Unverified |
| 63 | `crates/fraktor-actor/src/kernel/version/fraktor_version_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 64 | `crates/fraktor-actor/src/kernel/version/unsupported_fraktor_version_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 65 | `crates/fraktor-actor/src/kernel/version/version_value_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 66 | `crates/fraktor-actor/tests/byte_string_input_stream_no_copy_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 67 | `crates/fraktor-actor/tests/context_stash_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 68 | `crates/fraktor-actor/tests/double_linked_list_model_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 69 | `crates/fraktor-actor/tests/event_stream_lower_restart_spec.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 70 | `crates/fraktor-actor/tests/frequency_sketch_allocation_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 71 | `crates/fraktor-actor/tests/frequency_sketch_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 72 | `crates/fraktor-actor/tests/fsm_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 73 | `crates/fraktor-actor/tests/g0f_review_a_no_duplicate_failure_delivery.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 74 | `crates/fraktor-actor/tests/g0f_review_a_system_failure_log.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 75 | `crates/fraktor-actor/tests/g0f_review_c1_intermediate_unsubscribe.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 76 | `crates/fraktor-actor/tests/g0f_review_c2_late_hierarchy_descendant_propagation.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 77 | `crates/fraktor-actor/tests/g0f_review_c2_late_hierarchy_reaches_an_existing_channel.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 78 | `crates/fraktor-actor/tests/g0f_review_c2_parent_first_and_removal.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 79 | `crates/fraktor-actor/tests/g0f_review_c3_other_parent_path.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 80 | `crates/fraktor-actor/tests/g0f_review_e1_level_before_loggers.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 81 | `crates/fraktor-actor/tests/g0f_review_e2_logger_set_change.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 82 | `crates/fraktor-actor/tests/g0f_review_f_terminated_subscription.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 83 | `crates/fraktor-actor/tests/glob_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 84 | `crates/fraktor-actor/tests/pretty_duration_format_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 85 | `crates/fraktor-actor/tests/pretty_duration_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 86 | `crates/fraktor-actor/tests/supervision_all_for_one_regression.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 87 | `crates/fraktor-actor/tests/switch_extra_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 88 | `crates/fraktor-actor/tests/switch_model_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 89 | `crates/fraktor-testkit/src/fraktorspec/fraktor_spec_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 90 | `crates/fraktor-testkit/src/lib.rs` | Upstream path | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 91 | `crates/fraktor-testkit/src/manual_scheduler/shared_state.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 92 | `crates/fraktor-testkit/src/manual_scheduler_test.rs` | Upstream correspondence/port wording (Pekko not named) | Contains "corresponding to", "the ported", "original `X`", or cross-line "the original" (H1 rule 3) | Unverified |
| 93 | `crates/fraktor-testkit/src/test_kit/expected_messages/class_of.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 94 | `crates/fraktor-testkit/src/test_kit/test_kit_value_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
