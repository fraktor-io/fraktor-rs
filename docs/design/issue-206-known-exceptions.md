# #206 / #218 Known Exceptions (29 Files Without Resolved Upstream File)

English | [日本語](./issue-206-known-exceptions.ja.md)

- Scope: [Issue #206](https://github.com/fraktor-io/fraktor-rs/issues/206), [Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218), [PR #215](https://github.com/fraktor-io/fraktor-rs/pull/215)
- Basis: Design [`docs/design/issue-206-license-policy.md`](./issue-206-license-policy.md), Assumption 7.2, §1.3, §3.1, §3.4.4 (C6)
- Count: 29 files total (27 needing verification, 2 with strong evidence but unresolved upstream file)

All 29 files below carry an `Apache-2.0` header as Apache Pekko derivatives, but no single corresponding upstream file could be identified mechanically.
Every file includes at least ASF attribution (identifying it as a derivative of Apache Pekko) and the default notice matching upstream `NOTICE` (Akka-derived form and `Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>`, plus any applicable third-party notice block).
Because the upstream files have not been verified one by one, **copyright years and holders remain unverified** for all 29 files. Once an upstream file is identified, fill in the upstream-file column (`原典ファイル`) in [`issue-206-file-origin.tsv`](./issue-206-file-origin.tsv) and reapply the header (`--remove` followed by `--apply --manifest`).

| # | Path | Evidence Type | Why Upstream File Is Unresolved | Year and Copyright Holder |
|--:|:---|:---|:---|:---|
| 1 | `crates/actor/bundle/tests/byte_string_input_stream_no_copy_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 2 | `crates/actor/bundle/tests/context_stash_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 3 | `crates/actor/kernel/src/kernel/collections/double_linked_list/list_model_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 4 | `crates/actor/bundle/tests/event_stream_lower_restart_spec.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 5 | `crates/actor/bundle/tests/frequency_sketch_allocation_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 6 | `crates/actor/bundle/tests/frequency_sketch_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 7 | `crates/actor/bundle/tests/fsm_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 8 | `crates/actor/bundle/tests/g0f_review_a_no_duplicate_failure_delivery.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 9 | `crates/actor/bundle/tests/g0f_review_a_system_failure_log.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 10 | `crates/actor/bundle/tests/g0f_review_c1_intermediate_unsubscribe.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 11 | `crates/actor/bundle/tests/g0f_review_c2_late_hierarchy_descendant_propagation.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 12 | `crates/actor/bundle/tests/g0f_review_c2_late_hierarchy_reaches_an_existing_channel.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 13 | `crates/actor/bundle/tests/g0f_review_c2_parent_first_and_removal.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 14 | `crates/actor/bundle/tests/g0f_review_c3_other_parent_path.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 15 | `crates/actor/bundle/tests/g0f_review_e1_level_before_loggers.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 16 | `crates/actor/bundle/tests/g0f_review_e2_logger_set_change.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 17 | `crates/actor/bundle/tests/g0f_review_f_terminated_subscription.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 18 | `crates/actor/bundle/tests/glob_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 19 | `crates/actor/bundle/tests/pretty_duration_format_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 20 | `crates/actor/bundle/tests/pretty_duration_property_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 21 | `crates/actor/bundle/tests/supervision_all_for_one_regression.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 22 | `crates/actor/bundle/tests/switch_extra_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 23 | `crates/actor/bundle/tests/switch_model_test.rs` | Upstream mention (Pekko not named) | Mentions "original" or "upstream" without explicitly naming Pekko | Unverified |
| 24 | `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 25 | `crates/actor-testkit/bundle/src/lib.rs` | Upstream path | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 26 | `crates/actor-testkit/bundle/src/manual_scheduler/shared_state.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
| 27 | `crates/actor-testkit/bundle/src/manual_scheduler_test.rs` | Upstream correspondence/port wording (Pekko not named) | Contains "corresponding to", "the ported", "original `X`", or cross-line "the original" (H1 rule 3) | Unverified |
| 28 | `crates/actor-testkit/bundle/src/test_kit/expected_messages/class_of.rs` | Mirrors | Strong evidence exists, but no single upstream file could be resolved | Unverified |
| 29 | `crates/actor-testkit/bundle/src/test_kit/test_kit_value_test.rs` | Pekko mention | Mentions Pekko without specifying upstream correspondence (unverified whether design reference or port) | Unverified |
