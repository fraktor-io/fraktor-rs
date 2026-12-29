# #206 / #218 既知の例外の一覧（原典のファイルが決まらない 29 件）

[English](./issue-206-known-exceptions.md) | 日本語

- 対象: [Issue #206](https://github.com/fraktor-io/fraktor-rs/issues/206)、[Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218)、[PR #215](https://github.com/fraktor-io/fraktor-rs/pull/215)
- 根拠: 設計 [`docs/design/issue-206-license-policy.ja.md`](./issue-206-license-policy.ja.md) 前提 7.2・§1.3・§3.1・§3.4.4（C6）
- 件数: 全 29 件（要確認 27 件、強い根拠あり・原典ファイル未特定 2 件）

以下の 29 件は、いずれも Pekko 由来（`Apache-2.0`）としてヘッダーを付けているが、対応する原典の単一ファイルを機械で特定できなかったものである。
すべてのファイルに、少なくとも ASF の帰属表示（Apache Pekko の派生物であること）と、原典 `NOTICE` に合わせた既定の表示（Akka 由来の形と `Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>`。第三者の表示があるものはそのブロックも併記）を付けている。
原典のファイルを 1 件ずつ確かめていないため、29 件すべてについて**年と著作権者は未確認**である。あとで原典のファイルが特定できたら、[`issue-206-file-origin.tsv`](./issue-206-file-origin.tsv) の `原典ファイル` を埋めてヘッダーを付け直せる（`--remove` と `--apply --manifest`）。

| # | パス | 根拠の種類 | 原典のファイルが決まらない理由 | 年と著作権者 |
|--:|:---|:---|:---|:---|
| 1 | `crates/actor/bundle/tests/byte_string_input_stream_no_copy_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 2 | `crates/actor/bundle/tests/context_stash_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 3 | `crates/actor/kernel/src/kernel/collections/double_linked_list/list_model_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 4 | `crates/actor/bundle/tests/event_stream_lower_restart_spec.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 5 | `crates/actor/bundle/tests/frequency_sketch_allocation_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 6 | `crates/actor/bundle/tests/frequency_sketch_property_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 7 | `crates/actor/bundle/tests/fsm_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 8 | `crates/actor/bundle/tests/g0f_review_a_no_duplicate_failure_delivery.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 9 | `crates/actor/bundle/tests/g0f_review_a_system_failure_log.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 10 | `crates/actor/bundle/tests/g0f_review_c1_intermediate_unsubscribe.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 11 | `crates/actor/bundle/tests/g0f_review_c2_late_hierarchy_descendant_propagation.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 12 | `crates/actor/bundle/tests/g0f_review_c2_late_hierarchy_reaches_an_existing_channel.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 13 | `crates/actor/bundle/tests/g0f_review_c2_parent_first_and_removal.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 14 | `crates/actor/bundle/tests/g0f_review_c3_other_parent_path.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 15 | `crates/actor/bundle/tests/g0f_review_e1_level_before_loggers.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 16 | `crates/actor/bundle/tests/g0f_review_e2_logger_set_change.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 17 | `crates/actor/bundle/tests/g0f_review_f_terminated_subscription.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 18 | `crates/actor/bundle/tests/glob_property_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 19 | `crates/actor/bundle/tests/pretty_duration_format_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 20 | `crates/actor/bundle/tests/pretty_duration_property_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 21 | `crates/actor/bundle/tests/supervision_all_for_one_regression.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 22 | `crates/actor/bundle/tests/switch_extra_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 23 | `crates/actor/bundle/tests/switch_model_test.rs` | 原典への言及（Pekko の明記なし） | 「original」「upstream」への言及はあるが、原典が Pekko だと明記が無い | 未確認 |
| 24 | `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 25 | `crates/actor-testkit/bundle/src/lib.rs` | 原典パス | 強い根拠はあるが、原典のファイルに行き着かない | 未確認 |
| 26 | `crates/actor-testkit/bundle/src/manual_scheduler/shared_state.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
| 27 | `crates/actor-testkit/bundle/src/manual_scheduler_test.rs` | 原典への対応・移植の語（Pekko の明記なし） | 「corresponding to」「the ported」「original `X`」、または行をまたいだ「the original」がある（H1 の規則 3） | 未確認 |
| 28 | `crates/actor-testkit/bundle/src/test_kit/expected_messages/class_of.rs` | Mirrors | 強い根拠はあるが、原典のファイルに行き着かない | 未確認 |
| 29 | `crates/actor-testkit/bundle/src/test_kit/test_kit_value_test.rs` | Pekko言及 | Pekko への言及はあるが、原典との対応の明記が無い（設計の参考か写しか未確認） | 未確認 |
