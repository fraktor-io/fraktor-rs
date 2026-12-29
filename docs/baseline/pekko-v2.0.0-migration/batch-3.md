# Migration to Pekko v2.0.0 (Batch 3): 39 Nodes Unchanged or Mechanically Changed

English | [日本語](batch-3.ja.md)

This record covers the remaining `green` nodes after Batch 1 ([batch-1.md](batch-1.md)) and Batch 2 ([batch-2.md](batch-2.md)) whose test cases and inputs did not change in v2.0.0. The verification method, upstream SHAs, and merge base `0ca804c7af` are identical to Batch 1.

## Verification method

- For each node's test file, commits on both branches (`git log <merge-base>..<tag> -- <path>`) and their `git patch-id --stable` hashes were collected, followed by inspecting `git diff -M -w v1.7.1 v2.0.0 -- <path>` excluding imports, package declarations, and blank lines. A local scratch helper (`tools/node_diff.sh`, not committed to the repo) produced outputs for all 39 nodes.
- Nodes labeled "same blob" were confirmed to have identical `git rev-parse v1.7.1:<path>` and `v2.0.0:<path>` hashes (15 nodes). Of these, 12 had no commits touching the test file on the `2.0` branch after the merge base; the other 3 (`ByteStringInputStreamSpec` `30a0046944`, `DomainNameSpec` `8391a2212e`, and `PekkoVersionSpec` `f86d79ba3c`) received the same patch on both branches. An initial note stating "12 nodes" counted only those with no `2.0` commits and was corrected during PR #169 review.
- Case markers (`" in {"`, `@Test`, and equivalents) matched between v1.7.1 and v2.0.0 across all 39 nodes. Ledger `cases` counts were not modified.
- Diffs consisted solely of import ordering and syntax (`870d4499cc` #2235, `9dfca01566` #3348), JUnit 5 migration (`ec27d6dd8c` #2724), `javafmt` (`00b0a99278` #2081), `assertInstanceOf` (`4d942a0ca7` #3088), `@nowarn` removal (`08ea94bb4b` #2001), Scala 3 `?` wildcards (`29dc5e8df3` #3048), `StandardCharsets` and `Seq` types (`8353a4f16c` #3301, `fef71efd85` #3539), and shared test clock helpers plus `RecencyList(clock)` factories (`ab12a8f5ec` #2766). None altered test inputs or expected outcomes.
- On the implementation side, in addition to the prior survey and supplement (re-evaluating 13 recorded divergences), commits potentially affecting ported observations were inspected: `fea9938cfa` #3622 (preventing recursive dispatcher rejection reports), `42a4596780` #3022 (overflow guard for huge `withinTimeRange`, whereas test cases use 500ms and 1s), and `8c48393cd3` #2208 (removing an internal `ExecutionContext`). None alters the observations of the ported cases.
- All Rust tests pass without modification.

## Nodes

| Node (under `.../org/apache/pekko/`) | Goal | Cases | Commits touching test file on `v2.0.0` branch | Rust |
|:---|:---|---:|:---|:---|
| `actor/ActorLifeCycleSpec.scala` | G0d | 7 | `870d4499cc` #2235 | `crates/actor/bundle/tests/actor_life_cycle_spec.rs` |
| `actor/setup/ActorSystemSetupSpec.scala` | G0issue150 | 5 | `870d4499cc` #2235 | `crates/actor/bundle/tests/actor_system_setup_spec.rs` |
| `actor/setup/ActorSystemSetupTest.java` | G0issue150 | 1 | `ec27d6dd8c` #2724, `00b0a99278` #2081 | `crates/actor/bundle/tests/actor_system_setup_test.rs` |
| `actor/ActorTimeoutSpec.scala` | G0issue101 | 2 | Same blob | `crates/actor/bundle/tests/actor_timeout_spec.rs` |
| `actor/AddressSpec.scala` | AddressSpec | 1 | `9dfca01566` #3348 | `crates/actor/bundle/tests/address_spec.rs` |
| `actor/AddressTest.java` | None | 1 | `ec27d6dd8c` #2724, `00b0a99278` #2081 | `crates/actor/bundle/tests/address_test.rs` |
| `util/ByteStringBuilderSpec.scala` | G0issue133 | 3 | Same blob | `crates/actor/bundle/tests/byte_string_builder_spec.rs` |
| `util/ByteStringInputStreamSpec.scala` | G0issue130 | 3 | Same blob | `crates/actor/bundle/tests/byte_string_input_stream_spec.rs` |
| `util/ByteStringTest.java` | G0issue133 | 2 | `ec27d6dd8c` #2724, `00b0a99278` #2081 | `crates/actor/bundle/tests/byte_string_test.rs` |
| `io/dns/DnsSettingsSpec.scala` | G0issue154 | 10 | `870d4499cc` #2235 | `crates/actor/bundle/tests/dns_settings_spec.rs` |
| `io/dns/internal/DomainNameSpec.scala` | G0issue142 | 6 | Same blob | `crates/actor/bundle/tests/domain_name_spec.rs` |
| `event/EventBusSpec.scala` | G0f | 42 | `870d4499cc` #2235, `08ea94bb4b` #2001 | `crates/actor/bundle/tests/event_bus_spec.rs` |
| `actor/ForwardActorSpec.scala` | G0c | 2 | Same blob | `crates/actor/bundle/tests/forward_actor_spec.rs` |
| `util/FrequencyListSpec.scala` | G0issue128 | 3 | `ab12a8f5ec` #2766, `870d4499cc` #2235 | `crates/actor/bundle/tests/frequency_list_spec.rs` |
| `actor/HotSwapSpec.scala` | G0e | 7 | `9dfca01566` #3348 | `crates/actor/bundle/tests/hot_swap_spec.rs` |
| `io/dns/IdGeneratorSpec.scala` | G0issue154 | 2 | `9dfca01566` #3348 | `crates/actor/bundle/tests/id_generator_spec.rs` |
| `actor/routing/ListenerSpec.scala` | G0issue113 | 1 | Same blob | `crates/actor/bundle/tests/listener_spec.rs` |
| `event/LoggingAdapterTest.java` | G0issue110 | 4 | `4d942a0ca7` #3088, `ec27d6dd8c` #2724, `00b0a99278` #2081 | `crates/actor/bundle/tests/logging_adapter_test.rs` |
| `io/dns/internal/MessageSpec.scala` | G0issue142 | 1 | `870d4499cc` #2235 | `crates/actor/bundle/tests/message_spec.rs` |
| `io/dns/NameserverAddressParserSpec.scala` | G0issue136 | 4 | Same blob | `crates/actor/bundle/tests/nameserver_address_parser_spec.rs` |
| `PekkoVersionSpec.scala` | G0issue139 | 13 | Same blob | `crates/actor/bundle/tests/fraktor_version_spec.rs` |
| `util/RecencyListSpec.scala` | G0issue124 | 1 | `ab12a8f5ec` #2766, `870d4499cc` #2235 | `crates/actor/bundle/tests/recency_list_spec.rs` |
| `actor/RelativeActorPathSpec.scala` | G0a | 4 | `fef71efd85` #3539, `8353a4f16c` #3301 | `crates/actor/bundle/tests/relative_actor_path_spec.rs` |
| `io/dns/internal/ResolvConfParserSpec.scala` | G0issue136 | 9 | Same blob | `crates/actor/bundle/tests/resolv_conf_parser_spec.rs` |
| `actor/RestartStrategySpec.scala` | G0issue117 | 5 | `870d4499cc` #2235 | `crates/actor/bundle/tests/restart_strategy_spec.rs` |
| `util/SegmentedRecencyListSpec.scala` | G0issue126 | 4 | `ab12a8f5ec` #2766, `870d4499cc` #2235 | `crates/actor/bundle/tests/segmented_recency_list_spec.rs` |
| `pattern/StatusReplyTest.java` | G0issue103 | 6 | `ec27d6dd8c` #2724, `00b0a99278` #2081 | `crates/actor/bundle/tests/status_reply_test.rs` |
| `actor/SupervisorMiscSpec.scala` | G0e | 6 | `870d4499cc` #2235 | `crates/actor/bundle/tests/supervisor_misc_spec.rs` |
| `actor/SupervisorTreeSpec.scala` | G0issue96 | 1 | Same blob | `crates/actor/bundle/tests/supervisor_tree_spec.rs` |
| `actor/Ticket669Spec.scala` | G0issue98 | 2 | `870d4499cc` #2235 | `crates/actor/bundle/tests/ticket669_spec.rs` |
| `actor/UidClashTest.scala` | G0issue115 | 1 | Same blob | `crates/actor/bundle/tests/uid_clash_test.rs` |
| `testkit/DefaultTimeoutSpec.scala` | G0b | 1 | `9dfca01566` #3348, `870d4499cc` #2235 | `crates/actor-testkit/bundle/tests/default_timeout_spec.rs` |
| `testkit/ExplicitlyTriggeredSchedulerSpec.scala` | G0issue119 | 8 | Same blob | `crates/actor-testkit/bundle/tests/explicitly_triggered_scheduler_spec.rs` |
| `testkit/ImplicitSenderSpec.scala` | G0b | 1 | `9dfca01566` #3348, `870d4499cc` #2235 | `crates/actor-testkit/bundle/tests/implicit_sender_spec.rs` |
| `testkit/PekkoSpec.scala` | G0b | 0 | `29dc5e8df3` #3048, `870d4499cc` #2235, `8254acc0e8` #2234 | `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs` |
| `testkit/TestActorsSpec.scala` | G0b | 2 | Same blob | `crates/actor-testkit/bundle/tests/test_actors_spec.rs` |
| `testkit/TestEventListenerSpec.scala` | G0d | 9 | Same blob | `crates/actor-testkit/bundle/tests/test_event_listener_spec.rs` |
| `testkit/TestProbeSpec.scala` | G0c | 16 | `870d4499cc` #2235 | `crates/actor-testkit/bundle/tests/test_probe_spec.rs` |
| `testkit/TestTimeSpec.scala` | G0issue121 | 3 | Same blob | `crates/actor-testkit/bundle/tests/test_time_spec.rs` |

- Each Rust test file header was updated to record verification against v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) and the commits above, while preserving the original v1.7.1 source line as history.
- `testkit/.../PekkoSpec.scala` is a fixture (0 cases), and `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs` has no upstream version header, so nothing was added to it. Its diff consists only of Scala 3 wildcards and `JavaConverters` replacements.
- All 39 nodes were set to `verified_against: v2.0.0` in the ledger. Combined with `UnsynchronizedByteArrayInputStreamSpec` from #168, only `ActorSystemScala213PlusSpec` remains at `v1.7.1` among `green` nodes (see Retirement and carryover below).

## Goal document citation updates (13 supplemental items)

For the 13 recorded divergences re-evaluated in the prior survey supplement, a "Verification against Pekko v2.0.0 (2026-11-25 addendum)" section was appended to each goal document below without altering the original v1.7.1 text. Line numbers were verified against v2.0.0 blobs:

`issue-108`, `issue-110`, `issue-113`, `issue-124`, `issue-126`, `issue-128`, `issue-130`, `issue-133`, `issue-136` (the JDK 8 caveat from #159 is resolved in v2.0.0; the v1.7.1 note was preserved and JDK 17, 21, and 25 in v2.0.0 were documented), `issue-142`, `issue-150`, `issue-154`, and `issue-162` (noting FSM listener auto-unregistration and `setTimer` removal as requirements for subsequent suites).

## Corrections to Batch 1 record (PR #167 final review)

- `batch-1.md`: softened the statement that exceptions overriding `toString` omit the type name to "may omit the type name".
- `batch-1.md`: corrected the negative-control failure count for removing the type name from formatting to "2 unit tests and 1 spec test" as of `dd536e3` (verified locally).

## Addendum to Batch 2 substitute verification

- In `ByteStringInputStream::skip` rustdoc, added a passing example (`skip(1)`) alongside the `compile_fail` example (`skip(-1)`) using identical imports and setup, so the doctest itself demonstrates that failure is caused solely by the negative argument. This serves as substitute verification for excluded "reject negative skip" and is not counted in the ledger (see "2 excluded cases" in `batch-2.md`).
- In the header note of `unsynchronized_byte_array_input_stream_spec.rs`, replaced "first" and "second" references (which were reversed relative to the following list, flagged as a minor note in PR #168 independent review) with explicit case names.

## Retirement and carryover of ActorSystemScala213PlusSpec

This single case, deferred in #169, is recorded in the ledger in a separate PR.

- Facts: `actor-tests/src/test/scala-2.13+/org/apache/pekko/actor/ActorSystemScala213PlusSpec.scala` does not exist in v2.0.0. Upstream #2486 added this `scala-2.13+` file on `1.x` (`3be76d1be7`) and placed the same case ("Scala's Using automatically terminates ActorSystem") in `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala` at L345-351 on `2.0` (`d5ee8a63e3`). Rust test `crates/actor/bundle/tests/actor_system_scala213_plus_spec.rs` passes 1 case.
- Ledger: the old-ID node was moved to the top-level `retired` section, preserving its v1.7.1 verification fields and adding `retired.at`, `reason`, and `successor`. The frozen snapshot `docs/baseline/pekko-v1.7.1/ledger.yaml` and the Rust regression test were left intact.
- In the successor `ActorSystemSpec`, the carried-over case was recorded under `cases.carried` (case name, retired source ID, v2.0.0 location, Rust test, verified tag `v2.0.0`, and run result). `cases` is `20/1/1`, `status` stays `unported` (the suite is not marked `green`), and top-level `verified_against` is omitted because `unported` nodes do not carry it.
- Checks: rules are defined under "Retirement and carryover" in `docs/decisions/ledger-schema-draft.md`. `ledger/tools/lineage.py` enforces the same rules across `rollup`, `check_needs`, goal completion gates, and CI `check-ledger`. Invalid carryover fails the check, blocks goal completion on the successor, and prevents capability credit. Regression tests live in `goal_complete_gate_test.py` and `ledger/tools/retired_lineage_test.py` (added to CI).
- Rollup impact: `N` drops from 1,261 to 1,260 and `green` drops from 49 to 48 (the retired node leaves the class count). Ported case count stays at 289 without double-counting.
