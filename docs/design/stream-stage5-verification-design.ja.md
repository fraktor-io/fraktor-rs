# stream 段 5 形式検証設計：順方向仕様鎖・1:1 MBT 再生計画・Lean 4 証明対象設計・GraphDSL/BidiFlow API 契約（#1891 / #1842）

[English](stream-stage5-verification-design.md) | 日本語

- 対象 Issue：#1891（親 #1842 `docs/design/stream-port-plan.md` 段 5、本変更は段 5A：順方向仕様鎖・クリーンルーム Quint 6 仕様・検証登録のみ）
- 原典固定版：Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 参照計画：`docs/design/stream-port-plan.md`、`docs/guides/lean-aeneas.md`、`docs/guides/testing-and-verification.md`

---

## 1. 順方向仕様鎖とクリーンルーム Quint 6 仕様の対応

`tools/requirements-trace/requirements_trace.py` の 1 領域 = 1 `.qnt` 規則に従い、段 5 の 42 Spec（静的 382 ケース / 台帳 360 ケース）を 6 ドメインへ漏れなく割り当てる。

| 領域（`specs/requirements/<domain>/`） | コード | クリーンルーム `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `quint-verify/*.json` | `mbt-replays/*.json`（tracking `#1891`） | 主担当 Spec 数 | 主な原典 `file:line` |
|---|---|---|---|---|---:|---|
| `graph_dsl_topology` | `GDT` | `graph_dsl_topology.qnt` | `quint-verify/graph_dsl_topology.json` | `mbt-replays/stream-graph-dsl-topology.json` | 6 | `Graph.scala:1683-1980`、`Shape.scala:83-390`、`SourceSink.scala:38-118` |
| `fanout_routing` | `FOR` | `fanout_routing.qnt` | `quint-verify/fanout_routing.json` | `mbt-replays/stream-fanout-routing.json` | 6 | `Graph.scala:603-1084`、`Flow.scala:3918-4038` |
| `fanin_merge_variants` | `FMV` | `fanin_merge_variants.qnt` | `quint-verify/fanin_merge_variants.json` | `mbt-replays/stream-fanin-merge-variants.json` | 8 | `Graph.scala:76-438,543-602,1548-1680`、`MergeLatest.scala:34-98` |
| `zip_unzip_alignment` | `ZUA` | `zip_unzip_alignment.qnt` | `quint-verify/zip_unzip_alignment.json` | `mbt-replays/stream-zip-unzip-alignment.json` | 12 | `Graph.scala:1086-1362`、`Flow.scala:3222-3395`、`ZipWithIndex.scala:24-67` |
| `concat_interleave_orelse` | `CIO` | `concat_interleave_orelse.qnt` | `quint-verify/concat_interleave_orelse.json` | `mbt-replays/stream-concat-interleave-orelse.json` | 7 | `Graph.scala:440-542,1364-1546`、`impl/*Concat.scala`、`Flow.scala:3414-3915` |
| `bidi_coupled_flow` | `BCF` | `bidi_coupled_flow.qnt` | `quint-verify/bidi_coupled_flow.json` | `mbt-replays/stream-bidi-coupled-flow.json` | 3 | `BidiFlow.scala:23-325`、`CoupledTerminationFlow.scala:21-51`、`Flow.scala:247-330` |

### 1.1 原典 `pending`（6 件）と他段依存 GAP の管理

- 原典 `pending`（`#1891` で追跡）：`GraphDSLCompileSpec:138`（`GAP-GDT-001`）、`FlowMergeSpec:87,:92`・`GraphMergeSpec:173,:178`（`GAP-FMV-001`）、`FlowInterleaveSpec:230`（`GAP-CIO-001`）。
- 段 6（`#1893` 時間・非同期）依存：`FlowConcatSpec:156,:373,:376,:386`・`GraphConcatSpec:150`（`GAP-CIO-002`）、`GraphMergePrioritizedSpec:162`・`GraphMergePrioritizedNSpec:145`（`GAP-FMV-002`）、`GraphZipLatestWithSpec:59,:94`（`GAP-ZUA-001`）。
- 段 7（`#1895` 子ストリーム）依存：`GraphZipLatestSpec:281`（`GAP-ZUA-002`）。
- 段 8（`#1896` 制御）依存：`FlowConcatSpec:29,:531`（`GAP-CIO-003`）、`GraphUnzipWithSpec:225,:236,:237`（`GAP-ZUA-003`）。
- JVM 固有（`#1842` 設計 §3.2 オーナー伺い対象）：`FlowConcatSpec:287,:292,:305,:319`（`fromJavaStream`、`GAP-CIO-004`）。

---

## 2. 段 5B〜5F 向け 1:1 Rust MBT 再生設計

段 5B〜5F の各実装 PR では、対応する `.qnt` の正の証人・負の対照を `crates/fraktor-stream-kernel/tests/<domain>_mbt_test.rs` で再生し、`mbt-replays/stream-*.json` の `selection_tracking_issue: 1891` を外す。

| ドメイン | 実装 PR | Rust MBT テストファイル / 関数 | 正の証人 `run` | 負の対照 `run`（ミュータント） |
|---|---|---|---|---|
| `graph_dsl_topology` | 段 5B | `graph_dsl_topology_mbt_test.rs::graph_dsl_topology_runs_replay` | `wireAndBuildPartialGraphTest`, `autoAllocAndExhaustionRejectsTest`, `duplicateWireAndPortOpsAttrRejectTest`, `sourceSinkWarnThenSubscribeTest`, `sourceSinkCancelTimeoutTest` | `bugAllowUnwiredInternalPortTest`, `bugDoubleWireAcceptedTest`, `bugAutoAllocReusesWiredPortTest`, `bugSourceSinkTimeoutAfterSubscribeTest` |
| `bidi_coupled_flow` | 段 5B | `bidi_coupled_flow_mbt_test.rs::bidi_coupled_flow_runs_replay` | `uncoupledBidiIndependentChannelsTest`, `coupledCompletePropagatesTest`, `coupledFailPropagatesTest`, `coupledCancelCompletesOppositeOutputTest`, `uncoupledFailAndCancelIndependentTest` | `bugUncoupledKillsOtherChannelTest`, `bugCoupledLeavesOtherChannelOpenOnCompleteTest`, `bugCoupledSwallowsCancelTest` |
| `fanout_routing` | 段 5C | `fanout_routing_mbt_test.rs::fanout_routing_runs_replay` | `broadcastSyncPullPushTest`, `broadcastNonEagerCancelContinuesTest`, `balanceWaitForAllReleasesOnCancelTest`, `partitionOobFailsStageTest`, `wireTapIgnoresTapCancelTest` | `bugBroadcastPullsWithOneMissingTest`, `bugBroadcastIgnoresEagerCancelTest`, `bugBalanceDropsWaitForAllTest`, `bugWireTapCancelsMainTest` |
| `fanin_merge_variants` | 段 5D | `fanin_merge_variants_mbt_test.rs::fanin_merge_variants_runs_replay` | `mergeEagerCompleteTest`, `mergeNormalBothFinishTest`, `mergePreferredSelectsPrimaryTest`, `mergePrioritizedSelectsAvailableTest`, `mergeLatestEmitsEachUpdateAfterAllReadyTest`, `mergeSequenceOrdersAndFailsOnAnomalyTest`, `mergeSortedComparesAndPassesThroughTest` | `bugMergePreferredPicksSecondaryTest`, `bugMergePrioritizedPicksUnavailableTest`, `bugMergeLatestEmitsPartialTest`, `bugMergeSeqIgnoresRegressionTest` |
| `zip_unzip_alignment` | 段 5E | `zip_unzip_alignment_mbt_test.rs::zip_unzip_alignment_runs_replay` | `zipSyncPairAndCompleteTest`, `zipAllNormalPairThenPadAndCompleteTest`, `zipLatestNonEagerAndEagerCloseTest`, `unzipContinuesAfterOneCancelAndCancelsOnBothTest`, `unzipBothOutputsPullSyncTest` | `bugZipEmitsSingleInputTest`, `bugZipAllCompletesOnFirstCloseTest`, `bugZipLatestEmitsBeforeBothReadyTest`, `bugUnzipPullsWithOneMissingTest` |
| `concat_interleave_orelse` | 段 5F | `concat_interleave_orelse_mbt_test.rs::concat_interleave_orelse_runs_replay` | `concatSequentialSwitchTest`, `concatAndInterleaveUpstreamFailTest`, `interleaveSegmentSwitchAndFinishTest`, `interleaveUpstreamFailTest`, `orElsePrimaryCancelsSecondaryTest`, `orElseEmptyPrimarySwitchesToSecondaryTest`, `orElsePrimaryFailFailsStageTest` | `bugConcatPullsSecondEarlyTest`, `bugInterleaveForgetsCounterResetTest`, `bugOrElseKeepsSecondaryOpenTest`, `bugOrElseFallsBackOnErrorTest` |

---

## 3. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）設計（5 モジュール・20 定理）

`docs/guides/lean-aeneas.md` に従い、全定理は Quint Verify 通過済み `.qnt` の不変条件・action から翻訳し、`sorry 0`・`omega` 不使用（`scalar_tac`/`agrind`）・`-loops-to-rec` で証明する。

| モジュール（`crates/fraktor-stream-kernel-domain/src/`） | 実装 PR | 主な純粋型・判定 | Lean 4 定理候補（計 20 定理） |
|---|---|---|---|
| `topology/` | 段 5B | `PortWiringState`, `CoupledTerminationRule` | `wire_edge_rejects_already_wired`, `next_free_in_returns_unwired_index`, `is_closed_rejects_unexposed_unwired`, `coupled_complete_always_propagates` |
| `fanout/` | 段 5C | `BroadcastCancelPolicy`, `BroadcastDemandState`, `BalanceWaitState`, `PartitionIndexCheck` | `broadcast_eager_cancel_respects_non_eager_mask`, `broadcast_last_downstream_always_cancels`, `broadcast_pulls_upstream_iff_pending_zero`, `partition_validate_accepts_iff_in_range` |
| `fanin/` | 段 5D | `MergePreferredSelector`, `PriorityWheel`, `MergeSequenceRule` | `merge_preferred_always_picks_preferred`, `priority_wheel_picks_only_available`, `merge_sequence_regression_detected`, `merge_sequence_deadlock_condition` |
| `alignment/` | 段 5E | `ZipAlignmentState`, `ZipLatestReadyState`, `UnzipDemandState` | `zip_all_available_requires_every_bit`, `zip_completes_when_any_closed_and_unavail`, `zip_latest_never_emits_before_all_seen`, `unzip_pulls_only_when_all_outputs_pulled` |
| `sequencing/` | 段 5F | `InterleaveCursor`, `ConcatCursor`, `OrElseState` | `interleave_rejects_zero_ports_or_segment`, `interleave_counter_always_below_segment_size`, `orelse_first_primary_push_cancels_secondary`, `orelse_empty_primary_switches_iff_secondary_open` |

### 3.1 `Lean 対象外` の分類（厳格 4 類）

- **① 内部可変性・並行・時間・スケジューラ**: `MergePrioritized` の擬似乱数生成器状態（`SplittableRandom` 相当）、`SourceSink` の `SubSourceOutlet` + `StreamSubscriptionTimeout` タイマー駆動。
- **③ 動的ディスパッチ・ユーザー閉包・型消去**: `Partition` の `partitioner`、`ZipWith*`/`UnzipWith*` の `zipper`/`unzipper`、`MergeSequence` の `extractSequence`、`MergeSorted` の `Ord` 比較、`GraphDSL.Builder` の型消去 `TraversalBuilder` 配線、ジェネリック要素格納（`VecDeque<T>`/`BinaryHeap`）。
- **④ モデル終端 stutter / 薄い委譲**: 各 `.qnt` の `idle` および `BidiFlow` のポート組み替え配線。

---

## 4. Rust `GraphDSL` / `BidiFlow` / `Shape` / 逆向き配線 API 契約（段 5B〜5F）

- **`no_std` + `alloc`・ゼロ互換シム・ゼロ `parking_lot`・ゼロ `syn-check: allow`**：段 5 の全ステージは島内単一スレッド実行であり、ロックを一切要しない。1 型 1 ファイル・`module-wiring`・`cfg-std-forbid` を構造で満たす。
- **コピー可能な型付きポートハンドル**：`Inlet<T>` / `Outlet<T>` は `PortId(u32)` + `PhantomData` を持つ軽量 `Copy` ハンドル（`T: Copy` 不要）とし、配線と戻り値 `Shape` の所有権衝突を防ぐ。
- **順方向・逆向き配線の 2 層 API**：コアメソッド API（`b.from(out).via(flow).to(inlet)`・`b.to(inlet).from_flow(flow).from(out)`）を正本とし、薄い構文糖衣マクロ `graph_wire!(b, a ~> c)` / `graph_wire!(b, c <~ a)` を提供する。
- **可変長タプル（`ZipWith*` / `ZipLatestWith*` / `UnzipWith*`）**：共通の型消去エンジン 1 本の上で、固定アリティ（2〜8、必要時 22 まで拡張可）の薄ラッパーと任意 N 入力同型版（`ZipN` / `ZipWithN` / `MergePrioritizedN`）の 2 層を提供する。

---

## 5. 段階 PR 分割計画（段 5A → 5B → 5C/5D/5E 並列 → 5F）

1. **段 5A（本変更）**: 6 ドメイン仕様鎖 + 6 クリーンルーム `.qnt` + `quint-verify/*.json` + `mbt-replays/stream-*.json`（`selection_tracking_issue: 1891`）+ 本設計書。製品コードなし。
2. **段 5B**: `GDT` + `BCF`（9 Spec・Lean 4 定理・MBT 2 本）。`GraphDsl` / `Shape` / `BidiFlow` / `CoupledTerminationBidi` 基盤を着地。
3. **段 5C / 5D / 5E（3 並列実装可）**:
   - **段 5C**: `FOR`（6 Spec・Lean 4 定理・MBT 1 本）— `Broadcast`/`Balance`/`Partition`/`WireTap`/`alsoTo`。
   - **段 5D**: `FMV`（8 Spec・Lean 4 定理・MBT 1 本）— `Merge` 系 7 種。
   - **段 5E**: `ZUA`（12 Spec・Lean 4 定理・MBT 1 本）— `Zip*`/`ZipAll`/`ZipLatest*`/`ZipWithIndex`/`Unzip*`。
4. **段 5F**: `CIO`（7 Spec・Lean 4 定理・MBT 1 本）— `Concat`（v2.0.0 `*Concat` 含む）・`Interleave`・`OrElse`・`GraphOpsIntegrationSpec` 最終緑化・全 6 件の `selection_tracking_issue` 解除。
