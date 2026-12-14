# Stream 段 4 検証設計・引き継ぎ契約（#1889・#1842）

[English](stream-stage4-verification-design.md) | 日本語

- **対象 Issue**: `#1889`（親: `#1842`、`docs/design/stream-port-plan.md` 段 4）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **本 PR（段 4A）の範囲**: 順方向仕様鎖 6 ドメイン（`specs/requirements/{supervision_recovery,cancellation_lifecycle,rate_buffer_ops,window_limit_ops,linear_transform_fold,basic_sources_sinks}/`）、クリーンルーム Quint 6 仕様（`crates/fraktor-stream-kernel/specs/*.qnt`）、`quint-verify/*.json`（6 件）、`mbt-replays/stream-*.json`（6 件、`selection_tracking_issue: 1889`）。製品コードは含まない。

---

## 1. 6 ドメイン順方向仕様鎖と 57 Spec 割当

| # | ドメイン (`domain_code`) | `.qnt` | 割当 Spec 数 | スナップショット抽出ケース数（結べた / 穴） | 主な GAP 追跡 issue |
|---:|---|---|---:|---|---|
| 1 | `supervision_recovery` (`SSR`) | `supervision_recovery.qnt` | 7 | 71（60 / 11） | `#1893`（`Source.future`）、`#1889`（`Source.fromJavaStream` JVM 固有） |
| 2 | `cancellation_lifecycle` (`SCL`) | `cancellation_lifecycle.qnt` | 4 | 17（17 / 0） | `#1896`（`CancellationStrategySpec:145` `SharedKillSwitch`） |
| 3 | `rate_buffer_ops` (`SRB`) | `rate_buffer_ops.qnt` | 6 | 64（64 / 0） | — |
| 4 | `window_limit_ops` (`SWL`) | `window_limit_ops.qnt` | 12 | 65（65 / 0） | — |
| 5 | `linear_transform_fold` (`SLT`) | `linear_transform_fold.qnt` | 15 | 141（139 / 2） | `#1893`（`FlowCompileSpec:32`）、`#1895`（`FlowSpec:296` `splitWhen`/`groupBy`） |
| 6 | `basic_sources_sinks` (`SBS`) | `basic_sources_sinks.qnt` | 13 | 174（140 / 34） | `#1896`（`Source.queue`）、`#1893`（`Source.future`）、`#1891`（`Source.combine`/`ZipN`） |
| — | **合計** | **6 仕様** | **57** | **532（485 / 47）** | 全 57 Spec を `ledger.nodes` へ 100% 割当済み |

> *(注: `CancellationStrategySpec.scala` の 11 ケースはヘルパ生成型のため `trace_snapshot.py` 静的抽出では 0 扱い。台帳 `ledger/nodes.yaml` 合計は 542 ケース、`stream_inventory.py` 静的計は 543 ケース。)*

---

## 2. クリーンルーム Quint 6 仕様の Apalache 実測結果と負の対照

すべて `max_steps = 6`・`timeout_sec = 48`（`full_max_steps = 8`・`full_timeout_sec = 90`）で登録し、`quint typecheck`・`quint test`・Apalache 本検査・Apalache ミュータント検査を実測済み。

| `.qnt` | `quint test` | Apalache 本検査（`max_steps = 6`） | Apalache 負の対照ミュータント |
|---|---|---|---|
| `supervision_recovery.qnt` | 11 passing | `[ok]` 4,104ms（4s） | `+bugRecoverWithExceedsBudget` → `[violation]` 3,394ms |
| `cancellation_lifecycle.qnt` | 8 passing | `[ok]` 3,255ms（4s） | `+bugPropagateFailureCompletesOnError` → `[violation]` 3,292ms |
| `rate_buffer_ops.qnt` | 8 passing | `[ok]` 3,592ms（5s） | `+bugBackpressurePullsWhenFull` → `[violation]` 3,690ms |
| `window_limit_ops.qnt` | 13 passing | `[ok]` 3,689ms（4s） | `+bugLimitAllowsExceedingMax` → `[violation]` 3,690ms |
| `linear_transform_fold.qnt` | 13 passing | `[ok]` 3,276ms（4s） | `+bugReduceCompletesEmpty` → `[violation]` 3,574ms |
| `basic_sources_sinks.qnt` | 15 passing | `[ok]` 3,242ms（4s） | `+bugHeadCompletesOnEmpty` → `[violation]` 3,627ms |

---

## 3. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）18 定理の引き継ぎ契約

Stage 1 実装済み（`CancellationStrategyKind::resolve` と `tools/lean/StreamDomain/Proofs.lean:20-22` の 3 定理、`SupervisionDirective`）と重複させず、段 4B〜4D で以下の 4 モジュール・18 定理を `fraktor-stream-kernel-domain`（`no_std`・外部依存ゼロ）へ追加する。

1. **`supervision` 拡張（段 4B・6 定理）**: `SupervisionDirective::decide_transition`（`Stop`/`Resume`/`Restart` 3 定理）、`RecoverWithBudget`（無制限・上限到達 2 定理）、`CancelCauseKind::is_normal_cancellation`（1 定理）。
2. **`buffering`（段 4C・5 定理）**: `BufferOverflowPolicy::decide`（`Fail`・`Backpressure`・`Drop*` 3 定理）、`BatchBudget`（`DeferToPending`・`flush_and_reseed` 2 定理）。
3. **`windowing`（段 4D・4 定理）**: `GroupedWeightedBudget`（非正拒否・閾値フラッシュ 2 定理）、`SlidingWindowRule::should_flush_on_complete`（1 定理）、`LimitBudget::consume`（1 定理）。
4. **`slicing`（段 4D・3 定理）**: `TakeCounter`（0 即完了・最終要素完了 2 定理）、`TakeLastWindow::record_push`（容量上限不変 1 定理）。

**Lean 対象外（厳格 4 類）**: ユーザー閉包・`Decider`・`PartialFunction`・ジェネリック要素格納（③動的ディスパッチ/汎用要素移動）、`ExecutionHost::catch`・`AfterDelay` タイマー・`RecoverWith` `SubSinkInlet`・`MaybeSource` 外部 `Promise`（①内部可変性/④並行・時間・actor 寿命）。これらは対応する `.qnt` + MBT 再生 + 原典 Spec で検証する。

---

## 4. `std` パニック/Decider vs `no_std` + `try_*` `Result` 拡張（設計 §2.3）

- 既定 API（`map`/`filter`/`fold`/`scan`/`stateful_map` 等）は Pekko v2.0.0 互換シグネチャを維持し、`std` では `fraktor_actor_port::execution_host().catch`（`crates/fraktor-actor-port/src/host.rs:51`）経由で panic を捕捉して `decider` へ渡す（`FlowSupervisionSpec` で実証）。
- `try_map`・`try_filter`・`try_fold`・`try_scan` 等の `Result` 拡張 API は `std`/`no_std` 共通で `Err(e)` を同一の `decider` 経路へ流し、内部実装は単一ステージ型で共有する（後方互換シム 0、`cfg(feature = "std")` 0、`parking_lot` 0、`syn-check: allow` 0）。
- `no_std` 既定 API の panic の扱い（案 N1 / N2）はオーナー未承認のため、`docs/pekko-differences.md` は触らない。

---

## 5. 段 4A → 4B〜4F 実装 PR 計画

| PR | 対象ドメイン | Spec 数 | Lean 4 定理 | MBT 再生（`selection_tracking_issue: 1889` 解除） |
|---|---|---:|---:|---|
| **段 4A（本 PR）** | 全 6 ドメイン（仕様鎖・Quint・登録のみ） | 0 *(割当 57)* | 0 *(計画確定)* | 6 件登録（tracking `#1889`） |
| **段 4B** | `SSR` + `SCL` | 11 | 6 | `stream-supervision-recovery`・`stream-cancellation-lifecycle` |
| **段 4C** | `SRB` | 6 | 5 | `stream-rate-buffer-ops`（4D/4E と並列可能） |
| **段 4D** | `SWL` | 12 | 7 | `stream-window-limit-ops`（4C/4E と並列可能） |
| **段 4E** | `SLT` | 15 | 0 *(再利用)* | `stream-linear-transform-fold`（4C/4D と並列可能） |
| **段 4F** | `SBS` | 13 | *(4D 完了)* | `stream-basic-sources-sinks`（段 4 統合完了） |
