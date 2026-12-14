# stream 段 6 検証設計書：順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1893）

[English](stream-stage6-verification-design.md) | 日本語

- **対象 Issue**: `#1893`（親: `#1842`、`docs/design/stream-port-plan.md` 段 6）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 6A（順方向仕様鎖 6 ドメイン・クリーンルーム Quint 6 仕様・`quint-verify/*.json`・`mbt-replays/stream-*.json`）から段 6B〜6G（実装＋Lean 4＋MBT＋Pekko Spec 移植）への引き継ぎ契約。

---

## 1. 6 ドメイン分割と 34 Spec（100% 割当）

| # | ドメイン名 | `domain_code` | `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `mbt-replays/` | 主担当 Spec 数 | 静的ケース数 |
|---:|---|---|---|---:|---:|---|
| 1 | `async_callback_map` | `SAM` | `async_callback_map.qnt` | `stream-async-callback-map.json` | 7 | 132 |
| 2 | `lazy_future_unfold` | `SLF` | `lazy_future_unfold.qnt` | `stream-lazy-future-unfold.json` | 10 | 162 |
| 3 | `stream_timers_timeout` | `STT` | `stream_timers_timeout.qnt` | `stream-timers-timeout.json` | 9 | 108 |
| 4 | `throttle_token_bucket` | `STH` | `throttle_token_bucket.qnt` | `stream-throttle-token-bucket.json` | 2 | 38 |
| 5 | `restart_retry_backoff` | `SRR` | `restart_retry_backoff.qnt` | `stream-restart-retry-backoff.json` | 2 | 63 |
| 6 | `with_context_propagation` | `SWC` | `with_context_propagation.qnt` | `stream-with-context-propagation.json` | 4 | 40 |
| — | **合計** | — | **6 `.qnt` ファイル** | **6 件（`selection_tracking_issue: 1893`）** | **34** | **543** |

- 全 34 Spec の `ledger/nodes.yaml` 状態は `unported`（`test_cases_approx` 合計 477、`#1846` で 4 ファイルの数え直し対象）。
- 原典側 `pending`/`ignore` は `TimeoutsSpec.scala:476`（`pendingUntilFixed`、`GAP-STT-002`）の 1 件のみ。
- 他段・他 issue 依存 GAP: 段 5 `#1891`（`GraphDSL`/`Broadcast`/`Unzip`/`Zip`）、段 7 `#1895`（`groupBy`）、段 8 `#1896`（`KillSwitch`）、段 9 `#1898`（`log`/`EventFilter`）、actor 側 `#1748`（`RetrySupport::calculate_delay`）・`#1226`（`Scheduler` port 統一）。

---

## 2. 既存 `fraktor-actor-kernel` 資産の再利用と重複排除

1. **`TokenBucket<C: Clock>` の直接再利用**: `crates/fraktor-actor-kernel/src/kernel/timing/token_bucket/token_bucket_value.rs` に実装・MBT・Lean 証明済みの `TokenBucket` が存在する。`fraktor-stream-kernel` の `Throttle` はこれを直接再利用し、stream 側へ二重実装しない。`fraktor-stream-kernel-domain::throttle` はストリーム固有の `ThrottleConfig` 検証（`cost > 0`, `per > 0`, `per >= cost`, `AutomaticMaximumBurst`, `Enforcing` 制約）と `Shaping`/`Enforcing` 判定に特化する。
2. **`Clock`・`Scheduler` の統一**: `fraktor_actor_port::Clock` と `fraktor_actor_kernel::Scheduler` を `Materializer` 経由で注入し、`no_std + alloc` と決定論的 `ManualScheduler` テストを両立する（`fraktor-stream-kernel` 内に `#[cfg(feature = "std")]`・`parking_lot`・`syn-check: allow` を一切置かない）。
3. **`RestartWindow` vs `RestartHistory`**: `RestartWithBackoffLogic.maxRestartsReached()`（`RestartFlow.scala:305-328`）は `onTimer` 時に `resetDeadline = maxRestartsWithin.fromNow` を更新して超過時にリセットするアルゴリズムであり、`fraktor-actor-kernel-domain::supervision::RestartHistory`（`ChildRestartStats`）と意味論が異なるため、独立型 `RestartWindow` として実装・証明する。

---

## 3. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）引き継ぎ対象（5 モジュール・20 定理）

| モジュール | 翻訳元 `.qnt` | 実装段 | 定理数 | 主な定理対象 |
|---|---|---|---:|---|
| `async_slots` | `async_callback_map.qnt` | 段 6B | 4 | `parallelism >= 1`・`in_flight <= capacity`・順序先頭未完了不放出・decider 1 回キャッシュ |
| `timer_gen` | `stream_timers_timeout.qnt` | 段 6B/6C | 5 | キャンセル/旧世代不発火・空グループ不放出・閾値フラッシュ・`DelayOverflowStrategy::Fail` 境界 |
| `throttle` | `throttle_token_bucket.qnt` | 段 6D | 4 | レート検証・`AutomaticMaximumBurst >= 1`・`Enforcing` 超過失敗・タイマー稼働中の上流完了保持 |
| `restart_backoff` | `restart_retry_backoff.qnt` | 段 6F | 4 | 期限超過リセット・無制限上限・終了中/上限到達時非再起動・`retry_no <= max_retries` |
| `lazy_resource` | `lazy_future_unfold.qnt` | 段 6E | 3 | 未トリガキャンセル→`NeverMaterialized`・非同期読取中の `close` 抑止・`close` 冪等性 |

- **厳格 4 類による `Lean 対象外`**: `ConcurrentAsyncCallback` ロック/並行配送（①④）、`Future` ポーリング・`TaskSpawner`（③④）、`Scheduler` 実時間発火（④）、`RetrySupport::calculate_delay` 乱数ジッタ（④）、`SubSinkInlet`/`SubSourceOutlet` 動的生成（④）、ジェネリック要素格納とユーザー閉包（③）。

---

## 4. 段階 PR 引き継ぎ順（段 6A → 段 6B〜6G）

各実装 PR（段 6B〜6G）では、`docs/design/stream-port-plan.md` §4.6 の規約に従い、**その PR で追加した MBT 再生が CI に選ばれるようになった同じ PR 内で対応する `mbt-replays/stream-*.json` の `selection_tracking_issue` を外す**。

1. **段 6A（本設計の対象）**: 6 ドメイン仕様鎖（`specs/requirements/<domain>/` × 5）・6 `.qnt`・6 `quint-verify/*.json`・6 `mbt-replays/stream-*.json`（`selection_tracking_issue: 1893`）。製品コードなし。
2. **段 6B**: `AsyncCallback` + `Future` 橋渡し + `TimerGraphStageLogic` 基盤 + `SAM`（7 Spec）+ `GraphStageTimersSpec`（1 Spec）、`domain::async_slots` + `domain::timer_gen`（6 定理）、`SAM` MBT 再生＋負の対照、および `mbt-replays/stream-async-callback-map.json` の `selection_tracking_issue` 解除。
3. **段 6C（並列可）**: `STT` 残 8 Spec、`domain::timer_gen` 拡張（3 定理）、`STT` MBT 再生＋負の対照、および `mbt-replays/stream-timers-timeout.json` の `selection_tracking_issue` 解除。
4. **段 6D（並列可）**: `STH`（`FlowThrottleSpec`）、`domain::throttle`（4 定理）、既存 `TokenBucket` 再利用、`STH` MBT 再生＋負の対照、および `mbt-replays/stream-throttle-token-bucket.json` の `selection_tracking_issue` 解除。
5. **段 6E（並列可）**: `SLF`（10 Spec）、`domain::lazy_resource`（3 定理）、`SLF` MBT 再生＋負の対照、および `mbt-replays/stream-lazy-future-unfold.json` の `selection_tracking_issue` 解除。
6. **段 6F（並列可、`#1748` 依存）**: `SRR`（2 Spec）、`domain::restart_backoff`（4 定理）、`SRR` MBT 再生＋負の対照、および `mbt-replays/stream-restart-retry-backoff.json` の `selection_tracking_issue` 解除。
7. **段 6G**: `SWC`（4 Spec）+ `FlowWithContextThrottleSpec`、`SWC` MBT 再生＋負の対照、`mbt-replays/stream-with-context-propagation.json` の `selection_tracking_issue` 解除、および残存 `selection_tracking_issue` ゼロと `#1893` 完了の最終確認。

---

## 5. 段 6A 検証実測記録（Apalache 48s 上限・負の対照ミュータント）

全 6 仕様について `heavy-queue run --kind apalache` で `quint verify --max-steps=6 --invariant=invariant` および `--step=mutantStep` を実測した（Apalache 0.56.1）。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache ミュータント (`--step=mutantStep`) | 破綻不変条件・反例ステップ |
|---|---:|---:|---:|---|
| `async_callback_map.qnt` | 10 passing | `[ok]` 3.89s（壁時計 4.35s） | `[violation]` 3.82s（壁時計 4.32s） | `bugExceedParallelism` → State 3 で `inFlightLeqParallelism` 破綻 |
| `lazy_future_unfold.qnt` | 7 passing | `[ok]` 3.21s（壁時計 3.55s） | `[violation]` 3.15s（壁時計 3.47s） | `bugEagerCreateInLazySource` → State 1 で `factoryNeverCalledBeforeTrigger` 破綻 |
| `stream_timers_timeout.qnt` | 7 passing | `[ok]` 3.31s（壁時計 3.65s） | `[violation]` 3.34s（壁時計 3.68s） | `bugAcceptStaleTimerGen` → State 3 で `staleOrCancelledGenNeverFires` 破綻 |
| `throttle_token_bucket.qnt` | 6 passing | `[ok]` 3.23s（壁時計 3.56s） | `[violation]` 3.25s（壁時計 3.59s） | `bugEnforcingDelaysInsteadOfFail` → State 4 で `enforcingFailsOnDeficit` 破綻 |
| `restart_retry_backoff.qnt` | 6 passing | `[ok]` 3.35s（壁時計 3.72s） | `[violation]` 3.33s（壁時計 3.68s） | `bugRestartAfterMaxReached` → State 4 で `restartCountNeverExceedsMax` 破綻 |
| `with_context_propagation.qnt` | 6 passing | `[ok]` 3.10s（壁時計 3.45s） | `[violation]` 3.07s（壁時計 3.37s） | `bugSwapCtxBetweenElements` → State 1 で `ctxPreservedAcrossMapAndFilter` 破綻 |
