# stream 段 8 検証設計書：流れの制御の順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1896）

[English](./stream-stage8-verification-design.md) | 日本語

- **対象 Issue**: `#1896`（親: `#1842`、`docs/design/stream-port-plan.md` 段 8）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 8A（順方向仕様鎖 6 ドメイン、クリーンルーム Quint 6 仕様、`quint-verify/*.json`、`mbt-replays/stream-*.json`）から、段 8B 以降（実装、Lean 4、MBT 再生、Pekko Spec 移植）への引き継ぎ契約。
- **Lean 対象外（段 8A）**: 厳格 4 類 ③。段 8A は仕様、設計文書、Quint 定義、登録 JSON だけで、Rust の純粋判定コードを含まない。Lean 4 の証明は段 8B 以降の実装 PR で、純粋判定を `fraktor-stream-kernel-domain` に切り出すときに同じ PR へ入れる（§4）。

---

## 1. 6 ドメイン分割と 8 Spec・160 ケース（穴 0）

`requirements_trace.py` の「1 領域 = 1 `.qnt`」の規則に従い、段 8 の 8 Spec を状態機械ごとに 6 領域へ割り当てた。HubSpec には 3 種類のハブで同じ名前のケース（`work in the happy case` など）があり、ケースは（ノード、名前）で結ぶので 1 領域にまとめた。

| # | 領域（`specs/requirements/<domain>/`） | `domain_code` | `.qnt`（`crates/fraktor-stream-kernel/specs/`） | 受け持つ Spec | 静的ケース数 | 主な原典 `file:line` |
|---:|---|---|---|---|---:|---|
| 1 | `kill_switch` | `SKS` | `kill_switch.qnt` | `FlowKillSwitchSpec` | 18 | `KillSwitch.scala:65-81,167-198,216-233,257-321` |
| 2 | `hub` | `SHB` | `hub.qnt` | `HubSpec` | 55 | `scaladsl/Hub.scala:227-430,576-992,1296-1480` |
| 3 | `bounded_queue` | `SBQ` | `bounded_queue.qnt` | `BoundedSourceQueueSpec`、`QueueSourceSpec` | 12 + 30 | `impl/BoundedSourceQueue.scala:29-183`、`impl/QueueSource.scala:42-237` |
| 4 | `sink_queue` | `SSQ` | `sink_queue.qnt` | `QueueSinkSpec` | 16 | `impl/Sinks.scala:288-383` |
| 5 | `monitor_watch_termination` | `SMW` | `monitor_watch_termination.qnt` | `FlowMonitorSpec`、`FlowWatchTerminationSpec` | 7 + 6 | `impl/fusing/GraphStages.scala:134-242`、`FlowMonitor.scala:25-77` |
| 6 | `switch_map` | `SSM` | `switch_map.qnt` | `FlowSwitchSpec` | 16 | `impl/fusing/Switch.scala:40-135` |
| — | **合計** | — | **6 `.qnt`** | **8 Spec** | **160** | — |

- `requirements_trace.py check --all` は 0 件である。6 領域で原典のケースは 160 件、結べた 160 件、外した 0 件、ほかの領域 0 件、穴 0 件。
- 全ケースは `GAP-<CODE>-001`（`unported-stage8`、`#1896`）を併記する。Rust の実装と Spec の移植は段 8B 以降で行う。
- 他段への依存と保留:
  - `GAP-SSM-002`（`#1895`）: `bubble up substream materialization exception` と `propagate attributes to inner streams` は、段 7 の SubFlow 基盤（`SubSinkInlet`、`subFusingMaterializer`）に依存する。
  - `GAP-SBQ-003`（`#1896`）: `bounded_queue.qnt` の QueueSource は maxBuffer 1 と Backpressure・Fail だけを写す。maxBuffer 0 の分岐（`QueueSource.scala:135-175`）と DropHead・DropTail・DropBuffer（`:85-106`）を使う 11 ケースは、近いシナリオに結んだうえでこの GAP を付けた。段 8C で `.qnt` を広げてから GAP を外す。
  - `GAP-SBQ-002`・`GAP-SSQ-002`（`#1896`）: `materialize to a queue which is seamlessly translatable between scala and java DSL` は Java の DSL の扱い（`stream-port-plan.md` §3.2、オーナーへの伺い）が決まるまで保留する。除外の決定はしていない。
- 台帳 `ledger/nodes.yaml` の `QueueSourceSpec` の `test_cases_approx` は 31 で、静的な数は 30 である。台帳は段 8A の範囲外なので、数え直しは `#1846` に任せる。

### 1.1 作業指示と実配置の違い

作業指示は `specs/requirements/stream_stage8*/` と `ledger/quint-verify/` を挙げていた。リポジトリの実配置（段 4A〜6A と検証機の規則）は、`.qnt` の名前と同じ `specs/requirements/<domain>/`、リポジトリ直下の `quint-verify/`、`mbt-replays/` である。実配置に合わせた。`.qnt` の名前は Issue `#1896` が挙げる `kill_switch.qnt`・`hub.qnt`・`bounded_queue.qnt` をそのまま使った。

---

## 2. クリーンルーム Quint の構成と Rust 固有の異常遷移 3 観点

6 仕様は原典のコードと試験だけを読んで書いた。どの仕様も状態を 1 つのレコード `st` に持ち、`init`・`step`・`invariant`・正の証人 run・負の対照 run・`mutantStep` をそろえる。

2026-12-10 にオーナーが承認した 3 観点（① `pop` 後〜完了前の in-flight・deferred、② キュー投入後の未実行 `Drop`、③ コールバック内の再入）は、各仕様の状態遷移・不変条件・負の対照に次のとおり入れた。

| 仕様 | ① in-flight・deferred | ② 未実行のまま `Drop` | ③ コールバック内の再入 |
|---|---|---|---|
| `kill_switch` | `pend0`・`pend1`（ロックの中で取り出し、ロックの外で届ける前の知らせ）。不変条件 `signaledRunningFlowIsNotified`、負の対照 `bugSnapshotMissesListener`・`bugLateMaterializeRuns` | `finishNormally*` が残った知らせを捨てる。`terminalTransitionAtMostOnce`、負の対照 `bugDeliverToStoppedFlow` | `inCallback` の中の `ignoredSignal`。`noCallbackUnderLock`・`signalFirstWins`、負の対照 `bugDeliverUnderLock` |
| `hub` | MergeHub の `Register` が処理待ち（`mp*==1`）、BroadcastHub の登録待ち（`bc*==1`） | `mergeConsumerCancel` が登録待ちを含めて取り消す（`mergeStopCancelsProducers`）、ハブが閉じると登録待ちへ知らせる（`broadcastClosedNotifiesConsumers`）、PartitionHub の失敗は登録中の消費者へ届き、原典が「飛ばす場合がある」とする読み残しはモデルでは飛ばす側を写してキューを捨て（`partitionClosedNotifiesConsumers`）、正常完了ではキューを残して消費者が読み切ってから完了する（`partitionElementsAccounted`）。負の対照 `bugStopLeavesQueuedRegister`・`bugCloseSkipsPendingRegistration`・`bugPartitionCloseSkipsConsumer`・`bugPartitionFinishDropsBuffered` | `Initialize` をロックの外で呼ぶ（`broadcastNoCallbackUnderLock`）。負の対照 `bugInitializeUnderLock` |
| `bounded_queue` | `NeedsActivation` を解いて予約した callback（`bActivation`）、QueueSource の未処理の offer（`qInbox`）。`boundedNoLostWakeup`、負の対照 `bugOfferKeepsNeedsActivation` | 失敗・取り消しで捨てる要素（`boundedStopClearsQueue`・`boundedDiscardOnlyOnFailure`）、止まったときの未処理の offer の解決（`queueStopResolvesInbox`）。負の対照 `bugStopKeepsQueue`・`bugStopLeavesInbox` | 結果の callback の中の offer（`queueReentrantOffer`）。`queueNoNestedProcessing`、負の対照 `bugReentrantOfferProcessedInline` |
| `sink_queue` | 未処理の pull（`inbox`）と待っている pull（`reqs`）。`waitingPullOnlyWhenEmpty`、負の対照 `bugPushIgnoresWaitingPull`・`bugFinishLeavesWaitingPull` | 取り消し・異常な終わりで pull を全部失敗にする（`stopResolvesPulls`）。負の対照 `bugStopLeavesPulls` | 結果の callback の中の pull（`reentrantPull`）。`noNestedProcessing`、負の対照 `bugReentrantPullInline` |
| `monitor_watch_termination` | 終わりの信号で結果が決まってから `postStop` が走る。`watchCompletedOnce`、負の対照 `bugPostStopRecompletesWatch`・`bugPostStopOverwritesMonitor` | 信号の無いまま止まる `abruptTermination`。`watchMatchesPhase`、負の対照 `bugAbruptLeavesWatchPending` | future の callback（`invokeWatchCallback`）は結果の後に走る。`callbackSeesCompletedFuture`、負の対照 `bugNotifyBeforeComplete` |
| `switch_map` | sub-inlet で待つ要素（`subAvail`）、取り消した部分ストリームの遅れた事象（`staleEvents`） | 遅れた事象を捨てる `staleEventDropped`。`noStaleEmission`、負の対照 `bugEmitStaleElement` | 切り替え中に届く前の部分ストリームの完了。`singleLiveSubstream`、負の対照 `bugStaleFinishRemovesCurrent` |

- 原典にない振る舞いは要求にしていない。ロックの外で callback を呼ぶことは、原典の `AtomicReference` の CAS と非同期の callback（`KillSwitch.scala:71-73,177-181`、`Hub.scala:655-670,905-927`）を、Rust でロックに写すときの同値の条件（`stream-port-plan.md` §2.12・§2.13）として書いた。
- 状態だけでは破れを表せない性質が 2 つある。`switch_map.qnt` の `noStaleEmission` は、下流へ出た要素がどの世代の部分ストリームから来たかという出どころの性質で、`step` の中では常に成り立ち、負の対照 `bugEmitStaleElement` だけが破る。段 8F の MBT で、出た要素に世代を持たせて観察する。MergeHub の総バッファ満杯での受け入れの拒否（`Hub.scala:303,384-398`）は不変条件にせず、run `mergeAdmissionAndDrainingTest` の期待値（`mp1 == 3`）と `pure def mergeBufferFull` で確かめる。排水中の拒否は、生きている生産者がどれも排水を始めた時点で生きていた生産者であるという実状態の不変条件 `mergeNoAdmissionWhileDraining`（生産者ごとの `mAtDrain0`・`mAtDrain1`）にした。数でなく顔ぶれで比べるので、排水中に生産者が入れ替わる退行も負の対照 `bugAdmitAfterProducerSwapWhileDraining` で破れる。
- PartitionHub の上流が完了した後、消費者が読み切る前に来た新しい消費者は、原典では `Completed` を受け取らない（`Hub.scala:1370-1381` は既存の消費者にだけ積む）。原典に無い終わり方を要求にしないため、`hub.qnt` はこの間の登録を遷移に入れず（`partitionRegister*` の `pClosed != 1`）、止まった後の登録だけを即座に完了させる。
- QueueSource の `fail()` は、保留中の offer（`pendingOffers`）を解決しない（`QueueSource.scala:184-186`）。原典に無い解決を要求にしないため、`queueStopResolvesInbox` は未処理の inbox だけを対象にし、保留の解決は取り消しの道（`:191-195`）だけで要求した。Rust で保留の promise を `Drop` したときに受け手が見る結果は、QueueSource と `bounded_queue` の MBT 再生を入れる段 8C の実装 PR で、MBT の観察として決める。

---

## 3. 段 8A 検証実測記録（Apalache 48 秒上限・負の対照ミュータント）

全 6 仕様について `quint typecheck`、`quint test`、`quint run --invariant=invariant --max-steps=20 --max-samples=10000` を `heavy-queue run` で流した。Apalache は `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant` と `--step=mutantStep` で流した（quint 0.35.0）。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]`（`max_steps=6`） | Apalache ミュータント（`--step=mutantStep`） | 破綻した不変条件と反例の状態 |
|---|---:|---:|---:|---|
| `kill_switch.qnt` | 15 passing | `[ok]` 4.22s（壁時計 4.59s） | `[violation]` 3.47s（壁時計 3.85s） | `bugLateMaterializeRuns` → State 2 で `signaledRunningFlowIsNotified` 破綻 |
| `hub.qnt` | 24 passing | `[ok]` 37.22s（壁時計 37.88s） | `[violation]` 11.12s（壁時計 13.03s） | `bugStopLeavesQueuedRegister` → State 2 で `mergeStopCancelsProducers` 破綻 |
| `bounded_queue.qnt` | 22 passing | `[ok]` 19.48s（壁時計 20.06s） | `[violation]` 5.20s（壁時計 5.79s） | `bugOfferKeepsNeedsActivation` → State 3 で `boundedNoLostWakeup` 破綻 |
| `sink_queue.qnt` | 12 passing | `[ok]` 4.21s（壁時計 4.62s） | `[violation]` 3.70s（壁時計 4.13s） | `bugPushIgnoresWaitingPull` → State 3 で `waitingPullOnlyWhenEmpty` 破綻 |
| `monitor_watch_termination.qnt` | 14 passing | `[ok]` 3.74s（壁時計 4.29s） | `[violation]` 3.35s（壁時計 3.73s） | `bugAbruptLeavesWatchPending` → State 1 で `watchMatchesPhase` 破綻 |
| `switch_map.qnt` | 13 passing | `[ok]` 3.73s（壁時計 4.09s） | `[violation]` 3.54s（壁時計 3.93s） | `bugSwitchKeepsPrevious` → State 2 で `singleLiveSubstream` 破綻 |

- 6 仕様とも `quint run --invariant=invariant --max-steps=20 --max-samples=10000` は `[ok]` で、全 run の名前が `Test` で終わる（`scripts/quint-check-specs.sh` の条件）。
- 最長は `hub.qnt` の壁時計 37.88 秒で、48 秒の上限に収まる。PartitionHub の正常完了と要素の勘定（`partitionElementsAccounted`）を足したので、段 8A の初版（16.73 秒）より重い。
- `quint-verify/*.json` の `full_max_steps` と `full_timeout_sec: 90` は、`hub.json` だけ `full_max_steps: 6`、ほかの 5 本は段 6A と同じ 8 である。`hub.qnt` は `--max-steps=8` で 300 秒の打ち切りに当たったので、PR の full 枠（`scripts/quint_full_frame.py`）で 90 秒を超えないよう、ほかの 25 仕様と同じ 6 段にした。重い仕様を `--max-steps=8` で測ると、`bounded_queue.qnt` 59.47 秒、`kill_switch.qnt` 7.16 秒で、どれも `[ok]` だった。

---

## 4. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）引き継ぎ対象（6 モジュール・19 定理）

段 8A の `.qnt` の `pure def` と不変条件のうち、純粋な判定を段 8B 以降の実装 PR で `fraktor-stream-kernel-domain` に切り出し、同じ PR で Lean 4 の証明（`sorry` なし、`heavy-queue run --kind lean` で検証）を入れる。

| モジュール | 翻訳元 `.qnt` | 実装段 | 定理数 | 主な定理対象 |
|---|---|---|---:|---|
| `queue_config` | `bounded_queue.qnt`（`validBoundedBufferSize`・`validMaxConcurrentOffers`）、`sink_queue.qnt`（`validMaxConcurrentPulls`・`validInputBufferMax`） | 段 8C（§6） | 4 | 各設定値は 1 以上のときだけ受け入れる |
| `termination_signal` | `kill_switch.qnt`（`applySignal`・`signalFirstWins`） | 段 8B | 4（§6） | 最初の `try_complete` だけが効く、2 回目以降は値を変えない、後から作った聞き手は既存の結果を受け取る |
| `queue_offer_decision` | `bounded_queue.qnt`（`processOffer`・`queuePendingOnlyWhenFull`・`queueOffersAccounted`・`qDroppedRes`） | 段 8C | 3 | 保留は buffer が満杯のときだけ、`Fail` 戦略は保留にしない、`terminating` 中の offer は `Dropped` で解決する（`QueueSource.scala:128-129`。`processOffer` が `qDroppedRes` に記録し、`queueOffersAccounted` と run `queueOfferWhileTerminatingDroppedTest` で検証する） |
| `hub_policy` | `hub.qnt`（`mergeBufferFull`・`partitionDemandThreshold`・`partitionDrops`・`minActive`） | 段 8D | 4 | 上限 0 は無制限、閾値は `ceil(n/2)` で `n >= 1` なら 1 以上、負の添字は捨てる、先頭はどの稼働中の消費者の位置も越えない |
| `stream_termination` | `monitor_watch_termination.qnt`（`terminate`・`monitorMatchesPhase`・`watchMatchesPhase`） | 段 8E | 3 | 終わり方から monitor の状態を決める写像、終わり方から future の結果を決める写像、決まった結果は上書きしない |
| `switch_generation` | `switch_map.qnt`（`singleLiveSubstream`・`noStaleEmission`） | 段 8F | 2 | 現在の世代でない事象は捨てる、切り替えで現在の世代はちょうど 1 つ |

### 4.1 `Lean 対象外` の分類（厳格 4 類）

- ①（並行・ロック・非同期の callback）: `TerminationSignal` の聞き手の一覧の取り出しと配送、MergeHub の `AbstractNodeQueue` と `needWakeup`、BroadcastHub と PartitionHub の `AtomicReference` の CAS、BoundedSourceQueue の `NeedsActivation` の CAS。Quint の `kill_switch.qnt`・`hub.qnt`・`bounded_queue.qnt` と MBT で受け持つ。ロックの外に切り出せる判定は §4 の表に入れた。
- ④（新たな判定の無い薄い委譲）: `Flow.monitor`・`Flow.watchTermination`・`Source.queue`・`Sink.queue` の DSL の配線、`SharedKillSwitch.flow` の materialize の値。
- ③: 段 8A の変更そのもの（仕様・文書・Quint・登録 JSON）。

---

## 5. MBT 再生の形と段階 PR の引き継ぎ順

`.qnt` と MBT は 1:1 である。各実装 PR は `crates/fraktor-stream-kernel/tests/<domain>_mbt_test.rs::<domain>_runs_replay_on_interpreter` で正の証人と負の対照を再生し、同じ PR で対応する `mbt-replays/stream-*.json` の `selection_tracking_issue: 1896` を外す。

1. **段 8A（本設計の対象）**: 6 領域の仕様鎖、6 `.qnt`、6 `quint-verify/*.json`、6 `mbt-replays/stream-*.json`（`selection_tracking_issue: 1896`）。製品コードなし。
2. **段 8B**: `KillSwitch`（`UniqueKillSwitch`・`SharedKillSwitch`・`TerminationSignal`）と `domain::termination_signal`、`kill_switch` の MBT 再生と負の対照、`FlowKillSwitchSpec` の移植（実装済み、§6）。
3. **段 8C**: `BoundedSourceQueue`・`Source.queue`・`Sink.queue` と `domain::queue_config`・`domain::queue_offer_decision`、`bounded_queue`・`sink_queue` の MBT 再生、`BoundedSourceQueueSpec`・`QueueSourceSpec`・`QueueSinkSpec` の移植。
4. **段 8D**: `MergeHub`・`BroadcastHub`・`PartitionHub` と `domain::hub_policy`、`hub` の MBT 再生、`HubSpec` の移植。§2.13 の「CAS の順序をロックで写して観察できる順序が変わらないこと」は、この PR で `hub.qnt` の run を Rust で再生して確かめる。
5. **段 8E**: `Flow.monitor`・`Flow.watchTermination` と `domain::stream_termination`、`monitor_watch_termination` の MBT 再生、`FlowMonitorSpec`・`FlowWatchTerminationSpec` の移植。
6. **段 8F（段 7 `#1895` の SubFlow 基盤の後）**: `switchMap` と `domain::switch_generation`、`switch_map` の MBT 再生、`FlowSwitchSpec` の移植、残りの `selection_tracking_issue` が 0 件で `#1896` を閉じられることの確認。

---

## 6. 段 8B 実装記録（KillSwitch）

段 8B は §5 の 2 のうち KillSwitch の縦切りを入れた。`domain::queue_config` は段 8C へ移した。段 8B の製品コードは待ち行列の設定値を使わず、ここで証明すると動かないコードの証明になるため、`Source.queue`・`Sink.queue` と同じ PR で入れる。

- **製品コード**: `fraktor_stream_kernel::kernel::flow_control` に `KillSwitch`・`KillSwitches`（`single`・`shared`）・`UniqueKillSwitch`・`SharedKillSwitch`・`TerminationSignal`・`KillSwitchFlow` を置いた。`TerminationSignal` は結果と聞き手の一覧を 1 つの `LockCell` に持ち、ロックの中で結果を決めて聞き手を取り出し、ロックの外で各聞き手の callback を呼ぶ（§2.12）。結果の決め方は `fraktor_stream_kernel_domain::termination_signal::TerminationState` に任せる。
- **async callback**: 段 6B-2（#2533）が入れた正の型 `kernel::stage::AsyncCallback<KillSwitchOutcome>` を `StageLogic::async_callback` で作り、聞き手として `TerminationSignal` に渡す。`invoke` はインタプリタの async input の列に積むだけで、interpreter の持ち主（試験では `LinearStreamProbe::run_async_inputs`）が `GraphInterpreter::run_async_inputs` で実行する。callback の handle は `Weak` で、stage が止まると積まれた入力は実行されずに捨てられる。段 8B が先に持っていた自前の受け箱と `run_async_callbacks` は、AsyncCallback の 4 段の統一（6B-2 → 8B → 9B-1 → 7B-1）に従って消した。
- **Lean 4**: `tools/lean/StreamStage8`（Charon/Aeneas 抽出）に定理 4 本。`first_signal_sets_the_result`・`later_signal_changes_nothing`（`applySignal`・`signalFirstWins`）、`listener_after_signal_receives_it`・`listener_before_signal_is_registered`（`materialize0`・`materialize1` の `createListener`）。§4 の 3 本の「後から作った聞き手は既存の結果を受け取る」を、登録される側とされない側の 2 本に分けた。
- **MBT**。`kill_switch_mbt_test.rs` が正の run 9 本を再生する。起動した流れには 2 本の `GraphInterpreter` を使う。fixture は `lockHeld`・`inCallback` を外し、`reg0`・`reg1` を登録中の聞き手の数にまとめる。負の対照は `.qnt` を書き換えた 5 種で、`kill_switch_rejects_broken_modes` が最初に食い違う段と値を確かめる。`keep_dropped_notification` は止まった流れへの知らせが残る形で、`bugDeliverToStoppedFlowTest` の手前の状態を突く。`bugSecondSignalOverridesTest` は Lean と領域の試験、`bugShutdownFailsTest` は正の再生と Spec、`bugDeliverUnderLockTest` は再入の試験と `lock-callback` が受け持つ。
- **起動前の破棄**。既存モデルはステージの登録と起動をまとめていたため、起動前の破棄で登録が残る不具合を検出できなかった（分類①）。原典にない Rust 固有の破棄経路を `createUnstarted0`（`KillSwitchFlow::create_logic`）と `dropUnstarted0`（`StageLogic` の `Drop`）で表す。この経路では 1 本目のステージだけを起動前に破棄し、起動する流れは従来どおり `materialize0`・`materialize1` で表す。`registeredListenerHasStage` は登録に対応するステージがあることを要求する。`unstartedFlowUnregistersOnDropTest` は switch が未完了の間に聞き手の数が 1 から 0 になることを再生し、`keep_unstarted_listener` は `dropUnstarted0` で数が 1 のまま残る最初の差を確かめる。fixture の生成器は 20 ステップ、10,000 サンプルのシミュレーションで、この変異が不変条件を破ることも確かめる。
- **Spec 移植**: `FlowKillSwitchSpec` 18 件のうち 16 件を `flow_kill_switch_spec.rs` に移植した。原典 `pending` の `use its name on the flows it hands out` は `#[ignore]` のまま残す。`provide flows that materialize to its owner KillSwitch` は、フローの実体化で共有 switch を取得できるようになってから移植する（#2504、`GAP-SKS-002`）。共有 switch の複製でフローを停止する試験も置く。
- **未移植**: `KillSwitches.singleBidi`（`KillSwitch.scala:104-134`）は原典の Spec に試験が無く、この段では入れていない。
