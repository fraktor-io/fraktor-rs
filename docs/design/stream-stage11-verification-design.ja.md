# stream 段 11 検証設計書：StreamRefs の順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1901）

[English](stream-stage11-verification-design.md) | 日本語

- **対象 Issue**: `#1901`（親: `#1842`、`docs/design/stream-port-plan.md` 段 11）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 11A（順方向仕様鎖 1 ドメイン・クリーンルーム Quint 3 仕様・`quint-verify/*.json`・`mbt-replays/stream-ref-*.json`）から段 11B 以降（実装＋Lean 4＋MBT＋`StreamRefsSpec` 移植）への引き継ぎ契約。
- **Lean 対象外（段 11A）**: 厳格 4 類 ③。段 11A は仕様・設計文書・Quint 定義だけを足し、製品の Rust コードと Lean 4 証明を含まない。§4 の純粋な判定と定理は段 11B の実装 PR で Lean 4 証明（`sorry` なし）とあわせて入れる。

---

## 1. ドメインと仕様の割当（1 Spec・27 ケース）

台帳の `StreamRefsSpec.scala` は 1 ノードで、27 ケースのうち 3 組が同じ名前を持つ（`not receive timeout while data is being sent`・`not allow materializing multiple times`・`not allow concurrent materialization`。SourceRef 側と SinkRef 側に 1 つずつある）。`requirements_trace.py` はケースを `(ノード, ケース名)` で結ぶため、領域を分けると同名のケースを片方の領域にしか結べない。そこで 1 ドメインに 3 つの `.qnt` を `quint.specs` で結ぶ。

| `.qnt`（`crates/fraktor-stream-kernel/specs/`） | 受け持つ原典 | シナリオ | EARS | `mbt-replays/` |
|---|---|---|---|---|
| `stream_ref_source_stage.qnt` | `SourceRefImpl.scala`（受信段） | `SCN-SRF-001`〜`004` | `EARS-SRF-001`〜`010` | `stream-ref-source-stage.json` |
| `stream_ref_sink_stage.qnt` | `SinkRefImpl.scala`（送信段） | `SCN-SRF-005`〜`007` | `EARS-SRF-011`〜`020` | `stream-ref-sink-stage.json` |
| `stream_ref_pairing.qnt` | 単回の実体化・`StreamRefResolverImpl.scala`・両端の交差 | `SCN-SRF-008`〜`010` | `EARS-SRF-021`〜`024` | `stream-ref-pairing.json` |

- ドメインは `specs/requirements/stream_stage11_stream_refs/`（`domain_code: SRF`）。27 ケースは全て Quint のシナリオに結んだ（穴 0）。同名の 3 組は 1 行にまとめ、両側のシナリオを並べた。
- GAP は 4 件で、いずれも追跡の issue を持つ。`GAP-SRF-001`（`#1901`、Rust 実装と Spec 移植は段 11B 以降）、`GAP-SRF-002`（`#1185`、直列化と remote への依存。全ケース）、`GAP-SRF-003`（`#1896`、`KillSwitches` を使う `handle concurrent cancel and failure`）、`GAP-SRF-004`（`#1893`、`throttle` で流量を絞る購読タイムアウトの 3 ケース）。
- 原典側の `pending`・`ignore` は無い。

---

## 2. 原典の読みで決めたこと

1. **`UpstreamTerminated` は `WeKnowPartner` ではない**（`SourceRefImpl.scala:102-103`）。この状態で受け入れるのは `SequencedOnNext` だけで（`277-280`）、遅れて届いた `RemoteStreamCompleted`・`RemoteStreamFailure` は状態の不一致として失敗する。受信段の仕様は遅れた最終信号をきれいに受け入れない形で書いた（`sourceLateFinalSignalAfterTerminatedTest`）。一方、送信段は最終信号より先に `Terminated` を受けると期限まで最終信号を待つ（`SinkRefImpl.scala:179-192`）。
2. **順序番号の検証は状態の照合より前にある**（`SourceRefImpl.scala:246`）。取り消しの Ack を待つ間に捨てる要素でも `expectingSeqNr` は進む。仕様の `deliverElement` は全ての状態で番号を進め、`completeElement` が `WaitingForCancelAck` では捨てる。
3. **最初の要素で `AwaitingSubscription` から `Running` へ移る経路は購読タイマーを取り消さない**（`SourceRefImpl.scala:248-253`）。タイマーは後で何もせずに切れる（`369-371`）。`sourceStaleSubscriptionTimerTest` がこの古いタイマーを確かめる。
4. **取り消しの期限は `subscriptionTimeout` で予約する**（`SourceRefImpl.scala:479`）。送信段は初期の相手が無いときだけ購読タイマーを予約する（`SinkRefImpl.scala:152-161`）。
5. **送信段の相手照合は実質的に働かない**（`SinkRefImpl.scala:305-337`）。不一致の判定は `partnerRef.isEmpty` の分岐の中で、代入の直後にあるため成り立たない。送信段の EARS には「異なる送信者を断る」を書かず、受信段の `verifyPartner`（`SourceRefImpl.scala:540-547`）だけを `EARS-SRF-008` にした。
6. 仕様は Apalache の負荷を抑えるため、受信バッファの容量を 2、要素を 3 件までに縮めた（原典の既定は `reference.conf:169` の 32）。`lowWatermark = max(1, high / 2)` の式は縮めずに写した（`lowWatermarkOf(32) == 16` を run で確かめる）。

---

## 3. Rust 固有の異常遷移 3 観点（2026-12-10 オーナー承認）

| 観点 | 受信段（`stream_ref_source_stage`） | 送信段（`stream_ref_sink_stage`） | 両端（`stream_ref_pairing`） |
|---|---|---|---|
| ① `pop` 後〜完了前（in-flight・deferred） | 取り出した要素を `holding` で表し、処理が終わるまで次の通知とタイマーを受けない（`EARS-SRF-010`）。取り消しの後と `Terminated` の後に届く要素を扱う | `Terminated` に追い越された最終信号と累積要求を期限まで受ける（`EARS-SRF-016`） | 取り消しと完了が交差し、互いの最終信号を無視して待つ（`EARS-SRF-024`） |
| ② キュー投入後の未実行 `Drop`（handshake timeout・remote death・cancel） | 購読タイムアウト・相手の停止・取り消しの期限で止まった後の通知とタイマーを捨てる（`EARS-SRF-009`） | 止まった後の累積要求とタイマーを捨て、要素を送らない（`EARS-SRF-020`） | 止まった側への通知を捨て、期限と `Terminated` だけで待つ側が進む |
| ③ コールバック内の再入 | 要素の処理を入れ子にしない（`noNestedHandling`） | `onPush` は送る前と `tryPull` の前に消費数を進める（`EARS-SRF-013`） | 実体化の判定は 1 回の比較交換で、読みと書きを分けない（`EARS-SRF-022`） |

原典の根拠は、ステージアクターが 1 通ずつ処理し、監視している相手の `Terminated` だけを渡すこと（`SourceRefImpl.scala:172-175`、`GraphStage.scala:283-292`）と、ステージが止まるとステージアクターを外してタイマーを全て取り消し、取り消した世代のタイマーを無視すること（`GraphStage.scala:1654-1658,1966-1975,1986-1992`）にある。`DeadLetterSuppression`（`StreamRefsProtocol.scala:37-41,47-49,75-77,85`）は配送できなかった通知のログを抑えるだけで、止まった後の振る舞いの根拠ではない。振る舞いは原典と同じで、互換の上の拡張ではない。

---

## 4. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）引き継ぎ対象（段 11B）

Issue `#1901` の受け入れ条件は Lean にかける判定を「なし」としていた。オーナー方針（判定は純粋な関数と値オブジェクトに切り出して Lean にかける）に従い、次の判定を段 11B で `fraktor-stream-kernel-domain::stream_ref` に切り出して証明する。

| 判定（翻訳元） | 原典 | 定理の文 |
|---|---|---|
| `WatermarkRequestStrategy::new`・`request_demand`（`stream_ref_source_stage::requestDemand`・`lowWatermarkOf`） | `SourceRefImpl.scala:63-85` | `low = max(1, high / 2)` のとき `0 <= low <= high`。`remaining < low` なら `request_demand(remaining) = high - remaining`、そうでなければ `0`。結果は常に `high` 以下 |
| `demand_to_add`（`demandToAdd`） | `SourceRefImpl.scala:483-489` | `buffer_used + remaining <= capacity` かつ `high = capacity` なら、要求を足した後も `buffer_used + remaining + add <= capacity`（受信バッファが溢れない） |
| `is_invalid_sequence_nr`（`isInvalidSequenceNr`） | `SourceRefImpl.scala:549-559` | 受理した番号の列は `0, 1, 2, …` で、隙間と重複を持たない |
| `merge_cumulative_demand`（`mergeCumulativeDemand`） | `SinkRefImpl.scala:194-200` | 結果は `max(received, incoming)`。単調で冪等で、再送の順序に依らない |
| `should_pull`（`shouldPull`） | `SinkRefImpl.scala:240-243` | `should_pull` が真なら `consumed < received`。送った数は累積要求を超えない |
| `CumulativeDemand::new`（`isValidCumulativeDemand`） | `StreamRefsProtocol.scala:75-77` | 0 以下を断る |
| `MaterializationClaim::try_claim`（`tryClaim`） | `SourceRefImpl.scala:34-37`、`SinkRefImpl.scala:35-38` | 任意の長さの要求の列で、成功は高々 1 回 |
| 受信段の状態遷移表（`SourceRefState::on_*`） | `SourceRefImpl.scala:87-103,217-357` | `UpstreamTerminated` は相手を知る状態に含まれない。`Ack` は `WaitingForCancelAck` でだけ受理する。`Terminated` は相手を知る状態から `UpstreamTerminated` へ移る |
| 送信段の `Terminated` 判定（`SinkRefTermination::on_terminated`） | `SinkRefImpl.scala:166-192` | 最終信号を送っていれば完了か失敗、送っていなければ期限を予約する |
| 直列化の往復（`canonicalAddress`・`toSerializationFormat`） | `StreamRefResolverImpl.scala:28-44` | `resolve(format(path, addr)) = (path, canonical(addr))` |

- **厳格 4 類による Lean 対象外**: ステージアクターとタイマーの駆動（①）、`AtomicBool` の比較交換そのもの（①。判定の規則は上の表で Lean にかける）、Artery のレーン・遠隔の DeathWatch・`SerializationExtension` による直列化（②）。これらは Quint と MBT で受け持つ。

---

## 5. MBT 再生の形（段 11B で接続）

| `mbt-replays/` | `target` | `test` | `selection_tracking_issue` |
|---|---|---|---|
| `stream-ref-source-stage.json` | `stream_ref_source_stage_mbt_test` | `stream_ref_source_stage_runs_replay_on_interpreter` | `1901` |
| `stream-ref-sink-stage.json` | `stream_ref_sink_stage_mbt_test` | `stream_ref_sink_stage_runs_replay_on_interpreter` | `1901` |
| `stream-ref-pairing.json` | `stream_ref_pairing_mbt_test` | `stream_ref_pairing_runs_replay_on_interpreter` | `1901` |

- `.qnt` と MBT は 1:1。各再生は `.qnt` の正の run を Rust の公開 API（`SourceRef`・`SinkRef` のステージと `StreamRefResolver`）で再生し、負の対照（`links.yaml` の `negative_control_runs`、24 件）の壊れた振る舞いを Rust の再生が退けることを同じ PR で示す。
- 段 11B の実装 PR は、その PR で足した MBT 再生が CI に選ばれるようになった同じ PR の中で、対応する `selection_tracking_issue` を外す（`docs/design/stream-port-plan.md` §4.6）。

---

## 6. 段階 PR 引き継ぎ順（段 11A → 段 11B 以降）

1. **段 11A（本設計の対象）**: 仕様鎖（`specs/requirements/stream_stage11_stream_refs/`）、3 つの `.qnt`、`quint-verify/stream_ref_*.json` 3 件、`mbt-replays/stream-ref-*.json` 3 件（`selection_tracking_issue: 1901`）。製品コードなし。
2. **段 11B（入口の条件：段 9 と `#1185`・remote）**: `fraktor-stream-kernel-domain::stream_ref` の判定と §4 の Lean 4 証明、`SourceRef`・`SinkRef` のステージ、3 つの MBT 再生と負の対照、`StreamRefsSpec` の RED からの移植、`selection_tracking_issue` の解除、`GAP-SRF-001` の解消。
3. **段 11B の後**: `GAP-SRF-003`（`#1896`）と `GAP-SRF-004`（`#1893`）は依存する段が入った後に、該当ケースの移植で閉じる。

---

## 7. 段 11A 検証実測記録（Apalache 0.56.1）

`quint verify --max-steps=6 --invariant=invariant`、`--step=mutantStep`、PR の段で流れる `full_max_steps` を Mac の `heavy-queue run --kind apalache -- timeout 300` で測った。

| `.qnt` 仕様 | `quint test` | `[ok]`（`max_steps=6`） | `[ok]`（`full_max_steps`） | ミュータント（`--step=mutantStep`） | 破れる不変条件・反例 |
|---|---:|---:|---:|---:|---|
| `stream_ref_source_stage.qnt` | 21 passing | 18.05s（壁時計 19s） | 42.64s（`full_max_steps=7`） | `[violation]` 4.34s | `bugDemandIgnoresBuffer` → State 2 で `demandBoundedByBuffer` |
| `stream_ref_sink_stage.qnt` | 17 passing | 3.89s（壁時計 5s） | 4.47s（`full_max_steps=8`） | `[violation]` 3.67s | `bugStopOnLateDemand` → State 2 で `stopsOnlyAfterPartnerSignal` |
| `stream_ref_pairing.qnt` | 12 passing | 4.89s（壁時計 6s） | 6.23s（`full_max_steps=8`） | `[violation]` 4.27s | `bugCancelWithoutDeadline` → State 4 で `pairNeverHangs` |

- 受信段は `full_max_steps=8` で 66.3s かかり、`full_timeout_sec=90` の 80%（72s）に近いため、`full_max_steps=7` で登録した。
- 受信段は Spark の入口（`heavy-queue-quint-verify`、spark2）でも測り、`max_steps=6` で 22.76s、`full_max_steps=7` で 46.12s（`full_timeout_sec=90` の 51%）だった。
- 3 仕様とも `quint run --invariant=invariant --max-steps=25 --max-samples=5000` で違反なし。
