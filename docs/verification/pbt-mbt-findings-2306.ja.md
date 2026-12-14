# PBT・MBT 厳密化で確認した注意点と仕様の曖昧さ（#2306）

[English](pbt-mbt-findings-2306.md) | 日本語

- 関連 Issue: `#2306`（本件）、親 `#2305`（台帳 `docs/verification/spec-ambiguities-and-pitfalls.md` へ統合する予定）
- 原典: Apache Pekko v2.0.0（`tools/pekko-source/prepare_pekko_source.sh` で取得した `pekko/`、`git describe` = `v2.0.0`）
- 基準コミット: `dec18a4b4`（作業開始時は `08476ae7c`。`#2280`・`#2286`・`#2283`・`#2310`・`#2371`・`#2389`・`#2383`・`#2385`・`#2387`・`#2388`・`#2399`・`#2400` などのマージのたびに載せ直した。`dec18a4b4` への載せ直しで `#2385`・`#2399` が解消した 6 行を外し、`#2383` が旧スキーマで足した `optimal_size_exploring_resizer.qnt` を `#2175` で、段 8A・9A・11A（`#2387`・`#2388`・`#2400`）の事前登録 30 行を `#1896`・`#1898`・`#1901` で足した）

親の台帳へそのまま移せるよう、1 行 1 件の表にした。`ID` は本書の中だけの番号である。`区分` は「乖離」（原典と挙動が違う）、「曖昧」（原典か fraktor の仕様が一意に決まらない）、「落とし穴」（現状は正しいが壊しやすい）、「検証の限界」（今回の検査が見ていない範囲）のどれかである。

## 1. 今回入れたもの

| 対象 | 成果物 | 検出力の証拠 |
|---|---|---|
| MBT ゲート | `scripts/check_mbt_gate_traces.py`（`TRACE_NOT_LOADED`・`MBT_FILE_WITHOUT_TRACE`・`SPEC_WITHOUT_NEGATIVE_CONTROL`・`INVALID_TRACE_BASELINE`）、`scripts/mbt-trace-gate-baseline.json`（151 行、全行に issue。`dec18a4b4` への載せ直しで、`#2385`・`#2399` が解消した 6 行を外し、`#2383` の旧スキーマ 1 行を `#2175` で、段 8A・9A・11A の事前登録 30 行を `#1896`・`#1898`・`#1901` で足した）、`python3 scripts/check_mbt_gate.py --trace-rules` | `scripts/check_mbt_gate_traces_test.py` の 17 試験。規則の呼び出しを 1 つずつ外す・fixture 名の照合を外す・コメントを除かない・ベースラインの issue 固定を外す、の 6 つの壊し方でそれぞれ 1〜5 件の試験が落ちることを手元で確認した（`#2371` の負の対照の検査 `check_mbt_gate_negative.py` と併存） |
| ルータ（`actor-kernel`） | `crates/fraktor-actor/tests/consistent_hash_property_test.rs`（seed 固定、160 ケース） | 試験内の壊したリング 4 種が、それぞれ名指しした性質の集合を正確に破る。加えて本番の `consistent_hash.rs:168` の並びを逆にすると正の試験が落ちる |
| stream 背圧（`stream-kernel`） | `crates/fraktor-stream-kernel/tests/input_boundary_backpressure_property_test.rs`（seed 固定、400 ケース × 64 段） | 試験内の壊した予算 7 種（入力 5・需要 2）が名指しした性質の集合を正確に破る。加えて本番の `input_buffer_budget.rs:72` の閾値を `<= 2` にする、`boundary_demand.rs:49` を `wrapping_add` にする、のどちらでも正の試験が落ちる |

実測（debug ビルドの試験バイナリ単体、3 回連続、失敗 0）: `consistent_hash_property_test` は 0.12〜0.38 秒（`--test-threads=1` で 0.49 秒）、`input_boundary_backpressure_property_test` は 0.00〜0.21 秒。目標の 3 秒を下回る。

## 2. 領域の棚卸しと強化計画

| 領域 | 既存の検証 | 今回 | 次の候補（優先順） |
|---|---|---|---|
| actor-kernel メールボックス | `mailbox_order_property_test.rs`（`#2300` で高速化中）、多数の MBT | 対象外（`#2300` と競合） | `#2300` のマージ後に、`BoundedMailbox` の押し込み待ちを状態機械 PBT にする |
| actor-kernel 監督 | `restart_history.rs` の Lean 4 証明、`restart_window_mbt_test.rs`・`restart_permission_mbt_test.rs` | 対象外（Lean と MBT で既に厚い） | `RestartHistory` を `fraktor-actor` の試験から直接名指しできない（依存が無い）。PBT を足すなら domain crate の兄弟 `*_test.rs` に置く |
| actor-kernel ルータ | `consistent_hashing_router_spec.rs`（3 ノード固定の 1 例）、ルータ配送の MBT | **PBT を追加** | `SmallestMailboxRoutingLogic`・`RoundRobinRoutingLogic` の公平性（`RoundRobin` は N 回で各 routee 1 回） |
| actor-typed Behavior / Stash / Timers | `stash_buffer*_mbt_test.rs`、`stash_unstash_failure_mbt_test.rs` | 対象外（`#2285` が同じ領域を変更中） | `#2285` のマージ後に `StashBuffer` の容量・FIFO・`unstash(n)` の状態機械 PBT |
| stream-kernel 背圧 | `boundary_demand_mbt_test.rs`、stream-kernel-domain 全体の Lean 変換 | **PBT を追加** | `BatchingActorInputBoundary` を実際の要素で駆動する PBT（予算と要素キューの一致） |
| stream-kernel ポートプロトコル・演算子 | `port_protocol_mbt_test.rs`、段 4〜7 の事前登録 22 仕様 | 対象外（`#2280` が変更中） | `PortState` の遷移表の網羅 PBT |

## 3. 注意点と仕様の曖昧さ

### 3.1 MBT ゲートとレジストリ

| ID | 区分 | 内容 | 一次根拠 | 影響と要判断点 |
|---|---|---|---|---|
| M1 | 検証の限界 | 既存のゲート全体は main で多数の違反（`08476ae7c` で 1329 件）で終了コード 1 になる。fast gates は `check_mbt_gate_test.py` しか流さず、ゲート本体は誰も流していない | `python3 scripts/check_mbt_gate.py --summary`（`INVALID_SCHEMA` 645・`INVALID_LAYER` 309・`MISSING_NEGATIVE_CONTROL` 309 ほか）、`scripts/select_fast_gates.py:159` | 本件の規則は `--trace-rules` で単独 0 件にし、実リポジトリでの 0 件を `check_mbt_gate_traces_test.py` の試験で毎回確かめる形で強制した。ゲート全体の常時実行は `#2175` の段 2 の完了が前提 |
| M2 | 曖昧 | 旧スキーマの登録 92 仕様は `*-mutants` などの負の再生を持つが、`role` も `negative_controls` も無い。登録だけでは負の対照かどうか決まらない | `scripts/mbt-trace-gate-baseline.json` の `#2175` 行。名前の正規表現で判定すると `tokio-tick-shutdown-controls` を取りこぼした（本件の調査で確認） | 名前では判定せず、`role` と `negative_controls` だけを根拠にした。`#2175` の移行で `role` が入れば行が消える |
| M3 | 曖昧 | 負の対照が正の再生と同じ fixture を読む登録が 10 件ある（`tokio-*-controls` 5 件、`executor-timer-deadline-mutants`、`fatal-delivery-mutants`、`fatal-delivery-contexts-mutants`、`mailbox-close-drain-mutants`、`test-fsm-ref-decision-mutants`）。壊した実装で正のトレースを再生する形で、変異トレースを使う形と登録の上で区別できない | 各 `mbt-replays/*.json` の `fixture` | 違反にはしなかった（正当な負の対照）。「変異トレース」か「壊した実装」かを登録に持たせるかは `#2290` と合わせて決める |
| M4 | 検証の限界 | トレースの読み込みはファイル単位で見ている。登録の `test` 関数がその fixture を読むかまでは見ない | `scripts/check_mbt_gate_traces.py` の `TraceEvidence` | 関数単位の照合は `#2290` の範囲 |
| M5 | 検証の限界 | `SPEC_WITHOUT_NEGATIVE_CONTROL` のベースラインは spec 単位なので、ベースラインにある spec へ負の対照なしの正の再生を足しても検出しない | `scripts/check_mbt_gate_traces.py` の `check_specs_have_negative_controls` | 旧スキーマの既存の規則 `MISSING_NEGATIVE_CONTROL` が再生単位で拾う。ゲート全体が常時実行になれば穴は閉じる |
| M6 | 落とし穴 | fixture のパスを `format!` などで実行時に組み立てると、読み込みと判定されない（誤検出側） | `scripts/check_mbt_gate_traces.py` の `JSON_LITERAL_RE` | 現在の全 MBT は `include_str!` のリテラルで読むので 0 件。組み立てる形を足すときは規則を広げる |
| M7 | 落とし穴 | 違反でなくなったベースラインの行は失敗にせず `[STALE_TRACE_BASELINE]` で名指しするだけにした。別 PR（例 `#2286` が直す `#2294` の 5 ファイル）が先にマージされても main を壊さないためで、縮小は人が行う | `scripts/check_mbt_gate.py` の `run_trace_rules` | ベースラインを縮める作業を `--trace-rules` の出力で拾う運用が要る |
| M8 | 曖昧 | 親仕様として指定された `work/specs/bugfix-common.md` が作業ツリーにも `origin/main` にも無い | `git show origin/main:work/specs/bugfix-common.md` が `does not exist` | 本件はタスク本文に列挙された制約（`syn-check: allow` 0 件、インライン完全修飾パス 0 件、外部依存追加なし、`docs/migration.md`・`.github/workflows/` 不変）で代えた |
| M9 | 落とし穴 | `negative_controls` に名指されることを負の対照の証拠に数えると、正の再生が自分自身（または別の正の再生）を名指すだけで「負の対照あり」になる | 本件の初版の `check_specs_have_negative_controls`（レビューで発見し、`role: "negative"` だけを数える形に直した） | 既存の `INVALID_NEGATIVE_CONTROL_REF` も参照先の `role` を見るが、ゲート全体が常時実行でないため単独では効かない。`check_mbt_gate_traces_test.py` の 2 試験で固定した |
| M10 | 曖昧 | 開いている PR の head を本件のコミット（載せ直す前）と合わせて `--trace-rules` を流すと（2026-12-10、テキストの衝突は全 PR で 0 件）、4 件が新しい違反を持つ。`#2286` は `#2294` の 5 ファイルに `*-mutants` の負の再生を登録するが、その 5 ファイルは依然トレースを読まない（`TRACE_NOT_LOADED` 5 件、ベースライン 5 行が不要になる）。`#2280` は Quint トレースを読まない `cancellation_lifecycle_mbt_test.rs`・`supervision_recovery_mbt_test.rs` を足す（`MBT_FILE_WITHOUT_TRACE` 2 件）。`#2280` は作業中に main へマージされた（`ee0ae7a4b`、Refs `#1889`）ので、この 2 件は main の既存の穴として `#1889` でベースラインに載せ、上限を 152 から 154 にした（人の確認を要する追加）。続いて `#2286` がマージされ、予測どおり `#2294` の 5 ファイルに対する `*-mutants` の登録 5 件が `TRACE_NOT_LOADED` になった。これを `#2294` の行として載せ、違反でなくなった 6 行（`#2294` の spec 5 行と、`#2283` で負の対照が入った `typed_supervision.qnt`）を外して、ベースラインは 153 行になった。`#2310` は `source` の無い stream IO の事前登録を足す（`TRACE_NOT_LOADED` ほか 12 件）。`#2283` はベースライン 1 行を不要にする | merge-tree の木を `git archive` して `python3 scripts/check_mbt_gate.py --root <木> --trace-rules` | 後からマージされる側が、トレースを読むように直すか、ベースラインの扱いを人が決める必要がある。特に `#2310` の事前登録（`selection_tracking_issue` を持つ形）をベースラインの上限と issue の固定の外で許すかは要判断 |
| M11 | 落とし穴 | `#2371`（`#2290`）が入れた `check_mbt_gate_negative.py` は負の対照の試験関数が登録 fixture を読み食い違いを照らすかを関数単位で見る。本件の規則はファイル単位でトレースの読み込みと spec 単位の負の対照の有無を見るので、役割は重ならず両方が既定のゲートで流れる | `scripts/check_mbt_gate.py` の `check_repository`（`check_negative_replays` の後に `check_trace_rules`） | `e92c7e46c` への載せ直しで `check_mbt_gate_test.py` の合成 MBT は `#2371` の形（`SAMPLE_NEGATIVE_TEST`）に揃え、本件の試験はその形で fixture の読み込みを外す・コメントに移す形に書き換えた |

### 3.2 ルータ（`ConsistentHash`）

| ID | 区分 | 内容 | 一次根拠 | 影響と要判断点 |
|---|---|---|---|---|
| R1 | 乖離 | 空のリングで、Pekko は `nodeFor` が `IllegalStateException` を投げ、fraktor は `None` を返す。ルータは `None` を `Routee::NoRoutee` に写す | `ConsistentHash.scala:120-121`、`consistent_hash.rs:121`、`consistent_hashing_routing_logic.rs:121` | Pekko のルータも空なら `NoRoutee` を返すので利用者から見た差は無い。`ConsistentHash` を直接使う利用者には差が見える |
| R2 | 乖離 | 同じ位置を複数ノードが取ったときの持ち主は「`toString` が最小」。Pekko は Java の `String` の比較（UTF-16 の符号単位順）、fraktor は Rust の `String` の比較（UTF-8 のバイト順）で決める。U+E000〜U+FFFF の文字と補助面の文字を含むノード名どうしでは順が逆になる（例 U+FF61 と U+10000: UTF-8 では前者が小さく、UTF-16 では後者が小さい。Python で確認） | `ConsistentHash.scala:221`（`sortBy(_.toString)`）、`consistent_hash.rs:168`（`left.0.cmp(&right.0)`）。ハッシュの側は UTF-16 で原典に合わせている（`murmur_hash.rs` の `string_hash`） | 衝突したうえで名前にその文字の組を含むときだけ経路が変わる。直すなら比較を `encode_utf16` の列で行う。別 issue に切り出す要判断 |
| R3 | 落とし穴 | ノードの同一性は `Display` の文字列で決まる。表示が同じ別のノードは同じノードとして扱われ、片方を外すともう片方の仮想ノードも消える | `ConsistentHash.scala:193`（`sameNode`）、`consistent_hash.rs:102` | 原典どおり。routee の `Display` が一意でない型を使うと経路が壊れる |
| R4 | 検証の限界 | 鍵のハッシュがちょうど仮想ノードの位置に一致する枝（`binary_search` の `Ok`）は、乱択の鍵では当たらず、PBT が通っていない | `consistent_hash.rs:131-137` | 位置に一致する鍵 `"\u{929d}\u{320f}"`（係数 1 の `node-2`）を固定ケース `a_key_on_a_ring_position_goes_to_that_positions_owner` に置き、その枝を確かめる。乱択では折り返しと「次の位置」の枝を確かめる |
| R5 | 落とし穴 | Pekko 1.x の `ConsistentHash` は衝突時に後から足したノードが勝ち、外すと位置ごと消えていた。v2.0.0 で順序に依らない形に変わった | 1.x は `nodes ++ ...` / `nodes -- ...`、v2.0.0 は `ConsistentHash.scala:30-39` の `collisions` | 1.x の形を壊したリング `LAST_ADDED_WINS` として PBT の負の対照に入れた。原典の版を取り違えると逆の結論になる（調査の途中で v1.7.1 の作業木を読みかけた） |

### 3.3 stream 背圧（`InputBufferBudget`・`BoundaryDemand`）

| ID | 区分 | 内容 | 一次根拠 | 影響と要判断点 |
|---|---|---|---|---|
| S1 | 乖離 | 要求していない要素（`in_flight == 0`）が届いたとき、Pekko はバッファに空きがあれば受け取る。fraktor の domain は `None` を返し、実行時の境界は「Input buffer overrun」として失敗させる | `ActorGraphInterpreter.scala:241-248`（満杯だけを見る）、`input_buffer_budget.rs:58`、`batching_actor_input_boundary.rs:85-86` | 発行側の Reactive Streams 違反（§1.1）を fraktor は検出し、Pekko は黙って受ける。エラーの文言が「overrun」で実際の原因と合わない。どちらに寄せるか要判断。PBT は fraktor の契約を性質 `FraktorRefusesUnsolicitedElements` として Pekko 互換の性質と分けて確かめる |
| S2 | 曖昧 | domain の `on_next` の `None` は「上流完了後で無視すべき」「満杯」「要求外」の 3 つを区別しない | `input_buffer_budget.rs:57-61` | 実行時の境界が完了を先に見て区別している（`batching_actor_input_boundary.rs:82`）。domain だけを使う側は区別できない。理由つきの結果型にするかは要判断 |
| S3 | 乖離 | 上流完了の後に下流が取り消したとき、Pekko はバッファを消さない（`if (!upstreamCompleted)` の中だけで `clear()`）。fraktor は domain でも実行時でも常に消す | `ActorGraphInterpreter.scala:231-238`、`input_buffer_budget.rs:96`、`batching_actor_input_boundary.rs:125` | 下流は取り消し済みなので要素は届かず、外から見える差は無い。要素の `Drop` が走る時刻が変わる（ドロップ順序のリスク）。PBT は fraktor の契約「取り消しでバッファは空」を確かめ、完了後の取り消しは Pekko 互換の `CancelDiscardsTheBuffer` と分けて性質 `FraktorCancelAfterCompletionDiscardsTheBuffer` に置く |
| S4 | 落とし穴 | `batchRemaining` は Pekko では完了後も減り続けて負になる。fraktor は 0 で止める | `ActorGraphInterpreter.scala:214-218`、`input_buffer_budget.rs:81` | 完了後は再要求しないので観測上は同じ。PBT の Pekko モデル（`PekkoInput`、負になる `i64`）と毎段の再要求数が一致することで確かめた |
| S5 | 落とし穴 | domain の `on_subscribe` は 2 回目の購読を拒まない。2 回呼ぶと `in_flight` が容量の 2 倍になり、安全性（`buffered + in_flight <= capacity`）が崩れる | `input_buffer_budget.rs:48-51`。拒むのは実行時の境界（`batching_actor_input_boundary.rs:67`、RS §2.5） | 不正な状態を型で表せてしまう。型状態で購読前と購読後を分けるかは要判断（domain 型の変更なので Lean の再生成を伴う） |
| S6 | 落とし穴 | `InputBufferBudget::new` は 0 や 2 の冪でない容量も受け取る。原典は 2 の冪を要求し、fraktor は `InputBufferConfig::validate` で確かめる | `ActorGraphInterpreter.scala:162-163`、`input_buffer_config.rs` の `validate` | PBT は 2 の冪（1〜64）だけを生成した。`new(0)` は要求も配送もしない予算になる |
| S7 | 曖昧 | Pekko のコメントは `Long.MaxValue` を「事実上無制限」（RS §3.17）と書くが、要素ごとに 1 ずつ減らす。fraktor も同じく飽和の後に減らす | `ActorGraphInterpreter.scala:458, 589-591`、`boundary_demand.rs:45-62` | 原典どおり。「無制限」を固定値として扱う実装に変えると原典から外れる。PBT が `i64::MAX` を含む要求列でこれを確かめる |
| S8 | 曖昧 | 要求数が 1 未満のとき、Pekko は段を取り消して失敗させる。fraktor の domain は `Err(NonPositiveRequest)` を返して状態を変えない | `ActorGraphInterpreter.scala:585-587`、`boundary_demand.rs:45-48` | 段の失敗への写しは実行時側の責務。本件では実行時側の写しを確かめていない（要確認） |

## 4. `no_std` と再入

| ID | 区分 | 内容 | 一次根拠 | 影響と要判断点 |
|---|---|---|---|---|
| N1 | 落とし穴 | 追加した PBT は `std` の試験 crate（`fraktor-actor`・`fraktor-stream-kernel` の `tests/`）に置いた。対象の `ConsistentHash`・`InputBufferBudget`・`BoundaryDemand` は `no_std`（`alloc`）の型で、試験は `std` 上でしか走らない | 各 crate の `Cargo.toml` | `thumbv7em` での挙動は既存の `kernel-no-std` ジョブの範囲で、PBT は見ない |
| N2 | 落とし穴 | 3 つの型は値型か不変の構造で、ロックもコールバックも持たない。再入とロック中のドロップの危険は無い | `consistent_hash.rs`（`&self` から新しい値を返す）、`input_buffer_budget.rs`（`Copy`） | 再入の危険があるのは実行時の `BatchingActorInputBoundary` が `Subscription::request` を呼ぶ箇所（`batching_actor_input_boundary.rs:104-106`）で、本件の範囲外 |
