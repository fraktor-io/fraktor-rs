# `fraktor-actor-kernel-domain` の責務境界（DDD のドメイン層）と kernel の全量棚卸し（#2163 段 1）

[English](./kernel-domain-ddd-boundary.md) | 日本語

`fraktor-actor-kernel-domain` は、Lean の検証のために判定を抜き出して置く場所ではない。DDD のドメイン層であり、そこに置くドメインオブジェクトを Lean の検証にも使う（オーナー 2026-12-09）。この文書は次の3つを決める。

1. どの型を `fraktor-actor-kernel-domain` に置き、どの型を `fraktor-actor-kernel` に残すかの基準。
2. `crates/fraktor-actor-kernel/src/` の全ファイルを、この基準で分けた棚卸し。
3. 移設を小さな PR に分けた順序（Wave）と、各 Wave で一緒に作る Lean 4 の証明。

この段では製品コードを動かさない。棚卸しの `file:line` は main の `470039464` で取った。

## 1. 前提にするオーナーの指示

| 指示 | この文書での扱い |
|---|---|
| kernel-domain は DDD のドメイン層で、ドメインオブジェクトを Lean の検証でも使う | 2 節の配置基準の一次基準にする |
| まずドメインプリミティブとしての VO を移し、エンティティがあればそれも移す | 5 節の Wave は VO から始め、エンティティ（`SystemLifecycle`）を W4 に置く |
| ドメインサービスを作るには事前のオーナー承認が要る | 2.4 節の規則にする。候補は 6 節に分け、Wave に入れない |
| 移すドメインファイルには必ず Lean 4 の証明をセットにする（#2164） | 2.5 節の規則にする。各 Wave に定理案を書く |

## 2. 配置基準

### 2.1 kernel-domain に置くもの

次の条件を全部満たす型と、その型のメソッドを置く。

- アクターモデルのドメインの概念を表す。値オブジェクト（VO）か、純粋なエンティティである。
  - VO は、同一性を持たず、値で比べる型である。生成のときに不変条件を確かめ、壊れた値を作らせない（ドメインプリミティブ）。
  - 純粋なエンティティは、状態遷移の規則を自分のメソッドに持つ型である。状態を `&mut self` で変えるが、ロックもアトミックも持たない。並行の制御は持ち主（kernel）がする。
- 不変条件か判定（条件分岐・状態遷移・優先順位・数値の境界）を1つ以上持ち、それを Lean 4 で定理にできる。
- `no_std` で、依存する crate が無い（`scripts/check_crate_dependencies.py` の `KERNEL_DOMAIN: set()`）。使えるのは `core` だけで、今は `alloc` も使わない（`alloc` を使ってよいかは 7 節の判断 B）。
- 内部可変性（`Cell`・`RefCell`・`spin::Once`・ロック・アトミック）、共有所有（`Arc`・`Weak`）、トレイトオブジェクト、閉包、`Future`・`Waker`、`TypeId` を持たない。
- 依存の向きは `fraktor-actor-kernel -> fraktor-actor-kernel-domain` の一方向だけにする。domain は kernel の型を名指ししない。

### 2.2 kernel に残すもの

- ランタイムの実行の仕組み：メールボックスの実行、ディスパッチャ、スケジューラ、タイマ、実行ホスト。
- 内部可変性・ロック・アトミック・並行の制御。`LockCell`・`SpinSync*`・`spin::Once`・`critical_section::Mutex` を持つ型。
- ポートとの連携。トレイト（拡張点・ポート）の定義と、トレイトオブジェクト・閉包を持つ型。
- 上の型を名指しする型。`ActorRef`・`AnyMessage`・`SystemMessage` を持つメッセージや封筒は、値の形をしていてもここに残る（4 節の「ランタイム依存」）。
- kernel 側のアダプタ。domain の型を公開型として包み、変換するだけの型（`receive_timeout_setting.rs` など）。

### 2.3 判定の順序

棚卸しでは、各ファイルを上から順に当てて最初に当たった分類にした。

1. `mod`・`use` だけのファイル → 配線（kernel 残置）。
2. `test_support/` → 試験支援（kernel 残置）。
3. 2.1 節で禁じたもの（内部可変性・アトミック・共有所有・`Future`・トレイトオブジェクト・閉包・トレイト定義）を持つ → ランタイム機構（kernel 残置）。`dyn Error` を返す `Error::source` と、`&dyn fmt::Display` の引数は数えない。
4. 3 に当たる型を、`use` か `crate::`・`super::` のパスで名指しする（推移的に繰り返す） → ランタイム依存（kernel 残置）。
5. 残りを、次の順で人が分けた：domain の型を包むアダプタ、`TypeId`・乱数源を使うもの、制御メッセージ・標識、判定を持たない VO、アクターモデルの外の汎用部品、判定を持たない失敗の値、`alloc` か port に依存する VO 候補、移設対象。

### 2.4 ドメインサービスは事前承認制

ドメインサービスとは、どの VO・エンティティにも属さない純粋な関数か、複数のドメインオブジェクトにまたがる操作を、独立した型か自由関数として置いたものである。

- オーナーの事前承認なしに kernel-domain へ置かない。棚卸しで見つけた候補は Wave に入れず、6 節に根拠を付けて並べる。
- 判定は、まずそれが属する VO・エンティティのメソッドにできないかを考える（リッチドメインモデル）。メソッドにできれば、ドメインサービスではない。
- 複数のドメインオブジェクトを入力に取って結果の値を決める関連関数（`PermitAcquireDecision::decide` などの `*Decision::decide`、`SingleChild::pick_from`）は、ドメインサービスと読むこともできる。この文書はこれを自動では移設対象に入れず、6.2 節で承認を求める。

### 2.5 Lean 4 の証明は必須（#2164）

- domain へ移すファイルには、同じ PR で Lean 4 の証明を付ける。証明は `sorry` を使わない。
- 証明は、Charon と Aeneas で domain の Rust から作った Lean（`tools/lean/targets/<Name>.json` の `extract.crate_dir = crates/fraktor-actor-kernel-domain`）に対して書く。手で書いた模型だけの証明では足りない。
- 判定を持たない型を移して、中身の無い定理を作らない（2.7 節）。
- コミットメッセージに、足した定理ごとに `Lean #<issue>：<定理名>` の行を書く（`lean-lines-howto.md` の 2 節）。

### 2.6 crate をまたぐ再エクスポートは禁止

- kernel と試験と `tools` の crate は、domain の型を定義の元のパス（`fraktor_actor_kernel_domain::<module>::<Type>`）で名指しする。kernel が domain の型を `pub use` で出し直すことはしない（CLAUDE.md の module-wiring の行）。
- domain の中の配線は、末端のモジュールの直属の親が `mod x; pub use x::X;` で出す形だけにする。domain のモジュールはフラットにせず、kernel と同じ境界の階層（`actor_ref`・`supervision`・`dispatch`・`executor` など）に分ける。

### 2.7 移し方の2つの形

kernel-domain の `lib.rs` は「利用者はこの crate を名指ししない」と書いている。2.6 節の禁止と合わせると、利用者が使う公開型はそのまま domain へ移せない。そこで移し方を2つに分ける。

| 形 | 使う場面 | やり方 | 前例 |
|---|---|---|---|
| 丸ごと | `pub(crate)`・`pub(super)` の型 | 型と試験を domain へ移し、kernel の呼び出し側を定義の元のパスに直す | `PoolDrainDecision`・`FatalDeliveryState` |
| 核の切り出し | 利用者が使う `pub` の型 | 判定と不変条件を持つ核を domain に置く。kernel の公開型は残し、核へ変換して委ねる | `receive_timeout_setting.rs`・`restart_limit.rs` |

核の切り出しは、同じ形の型が2つできる。公開型を domain へ丸ごと移し、利用者向けの再エクスポートで出す道もあるが、再エクスポートの定義はオーナーが後で決めることになっている。どちらにするかは 7 節の判断 A に挙げた。判断が出るまでは、核の切り出しで進める。

Address の段では、オーナー裁定 に従い、値と判定を kernel-domain へ移し、URI の分解と整形を kernel に置く。移設が承認された公開値オブジェクトは `fraktor_actor_kernel_domain::actor` が定義し、typed と typed testkit はそれを直接参照する。

判定を持たない VO（列挙だけ、包みだけ）は単独では移さない。それを使う判定を切り出す Wave で一緒に移す。

## 3. 今の kernel-domain と Lean のターゲット

| domain のファイル | 型 | Lean のターゲット | 証明の種類 |
|---|---|---|---|
| `event/logger_init_reply.rs`・`event/logger_init_verdict.rs` | `LoggerInitReply`・`LoggerInitVerdict` | LoggerInit | 手書きの模型（`rust_paths` が空） |
| `executor/calling_thread_lock_decision.rs` | `CallingThreadLockDecision` | CallingThreadLock | 抽出 |
| `executor/fatal_delivery_state.rs` | `FatalDeliveryState` | FatalDelivery | 抽出 |
| `executor/permit_acquire_decision.rs` | `PermitAcquireDecision` | PermitAcquire | 手書きの模型（`rust_paths` が空） |
| `executor/pool_drain_decision.rs` | `PoolDrainDecision` | PoolDrain | 抽出 |
| `executor/termination_settle_decision.rs`・`termination_settle_input.rs` | `TerminationSettleDecision`・`TerminationSettleInput` | TerminationSettle | 抽出 |
| `receive_timeout/*` | `ReceiveTimeoutSetting`・`ReceiveTimeoutState`・`ReceiveTimeoutTask` | ReceiveTimeout | 抽出 |
| `routing/resizer_bounds.rs` | `ResizerBounds` | ResizerBounds | 手書きの模型（`rust_paths` が空） |
| `supervision/hook_outcome_resolution.rs` | `HookOutcomeResolution` | HookOutcomeResolution | 抽出 |
| `supervision/restart_history.rs`・`retry_limit.rs` | `RestartHistory`・`RetryLimit` | RestartHistory | 抽出（crate 全体） |

domain の全ファイルにターゲットがある。ただし LoggerInit・PermitAcquire・ResizerBounds の3つは、domain の Rust から作った Lean ではなく、手で書いた模型に対する証明である。2.5 節の規則では足りないので、抽出への切り替えを #2164 の残りとして追う（この文書の Wave とは別）。

kernel の中に、抽出で証明済みのターゲットが4つある。FraktorBits（`collections/frequency_sketch/bits.rs`）、ChildSelection（`actor/actor_ref/` の4ファイル）、RoundUp（`actor/scheduler/round_up.rs`）、TokenBucket（`timing/token_bucket/token_bucket_value.rs`）である。BoundedPushWait は kernel の `push_timeout.rs` と `push_wait_decision.rs` を手書きの模型で証明している。FraktorBits は汎用部品（判断 C）、ほかは 5 節と 6 節の候補にした。

## 4. 棚卸しの方法と集計

`crates/fraktor-actor-kernel/src/` の `.rs` は 718 ファイルある。うち試験（`*_test.rs` と `tests/` の下）は 211 ファイルで、試験はその対象のファイルと同じ判定に従う（対象が移れば一緒に移す）。残りの 507 ファイルを 8 節の表に1行ずつ載せた。

分け方は 2.3 節の順で、1〜4 は台本で機械的に、5 は人が決めた。台本は、ファイルごとに型の定義の行、禁じた構文の有無、`use`・`crate::`・`super::` で名指しする kernel の型を取り出し、ランタイム依存を不動点まで広げる。コメントの中の名指しは数えない。同じ名前の型が複数のファイルにあるとき（`Message`・`Payload`・`Guardian` など 17 の名前）は、`use` のパスに出るモジュール名で定義の元を選んだ。名前が重なるファイルを名指しするランタイム依存の 25 行は、人が読んで依存が本物であることを確かめた。

| 分類 | ファイル数 | 判定 |
|---|---:|---|
| ランタイム機構 | 205 | kernel 残置 |
| ランタイム依存 | 84 | kernel 残置 |
| 配線 | 61 | kernel 残置（子が移る Wave で配線を直す） |
| 汎用部品 | 50 | 要オーナー判断 C |
| VO 候補（alloc） | 27 | 要オーナー判断 B |
| 失敗の値 | 20 | kernel 残置 |
| VO（判定なし） | 14 | kernel 残置（判定を切り出す Wave で一緒に移す） |
| 制御メッセージ・標識 | 14 | kernel 残置 |
| 試験支援 | 9 | kernel 残置 |
| kernel 側アダプタ | 3 | kernel 残置 |
| VO（移設対象） | 10 | 移設対象 W1・W3・W4・W5 |
| エンティティ（移設対象） | 1 | 移設対象 W4 |
| VO（6.2 待ち） | 3 | 要オーナー判断 6.2（W2） |
| ドメインサービス候補 | 3 | 要オーナー判断 6.2（W1b・W2）・E |
| VO・エンティティ（判断 D 待ち） | 2 | 要オーナー判断 D（W6） |
| VO 候補（port） | 1 | 要オーナー判断 D |
| 合計 | 507 | |

「ランタイム機構」の中にも、ロックの外へ出せる純粋な判定が埋まっていることがある。この棚卸しはファイルの単位で分けたので、そうした判定を全部は拾っていない。拾ったものは `supervisor_strategy.rs:61` の `restart_on_exception` と `:69` の `default_directive` で、W3 で `FailureKind` のメソッドとして移す。

## 5. 段階移設の Wave

各 Wave は1本の PR にする。どの Wave も、kernel の公開 API を変えない。各 Wave で共通にする作業は次のとおり。

- 新しい domain のファイルに Apache-2.0 のヘッダを付ける。原典の帰属は `docs/design/issue-206-file-origin.tsv` に行を足さず、ヘッダで示す。
  - `tools/license-headers/check_changed_origins.py:134-143` は、base の一覧に無い path の行を足すと `manifest-row-added` で落とす。domain の新しいパスの行は足さないし、既存の行のパスを domain のパスへ書き換えることもしない（書き換えも、base に無い path の行を足したことになる）。
  - 同じ台本は、git が移動と判定したファイル（`-M`）について、base のヘッダにあった原典の表示が残っていることを確かめ、新しいファイルについて、分類が求める第三者の表示がヘッダにあることを確かめる。丸ごと移すファイルは、元のヘッダの表示をそのまま持っていく。
  - 核の切り出しで kernel の元のファイルを残すときは、その既存の行も変えずに残す。
  - 核の切り出しでは、domain のファイルは git の移動ではなく新しいファイルになる。そのため、切り出し元の kernel のファイルのヘッダにある著作権・帰属の表示を、切り出し先の domain のファイルのヘッダへ原文どおり写す（`docs/design/issue-206-license-policy.md:104-106`、Apache-2.0 第 4 条 (c)）。たとえば W1 の `push_timeout.rs` から切り出すなら、ASF の表示、`This file is part of the Apache Pekko project, which was derived from Akka.`、`Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>`、`This file has been modified from the Apache Pekko original.` の各行を、元の順のまま写す。切り出し元に第三者の著作権表示（一覧の `第三者の表示` の列に出ているもの）があれば、それも原文どおり写す。
- 試験（`*_test.rs`）を型と一緒に domain へ移す。kernel の呼び出し側は定義の元のパスで import する。
- `tools/lean/targets/<Name>.json` の該当ターゲットの `rust_paths` と `extract`（`crate_dir`・`start_from`・`cargo_args`）を domain に向け、Charon と Aeneas で生成物を作り直す。手元の Lean は `heavy-queue run --kind lean` で包む。
- RestartHistory のターゲットは `start_from` を持たず、kernel-domain の crate 全体（`rust_paths: crates/fraktor-actor-kernel-domain/*`）を抽出する。domain にファイルを足すと、どの Wave でも `tools/lean/RestartHistory/Types.lean`・`Funs.lean` などの生成物が変わる。そのため Wave は1本ずつ順にマージし、並べて開かない。
- 振る舞いは変えないので、既存の `.qnt` と MBT は、Rust のパスの書き換えだけで通るはずである。通らなければ、その Wave で直す。

下の表の「名前が出るファイル」は、移す型の名前が `grep -rlw` で現れるファイルの数で、`470039464` で数えた。kernel の外の crate は公開型の名前の一致で、核の切り出しでは書き換えない。

| Wave | 対象 | 形 | Lean のターゲット | 名前が出るファイル（kernel／tools／ほかの crate） | 先に要るもの |
|---|---|---|---|---|---|
| W1 | `PushTimeout` | 核の切り出し | BoundedPushWait に抽出を足す | 17／1／12 | なし |
| W3 | `Directive`・`FailureKind`・`RestartWindow` と既定の判定 | 核の切り出し | 新規 DefaultDecider、RestartHistory に追加 | 31／1／48 | なし |
| W4 | `SystemLifecycle`・`EndStage`・`UserGuardianSenderGeneration` | 丸ごと | 新規 SystemLifecycle | 12／0／（名前の重なりだけ） | なし |
| W5 | `CapacityLimit`・`Throughput`・`ThroughputDeadline`・`Scope` | 核の切り出し | 新規 DispatchSettings・Deploy | 28／10／20 | なし |
| W1b | `PushWaitDecision` | 丸ごと | BoundedPushWait を抽出に切り替え | 5／1／0 | 6.2 の承認 |
| W2 | `ActorUid`・`UidSelector`・`ParentCell`・`SingleChild` | 丸ごと | ChildSelection（抽出元を domain へ） | 10／3／0 | 6.2 の承認 |
| W6 | `TokenBucket`・`TokenBucketError` | 核の切り出し | TokenBucket（抽出元を domain へ） | 5／8／2 | 判断 D |

オーナーの承認なしに着手できるのは W1・W3・W4・W5 の 11 ファイル（VO 10、エンティティ 1）である。

### W1：押し込みの時間切れ（PushTimeout）

- `actor/dispatch_settings/push_timeout.rs:34` の `PushTimeout` の核を `fraktor_actor_kernel_domain::dispatch::push_timeout` に置く。`from_signed_nanos`・`resolve`・`is_immediate` は `PushTimeout` 自身のメソッドなので、ドメインサービスではない。
- BoundedPushWait は今、手書きの模型を証明している（`rust_paths` が空）。W1 では domain から作った Lean を足し、`PushTimeout` の6定理（`negative_nanos_is_infinite`・`zero_nanos_is_immediate`・`positive_nanos_is_finite`・`bounded_capacity_id_always_immediate`・`explicit_setting_wins`・`unset_falls_back_to_default`）を生成された関数について証明し直す。`decide` の7定理は W1b まで模型のまま残す。
- 抽出に切り替えられることは確かめていない。`PushTimeout::Finite` は `core::time::Duration` を持ち、Aeneas が扱う形は RoundUp の `CoreTime.lean` にある。W1 の着手のときに、まず抽出が通ることを確かめる。
- 最初の Wave に選んだ理由は2つある。模型の定理が既にそろっていること、#1512（`470039464`）で入ったばかりで、ほかの作業と競合しにくいことである。

### W3：監督の既定の判定

- `Directive`（`actor/supervision/directive.rs:32`）、`FailureKind`（`failure_kind.rs:27`）、`RestartWindow`（`restart_window.rs:30`）の核を `fraktor_actor_kernel_domain::supervision` に置く。
- `supervisor_strategy.rs:69` の `default_directive` を `FailureKind::default_directive` に、`:61` の `restart_on_exception` のうち `FailureKind` から `Directive` を決める部分を `FailureKind::exception_directive` にする。`FailureCause` を読む部分は kernel に残す。どちらも `FailureKind` のメソッドなので、ドメインサービスではない。
- `Directive` は判定を持たないが、`FailureKind` のメソッドの結果の値なので一緒に移す（2.7 節）。`Directive` だけの定理は作らない。
- `RestartWindow::duration`（ミリ秒への切り捨てと `i32::MAX` ミリ秒の上限）は、domain の `RestartHistory::request_permission` に渡す窓を作る判定なので、RestartHistory のターゲットに定理を足す。
- 定理案：`default_directive_message_handling_restarts`・`default_directive_stops_lifecycle_failures`・`default_directive_non_exception_escalates`・`exception_directive_restarts_every_exception`・`window_truncated_to_millis`・`window_capped_at_i32_max_millis`・`unbounded_has_no_window`。

### W4：システムのライフサイクル（エンティティ）

- `executor/guardian/system_lifecycle.rs:74` の `SystemLifecycle` は、ガーディアンへの通知と停止、終了の予約と順序、致命的な配達の扱いの状態遷移を `&mut self` のメソッドで持つ、純粋なエンティティである。executor の状態の欄（`executor_value.rs:924`）として持たれ、自分はロックを持たない。既に domain の `FatalDeliveryState` を使っている。
- `executor/end_stage.rs:39` の `EndStage`（`TerminationOrder` に沿って次の段へ進む状態遷移）と `user_guardian_sender_generation.rs:19` の世代（`matches`）を一緒に移す。全部 `pub(super)` なので丸ごと移す。
- 定理案は、読んだ本体（`end_stage.rs:58-82`、`system_lifecycle.rs:123-308`）に合わせた。
  - `end_stage_reaches_finish`：どちらの順序でも、`first` から高々6回の `next` で `Finish` に着き、その次は `None` になる。
  - `user_first_runs_hooks_before_system_branch`：`UserFirst` では `Hooks` が `SystemBranch(AfterHooks)` より前に来る。
  - `system_first_never_runs_hooks`：`SystemFirst` では `Hooks` を通らない。
  - `mark_told_returns_previous`：`mark_told` は前の値を返し、2回目は `true` を返す。
  - `begin_stopping_user_guardian_once`・`begin_stopping_system_guardian_once_and_marks_down`・`take_deferred_completion_once`・`claim_boundary_close_once`・`clear_reservation_clears_end_request`。
  - `advanced_generation_does_not_match`：`u64::MAX` 未満の世代で、`advance` の後は元の世代と一致しない。
- `executor/timing/clock_generation.rs` と `scatter_gather_timeout_key.rs` は判定を持たないので移さない。

### W5：ディスパッチと配置の設定の VO

- `CapacityLimit`（`from_count`・`bound`・`allows`）、`Throughput`（0 を 1 に直す `new`）、`ThroughputDeadline`（1ms 未満を退ける `new`、飽和する `from`）の核を `fraktor_actor_kernel_domain::dispatch` に、`Scope::with_fallback` の核を `fraktor_actor_kernel_domain::deploy` に置く。
- 定理案：`from_count_zero_is_unlimited`・`bound_of_from_count_positive`・`allows_iff_below_bound`・`unlimited_allows_all`・`new_zero_is_one`・`messages_is_positive`・`new_rejects_below_one_milli`・`new_accepts_from_one_milli`・`from_saturates`・`with_fallback_local_keeps`・`no_scope_given_defers`。
- `MailboxDefinition` はコンストラクタだけで判定を持たないので移さない。同じ形の `MessagePriority`（`i32` の包み）も移さない。

### W1b・W2：6.2 の承認の後

- W1b は `PushWaitDecision` を丸ごと移し、BoundedPushWait の `decide` の7定理を抽出に切り替える。`decide` は `Duration::as_nanos`（`u128`）で比べるので、抽出が通るかは着手のときに確かめる。
- W2 は `actor/actor_ref/` の4ファイルを `fraktor_actor_kernel_domain::actor_ref` に丸ごと移し、ChildSelection の抽出元を domain に向ける。ChildSelection の 14 定理は4ファイルを1つのターゲットで抽出しているので、`SingleChild` だけを残して3ファイルを先に移すことはしない。

### W6：トークンバケット（判断 D の後）

- `TokenBucket` は、残りのトークンと最後の時刻を持つエンティティである。今は `fraktor-actor-port` の `Clock` トレイトを型引数に取るので、domain に移せない。
- 判断 D で「時刻を `now: i64` の引数で受ける形にする」が認められたら、核を `fraktor_actor_kernel_domain::timing::token_bucket` に置き、TokenBucket の既存の定理（`offer_step`・`offer_qnt_invariants` など）を domain から作った Lean で通す。`new` の検査（`token_bucket_value.rs` の負の容量と 0 以下の周期を退ける分岐）に `new_rejects_negative_capacity`・`new_rejects_non_positive_period` を足す。

### Wave の外に残るもの

- `alloc` に依存する VO 候補（`ActorPath`・`Address`・`UriParts`・`ChildNames`・`SchedulerSettings`・`MailboxRequirement`・`MailboxSemantics` など 27）は、判断 B の後に Wave を足す。中でも `ActorPath`・`Address`・`UriParts` は、パスの字句の検証を持つアクターモデルの中核の VO で、最優先の候補である。
- 汎用部品（collections・bytes・text・io/dns・pretty_duration の 50）は判断 C の後に決める。

## 6. オーナーの事前承認が要る候補（ドメインサービス）

### 6.1 `actor/scheduler/round_up.rs`（自由関数）

- `round_up`・`wheel_deadline_for_ticks`・`wheel_deadline_rounded`・`fixed_rate_next_deadline` は、どの型にも属さない自由関数で、ティックの長さと遅延の2つの値にまたがる。2.4 節の定義ではドメインサービスに当たる。RoundUp のターゲットで抽出の証明が済んでいる。
- 案は2つある。
  - 案1（推奨）：ティックの長さを VO（たとえば `TickDuration`）にし、4つの関数をそのメソッドにする。ドメインサービスを作らずに済む。
  - 案2：`fraktor_actor_kernel_domain::scheduler` にドメインサービスとして置く。
- どちらも承認が出るまで移さない。

### 6.2 複数の入力から結果の値を決める関数（`decide`・`pick_from`）

- `PushWaitDecision::decide`（`dispatch/push_wait_decision.rs:43`）は、容量・空きの有無・`PushTimeout`・経過時間・待てるか・上限の6つの入力から結果を決める。`SingleChild::pick_from`（`actor/actor_ref/single_child.rs`）は、`ParentCell`・2つの `ActorUid`・`UidSelector` の4つから結果を決める。どちらも結果の型の関連関数だが、複数のドメインオブジェクトにまたがる判定なので、ドメインサービスと読むこともできる。
- 今の kernel-domain の `PermitAcquireDecision`・`PoolDrainDecision`・`TerminationSettleDecision`・`CallingThreadLockDecision` も同じ形で、既に入っている。
- 案は2つある。
  - 案1（推奨）：結果の値の生成関数とみなし、VO の一部として移す。既存の4つと揃い、W1b と W2 をそのまま進められる。
  - 案2：ドメインサービスとみなす。W1b と W2 は個別の承認を待ち、既存の4つも形を決め直す。
- 承認が出るまで、W1b と W2 は Wave の順に入れない。

## 7. オーナーの判断が要る論点

| 記号 | 論点 | 推奨と理由 | 判断が出るまでの扱い |
|---|---|---|---|
| A | 公開型の移し方。核の切り出しか、丸ごと移して利用者向けに再エクスポートするか | 当面は核の切り出し。再エクスポートの定義はオーナーが後で決めることになっていて、それを待たずに進められる | W1・W3・W5・W6 は核の切り出しで書く |
| B | domain で `extern crate alloc`（`String`・`Vec`）を使ってよいか | 使う方向で検討する。`ActorPath`・`Address` などの中核の VO が `alloc` を要る。`Cargo.toml` の依存は増えないが、Aeneas が `String` を扱えるかを試作で確かめてから決める | 27 ファイルは kernel 残置 |
| C | 汎用部品（Pekko の `util`・`io` に当たる collections・bytes・text・io/dns・pretty_duration の 50 ファイル）の置き場所。kernel-domain か、別の domain crate か、kernel 残置か | kernel 残置を推奨する。アクターモデルのドメインの概念ではなく、kernel-domain の凝集を下げる。FraktorBits は kernel からの抽出のまま証明できている | 50 ファイルは kernel 残置 |
| D | port の型（`Clock` と時刻）に依存する値を、domain で整数か `core::time::Duration` に直して受けてよいか | 認める方向。時刻を引数で受ければ判定は純粋になり、TokenBucket の証明も domain から作れる | `TokenBucket`・`EventOrigin` などは kernel 残置 |
| E | 6.1 節の `round_up.rs` を VO のメソッドにするか、ドメインサービスにするか | 案1（VO のメソッド） | kernel 残置 |

## 8. 全量棚卸し表

列の意味は次のとおり。

- ファイル:行：最初の型の定義の行。型の無いファイルは 1 行目。
- 分類：2.3 節の分類。
- 判定：移設対象（Wave）、kernel 残置、要オーナー判断（6.2 節か 7 節の記号）。
- 移設先：domain のモジュールのパス。
- 影響 crate：型の名前が `grep -rlw` で `crates/` と `tools/` に現れる場所（`470039464` で数えた上限）。`pub(crate)`・`pub(super)` の型は、ほかの crate の一致を名前の重なりとして外した。核の切り出しは kernel の公開 API を変えないので、ほかの crate のコードは書き換えない。
- Lean：ターゲットと定理案。
- 理由：残す理由か、移し方の形。

### 8.1 `src/` と `kernel/` 直下（18 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/bytes.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/dispatch.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/event.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/execution_host.rs:1` | 関数のみ | ランタイム機構 | kernel 残置 | — | — | — | 実行ホストの境界（panic の捕捉）で、port の型に依存する |
| `crates/fraktor-actor-kernel/src/kernel/executor.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/id_allocator.rs:32` | `IdAllocator` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/io.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/message.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/pattern.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/routing.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/sync.rs:45` | `Arc`、`Arc`、`Weak`、`Weak` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/tests.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/text.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/timing.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/lib.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |

### 8.2 `kernel/actor`（93 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs:73` | `ActorContext`、`RunningRestore` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_creation_error.rs:39` | `ActorCreationError` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`configuration_exception` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_identity.rs:28` | `ActorIdentity` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_killed_exception.rs:27` | `ActorKilledException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_not_found.rs:33` | `ActorNotFound` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_path.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_selection.rs:53` | `SelectionPathElement`、`ActorSelectionMessage`、`ActorSelectionInner`、`ActorSelection` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_trait.rs:45` | `BeforeInstallToken`、`DeliveryToken`、`Actor` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/address.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/all_dead_letters.rs:28` | `AllDeadLetters` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/any_dead_letter.rs:32` | `AnyDeadLetter` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs:32` | `Frame`、`Running`、`BehaviorStack` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/configuration_exception.rs:37` | `ConfigurationException` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`error_cause` |
| `crates/fraktor-actor-kernel/src/kernel/actor/current_state.rs:25` | `CurrentState` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/custom_router_config.rs:31` | `CustomRouterConfig` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/dead_letter_value.rs:31` | `DeadLetter` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/dead_letter_log_limit.rs:29` | `DeadLetterLogLimit` | VO（判定なし） | kernel 残置 | — | — | — | 設定の列挙で判定を持たない（数え方の判定はランタイムの listener にある）。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/dead_letter_settings.rs:48` | `DeadLetterSettings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/dead_letter_suppression.rs:31` | `DeadLetterSuppression` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/dead_letters_shared.rs:67` | `DeadLettersShared` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/death_pact_exception.rs:32` | `DeathPactException` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/debug_settings.rs:29` | `DebugSettings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/diagnostic_actor_adapter.rs:38` | `DiagnosticActorAdapter` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/diagnostic_actor_logging.rs:40` | `DiagnosticActorLogging` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/dropped.rs:33` | `Dropped` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/from_config.rs:34` | `FromConfig` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs:73` | `StateFunction`、`PlainTransitionHandler`、`ViewTransitionHandler`、`TransitionHandler`、`ListenerTerminated`、`Fsm` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_construction.rs:40` | `InitialTransition` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_log_entry.rs:29` | `FsmLogEntry` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_log_reader.rs:31` | `SharedEntries`、`FsmLogReader` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_logging.rs:34` | `LogRecorder` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_state.rs:28` | `UnhandledFunction`、`FsmStateParts`、`UnhandledChange`、`FsmState` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_stop_reason.rs:29` | `FsmStopReason` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timeout.rs:28` | `FsmTimeout` | VO（判定なし） | kernel 残置 | — | — | — | 時間の列挙で判定を持たない。使う判定は FSM のランタイム（`fsm.rs`）に埋まる。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs:39` | `TimerFlushGuard` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs:23` | `FsmTimerMode`、`FsmTimerMark` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transform_helper.rs:33` | `FsmTransformHelper` | ランタイム機構 | kernel 残置 | — | — | — | 閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs:37` | `TerminationHandler`、`Termination` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/fsm_view.rs:140` | `FsmTimerEntry`、`FsmTimerOp`、`FsmTimerState`、`FsmView` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/function_ref.rs:51` | `FunctionRef` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/group_router_config.rs:31` | `GroupRouterConfig` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/identify.rs:27` | `Identify` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/illegal_state_exception.rs:34` | `IllegalStateException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/influence_receive_timeout_timer_msg.rs:26` | `InfluenceReceiveTimeoutTimerMsg` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`timer_msg_header` |
| `crates/fraktor-actor-kernel/src/kernel/actor/invalid_actor_name_exception.rs:32` | `InvalidActorNameException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/invalid_message_exception.rs:31` | `InvalidMessageException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/kill.rs:26` | `Kill` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging.rs:24` | `Mdc` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging_settings.rs:33` | `LoggingSettings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`log_level`、`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/not_influence_receive_timeout.rs:27` | `NotInfluenceReceiveTimeout` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/not_influence_receive_timeout_timer_msg.rs:27` | `NotInfluenceReceiveTimeoutTimerMsg` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`not_influence_receive_timeout` |
| `crates/fraktor-actor-kernel/src/kernel/actor/poison_pill.rs:30` | `PoisonPill` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`dead_letter_suppression` |
| `crates/fraktor-actor-kernel/src/kernel/actor/pool_kind.rs:28` | `PoolKind` | VO（判定なし） | kernel 残置 | — | — | — | 設定の種類を並べた列挙で判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/props.rs:37` | `ActorFactory`、`Props`、`EmptyActor` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/provider_selection.rs:53` | `ProviderSelection` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/receive.rs:30` | `Receive` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs:27` | `ReceiveTimeout` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout_setting.rs:31` | `ReceiveTimeoutSetting` | kernel 側アダプタ | kernel 残置 | — | — | — | 既存の domain `receive_timeout::ReceiveTimeoutSetting` を公開型として包む kernel 側の変換（`to_domain`・`from_domain`）。判定は domain 側にあり ReceiveTimeout ターゲットが受け持つ |
| `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout_state.rs:29` | `ReceiveTimeoutState` | kernel 側アダプタ | kernel 残置 | — | — | — | 既存の domain `ReceiveTimeoutState` の kernel 側アダプタ。判定は domain 側 |
| `crates/fraktor-actor-kernel/src/kernel/actor/register_termination_hook.rs:23` | `RegisterTerminationHook` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/resolve_one_error.rs:38` | `ResolveOneError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/resolve_one_future.rs:40` | `ResolveOneFuture` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_identity`、`actor_ref_value`、`actor_selection`、`ask_error`ほか |
| `crates/fraktor-actor-kernel/src/kernel/actor/router_config.rs:49` | `RouterConfig` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler_settings.rs:40` | `SchedulerSettings` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。`check_max_delay` の判定を持つ。判断 B が通れば候補（定理案：`max_delay_rejects_over_wheel_span`） |
| `crates/fraktor-actor-kernel/src/kernel/actor/setup.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/shared_trampoline.rs:36` | `SharedTrampoline`、`SharedState`、`SharedGuard` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/actor/stash_overflow_exception.rs:35` | `StashOverflowException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/state_timeout.rs:24` | `StateTimeout` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/status.rs:35` | `Status`、`StatusRepr` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/subscribe_transition_call_back.rs:25` | `SubscribeTransitionCallBack` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/suppressed_dead_letter.rs:39` | `SuppressedDeadLetter` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/terminated.rs:35` | `Terminated` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/termination_hook.rs:24` | `TerminationHook` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/termination_hook_done.rs:24` | `TerminationHookDone` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/entry.rs:24` | `TimerEntry` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/mode.rs:23` | `TimerMode` | VO（判定なし） | kernel 残置 | — | — | — | 時間の列挙で判定を持たない。使う判定はランタイムのタイマ（`timer_scheduler_impl.rs`）に埋まる。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/msg_header.rs:25` | `TimerMsgHeader` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`timer::owner_id` |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/owner_id.rs:27` | `TimerOwnerId` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/scheduler.rs:29` | `TimerScheduler` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/timer/scheduler_impl.rs:38` | `NotInfluenceCheck`、`TimerSchedulerImpl` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/transition.rs:25` | `Transition` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/unhandled_message.rs:29` | `UnhandledMessage` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/unsubscribe_transition_call_back.rs:25` | `UnsubscribeTransitionCallBack` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/actor/unsupported_operation_exception.rs:33` | `UnsupportedOperationException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/watch_notice.rs:34` | `WatchNotice` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |

### 8.3 `kernel/actor/actor_path`（2 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_path/actor_path_value.rs:36` | `ActorPath`、`PathCode` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。アクターのパスの検証（`find_invalid_path_element_char_position` など）を持つ中核の VO。判断 B が通れば最優先の候補（定理案：`valid_element_chars_accepted`・`invalid_char_position_is_first`） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_path/root_actor_path.rs:34` | `RootActorPath` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |

### 8.4 `kernel/actor/actor_ref`（8 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs:57` | `ActorRefKind`、`ActorRef` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_uid.rs:26` | `ActorUid` | VO | 要オーナー判断 6.2（W2） | `fraktor_actor_kernel_domain::actor_ref::actor_uid` | fraktor-actor-kernel、tools/lean | ChildSelection（抽出元を kernel-domain へ）：`get_eq`・`admits_eq`・`one_incarnation` | 丸ごと（crate 内）。ChildSelection は4ファイルを1つのターゲットで抽出するので、`SingleChild` と一緒に 6.2 を待つ |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/creator_key.rs:25` | `CreatorKey` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/endpoint.rs:31` | `SystemRoute`、`RoutedBoundary`、`GatedBoundary`、`DeadLettersEndpoint`、`Endpoint`、`WeakEndpoint` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/parent_cell.rs:27` | `ParentCell` | VO | 要オーナー判断 6.2（W2） | `fraktor_actor_kernel_domain::actor_ref::parent_cell` | fraktor-actor-kernel、tools/lean | ChildSelection：`from_current_eq`・`sees_children_eq`・`from_current_sees` | 丸ごと（crate 内）。`SingleChild` と一緒に 6.2 を待つ |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/single_child.rs:27` | `SingleChild` | ドメインサービス候補 | 要オーナー判断 6.2（W2） | `fraktor_actor_kernel_domain::actor_ref::single_child` | fraktor-actor-kernel、tools/lean | ChildSelection：`pick_eq`・`pick_any_eq`・`pick_from_eq`・`other_uid_reaches_nobody`・`terminated_reaches_nobody` | 4 つの入力にまたがる `pick_from`（6.2 節） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/uid_selector.rs:29` | `UidSelector` | VO | 要オーナー判断 6.2（W2） | `fraktor_actor_kernel_domain::actor_ref::uid_selector` | fraktor-actor-kernel、tools/lean | ChildSelection：`from_raw_eq`・`any_eq`・`hash_zero_is_any` | 丸ごと（crate 内）。`SingleChild` と一緒に 6.2 を待つ |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/weak_actor_ref.rs:37` | `WeakActorRef` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`endpoint` |

### 8.5 `kernel/actor/actor_system`（48 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_name_arg.rs:32` | `ActorNameArg` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_name_arg_seal.rs:24` | `ActorNameArgSeal` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_blocking.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_dispatchers.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_fsm_timers.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_guardians.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_selection.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:92` | `ActorSystem` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/async_drive.rs:32` | `DriveControl`、`DriveTurn`、`DrivenSystem` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak）、Future/Waker、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/configuration.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/actor_system_terminate_reason.rs:26` | `ActorSystemTerminateReason` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`reason` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/cluster_downing_reason.rs:26` | `ClusterDowningReason` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`reason` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/cluster_join_unsuccessful_reason.rs:26` | `ClusterJoinUnsuccessfulReason` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`reason` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_config.rs:57` | `CoordinatedShutdownConfig` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`cluster_downing_reason`、`cluster_join_unsuccessful_reason` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_error.rs:32` | `CoordinatedShutdownError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_future.rs:35` | `RunOutcome`、`Slot`、`CoordinatedShutdownFuture` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、Future/Waker、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_id.rs:47` | `CoordinatedShutdownId` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_settings.rs:57` | `CoordinatedShutdownSettings`、`PhaseSort` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_settings_error.rs:30` | `CoordinatedShutdownSettingsError` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`configuration_exception` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_value.rs:55` | `ShutdownLog`、`CoordinatedShutdown`、`Input`、`ActivePhase`、`DrivingGuard`、`StartedTask`、`TaskPanicked`、`Verdict`、`Driver`、`Shared`、`TaskWaker` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、Future/Waker、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/reason.rs:28` | `Reason` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_phase.rs:27` | `ShutdownPhase` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_phase_config.rs:30` | `ShutdownPhaseConfig` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_reason_override.rs:28` | `ShutdownReasonOverride` | VO（判定なし） | kernel 残置 | — | — | — | 設定の欄を並べた値で判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_task.rs:32` | `TaskFuture`、`TaskFactory`、`TaskState`、`ShutdownTask` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、Future/Waker、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/task_registry.rs:36` | `TaskRegistry`、`Registered` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/termination_watcher.rs:39` | `Waiting`、`Waiter`、`Watched`、`TerminationWatcher` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、Future/Waker、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/coordinated_shutdown/unknown_reason.rs:26` | `UnknownReason` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`reason` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/fatal_error_settings.rs:32` | `FatalErrorSettings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/invalid_actor_system_name_exception.rs:32` | `InvalidActorSystemNameException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/logging_filter_start_tests.rs:1` | 関数のみ | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/platform.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/pre_restart_exception_tests.rs:56` | `RecordedError`、`RecordedErrors`、`RecordingSink`、`Guardian`、`Escalating`、`Failing`、`AllForOneGuardian`、`Leaf`、`RefusingHookParent`、`FailingPreRestartSibling` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/rejected_execution_exception.rs:32` | `RejectedExecutionException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/settings.rs:50` | `Settings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_system_setup` |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/signal_waker.rs:31` | `SignalWaker` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/stage4b_tests.rs:60` | `Log`、`RecordedEvent`、`RecordedEvents`、`Worker`、`Parent`、`LateStarter`、`WaitsForItsChild`、`Leaf`、`KeepsItsChild`、`CreatesFromPreRestart`、`FailsPostRestart`、`RecordingSink` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/system_platform.rs:32` | `SystemPlatform` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/system_uid.rs:32` | `SystemUid` | ランタイム機構 | kernel 残置 | — | — | — | `draw` が乱数源を読む（外部環境）。値そのものは `i64` の包みで判定を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/terminate_and_run.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/termination_failure.rs:32` | `TerminationFailure` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/termination_future.rs:44` | `TerminationOutcome`、`TerminationSlot`、`TerminationFuture` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、Future/Waker |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/termination_wait_error.rs:36` | `TerminationWaitError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/wait_deadline.rs:42` | `WaitDeadline` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/wait_drivers.rs:50` | `WaitDrivers` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/weak_actor_system.rs:71` | `WeakActorSystem` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |

### 8.6 `kernel/actor/address`（5 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/address/actor_path_extractor.rs:31` | `ActorPathExtractor` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/address/address_from_uri_string.rs:24` | `AddressFromUriString` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/address/address_value.rs:34` | `Address` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。プロトコル・システム名・ホスト・ポートの順序を持つ中核の VO。判断 B が通れば候補（定理案：`ordering_is_lexicographic`） |
| `crates/fraktor-actor-kernel/src/kernel/actor/address/relative_actor_path.rs:26` | `RelativeActorPath` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/address/uri_parts.rs:28` | `UriParts`、`RelativeUriParts` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。URI の字句判定（`is_host`・`parse_port` など）。判断 B が通れば候補（定理案：`parse_port_in_range`・`is_ipv4_iff_four_octets`） |

### 8.7 `kernel/actor/deploy`（12 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/custom_router_registry.rs:28` | `RouterFactory`、`CustomRouterRegistry` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/default_resizer.rs:40` | `DefaultResizer` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`mailbox_status`、`resizer`、`routee` |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/deploy_error.rs:31` | `DeployError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/deploy_value.rs:40` | `Deploy` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/deployed_router.rs:35` | `DeployedRouter` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/deployer_value.rs:60` | `Deployer` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`custom_router_registry`、`default_resizer`、`deploy_value`、`deployed_router`ほか |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/deployment_section.rs:37` | `DeploymentSection` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/group_kind.rs:26` | `GroupKind` | VO（判定なし） | kernel 残置 | — | — | — | 設定の種類を並べた列挙で判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/number_of_instances.rs:30` | `NumberOfInstances` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/resizer_section.rs:23` | `ResizerSection` | VO（判定なし） | kernel 残置 | — | — | — | 設定の欄を並べた値で判定を持たない。判定は既存の domain `ResizerBounds` にある。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/router_selection.rs:63` | `RouterSelection` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/deploy/scope.rs:24` | `Scope` | VO | 移設対象 W5 | `fraktor_actor_kernel_domain::deploy::scope` | fraktor-actor-kernel、fraktor-actor、tools/syn-check | 新規 Deploy：`with_fallback_local_keeps`・`no_scope_given_defers` | 核の切り出し（公開型） |

### 8.8 `kernel/actor/dispatch_settings`（8 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs:28` | `CapacityLimit` | VO | 移設対象 W5 | `fraktor_actor_kernel_domain::dispatch::capacity_limit` | fraktor-actor-kernel、fraktor-actor | 新規 DispatchSettings：`from_count_zero_is_unlimited`・`bound_of_from_count_positive`・`allows_iff_below_bound`・`unlimited_allows_all` | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_resolution_error.rs:29` | `DispatchResolutionError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs:77` | `DispatchSettings` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`mailbox_kind`、`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_definition.rs:30` | `MailboxDefinition` | VO（判定なし） | kernel 残置 | — | — | — | コンストラクタだけで判定を持たない。容量の判定は `CapacityLimit` にある。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_kind.rs:31` | `MailboxKind` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_requirement.rs:26` | `MailboxRequirement` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。要求と提供の照合の判定を持つ。判断 B が通れば `MailboxSemantics` と一緒に候補 |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_semantics.rs:29` | `MailboxSemantics` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。要求と提供の照合の判定を持つ。判断 B が通れば `MailboxRequirement` と一緒に候補 |
| `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/push_timeout.rs:34` | `PushTimeout` | VO | 移設対象 W1 | `fraktor_actor_kernel_domain::dispatch::push_timeout` | fraktor-actor-kernel、fraktor-actor、tools/lean | BoundedPushWait に抽出を足す：`negative_nanos_is_infinite`・`zero_nanos_is_immediate`・`positive_nanos_is_finite`・`bounded_capacity_id_always_immediate`・`explicit_setting_wins`・`unset_falls_back_to_default`（`from_signed_nanos`・`resolve` の6定理を生成された関数で証明し直す） | 核の切り出し（公開型） |

### 8.9 `kernel/actor/extension`（6 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_entry.rs:31` | `ExtensionEntry` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_error.rs:30` | `ExtensionError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_id.rs:34` | `ExtensionId` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs:27` | `RegisterStep`、`ExtensionStartup` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_trait.rs:25` | `Extension` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs:59` | `RegisterFn`、`LibraryExtension` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_system_value` |

### 8.10 `kernel/actor/logging`（26 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/actor_log_class.rs:25` | `ActorLogClass` | ランタイム機構 | kernel 残置 | — | — | — | `TypeId` と型名で Rust の実行時の型を名指しする |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/debug.rs:37` | `Debug` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`log_event` |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/default_logger.rs:38` | `DefaultLogger` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/default_logging_filter.rs:27` | `LevelSource`、`DefaultLoggingFilter` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/error.rs:44` | `Error` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/event_origin.rs:30` | `EventOrigin` | VO 候補（port） | 要オーナー判断 D | — | — | — | `fraktor-actor-port` の型に依存。domain は依存を持てない |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/event_sink.rs:34` | `EventSink` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/info.rs:37` | `Info` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`log_event` |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/initialize_logger.rs:28` | `InitializeLogger` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`event_stream_bus` |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_class.rs:28` | `LogClass` | VO（判定なし） | kernel 残置 | — | — | — | 整数の包みで判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_event.rs:32` | `LogEvent` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_level.rs:29` | `LogLevel` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`debug`、`error`、`info`。順序の判定は純粋だが、`event_class` が `TypeId` でログの型を名指しする |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_marker.rs:50` | `LogMarker` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_marker_adapter.rs:38` | `LogMarkerAdapter` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`default_logging_filter`、`error`、`event_stream`、`info`ほか |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/log_publisher.rs:64` | `LogPublisher` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logger_initialization_exception.rs:31` | `LoggerInitializationException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logger_initialized.rs:25` | `LoggerInitialized` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logger_spec.rs:33` | `LoggerSpec` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_trait`、`default_logger`、`props` |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/loggers_setup.rs:41` | `LoggersSetup` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`logger_spec`、`setup_trait` |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logging_filter.rs:34` | `LoggingFilter` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logging_filter_setup.rs:27` | `Factory`、`LoggingFilterSetup` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/logging_receive.rs:48` | `LoggingReceive` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/mdc_value.rs:26` | `Value`、`Comparison`、`MdcValue` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/standard_out_logger.rs:43` | `StandardOutLogger` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/std_out_logger.rs:45` | `StdOutLogger` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/logging/warning.rs:40` | `Warning` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`failure_cause`、`log_event`、`log_level` |

### 8.11 `kernel/actor/scheduler`（16 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/already_cancelled.rs:26` | `AlreadyCancelled` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`cancellable` |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/atomic_cancellable.rs:29` | `SlotState`、`AtomicCancellable` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/cancellable.rs:24` | `Cancellable` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/fn_scheduler_task.rs:25` | `FnSchedulerTask` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/inline_task_executor.rs:26` | `InlineTaskExecutor` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:48` | `ClockCorrection`、`InstalledClock`、`ClockBase`、`SchedulerClock`、`TimerTaskLog`、`SchedulerInner`、`FixedDelayTask`、`FixedRateTask`、`LightArrayRevolverScheduler` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/not_cancellable.rs:27` | `NotCancellable` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`cancellable` |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/repeat_control.rs:25` | `RepeatControl` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/repeating_message_task.rs:26` | `RepeatingMessageTask` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value`、`scheduler_task` |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/round_up.rs:1` | 関数のみ | ドメインサービス候補 | 要オーナー判断 E | `fraktor_actor_kernel_domain::scheduler::tick_duration（VO 化した場合）` | fraktor-actor-kernel | RoundUp（抽出元を kernel-domain へ）：`round_up_spec`・`ceil_bounds` | どの型にも属さない自由関数（6.1 節） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/schedule_error.rs:28` | `ScheduleError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/scheduler_task.rs:27` | `SchedulerTask` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/scheduler_trait.rs:35` | `Scheduler` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/task_executor.rs:25` | `TaskExecutor` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/task_holder.rs:41` | `TaskHolder` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/wheel_state.rs:33` | `WheelState` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |

### 8.12 `kernel/actor/setup`（3 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/setup/actor_system_setup.rs:37` | `ActorSystemSetup` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/setup/bootstrap_setup.rs:41` | `BootstrapSetup` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/setup/setup_trait.rs:33` | `Setup` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |

### 8.13 `kernel/actor/supervision`（13 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/actor_error.rs:29` | `ErrorVTable`、`MessageError`、`PanicPayloadHolder`、`BoxedActorError`、`ActorError` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/cause_read_busy.rs:33` | `CauseReadBusy` | ランタイム機構 | kernel 残置 | — | — | — | 借用中を表す失敗の標識。ランタイムの借用の仕組みに属する |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/describing_catcher.rs:35` | `DescribingCatcher` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/directive.rs:32` | `Directive` | VO | 移設対象 W3 | `fraktor_actor_kernel_domain::supervision::directive` | fraktor-actor-kernel、fraktor-actor、fraktor-actor-typed、fraktor-testkit、tools/no-std-reentry-verify | 判定なし。`FailureKind` の定理が結果の値として使う（単独の定理は作らない） | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/error_cause.rs:33` | `Payload`、`ErrorCause`、`CauseLoan` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/failure_cause.rs:62` | `FailureCause`、`CauseLink` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/failure_descriptions.rs:44` | `FailureDescriptions` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/failure_kind.rs:27` | `FailureKind` | VO | 移設対象 W3 | `fraktor_actor_kernel_domain::supervision::failure_kind` | fraktor-actor-kernel、fraktor-actor | 新規 DefaultDecider：`default_directive_message_handling_restarts`・`default_directive_stops_lifecycle_failures`・`default_directive_non_exception_escalates`・`exception_directive_restarts_every_exception`（`supervisor_strategy.rs:61`・`:69` の判定を `FailureKind` のメソッドにする） | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/guardian_supervisor_strategy.rs:32` | `GuardianSupervisorStrategy` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/hook_outcome.rs:37` | `HookOutcome` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/restart_limit.rs:33` | `RestartLimit` | kernel 側アダプタ | kernel 残置 | — | — | — | 既存の domain `RetryLimit` を公開型として包む。判定は domain 側（RestartHistory） |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/restart_window.rs:30` | `RestartWindow` | VO | 移設対象 W3 | `fraktor_actor_kernel_domain::supervision::restart_window` | fraktor-actor-kernel、fraktor-actor、fraktor-testkit | RestartHistory に追加：`window_truncated_to_millis`・`window_capped_at_i32_max_millis`・`unbounded_has_no_window` | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/actor/supervision/supervisor_strategy.rs:45` | `Decider`、`ChildTerminated`、`SupervisorStrategy`、`Policy` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持。ただし `:61` の `restart_on_exception` と `:69` の `default_directive` は純粋な判定で、W3 で `FailureKind` のメソッドとして domain へ移す |

### 8.14 `kernel/actor/test_support`（9 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/actor_control.rs:27` | `ActorControl` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/actor_handle.rs:34` | `ActorHandleState`、`ActorHandle` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/dead_letter_kind.rs:32` | `DeadLetterKind` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_control.rs:43` | `FsmControl`、`FsmSyncProbe`、`SyncSetStateReply`、`SyncSetState` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_data_slot.rs:36` | `FsmDataSlot` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_handle.rs:52` | `FsmDataCloner`、`FsmSnapshot`、`FsmShared`、`FsmHandle` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_state_timer_record.rs:25` | `FsmStateTimerRecord` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_timer_kind.rs:25` | `FsmTimerKind` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |
| `crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_timer_record.rs:27` | `FsmTimerRecord` | 試験支援 | kernel 残置 | — | — | — | 試験ハーネス |

### 8.15 `kernel/bytes`（13 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_iterator.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_iterator/byte_iterator_input_stream.rs:29` | `ByteIteratorInputStream` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`byte_iterator_value` |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_iterator/byte_iterator_value.rs:39` | `ByteIterator` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_iterator/byte_order.rs:25` | `ByteOrder` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/byte_string_builder.rs:37` | `ByteStringBuilder` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/byte_string_builder_output_stream.rs:26` | `ByteStringBuilderOutputStream` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`byte_string_builder` |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/byte_string_input_stream.rs:42` | `ByteStringInputStream` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`byte_iterator_value` |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/byte_string_search.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/byte_string_value.rs:42` | `ByteChunk`、`Backing`、`ByteString` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/end_of_stream_error.rs:27` | `EndOfStreamError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/index_out_of_bounds_error.rs:29` | `IndexOutOfBoundsError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/bytes/byte_string/mark_not_supported_error.rs:28` | `MarkNotSupportedError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |

### 8.16 `kernel/collections`（42 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/backing_queue.rs:28` | `BackingQueue` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/blocking_queue.rs:57` | `BoundedBlockingQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/drain_target.rs:24` | `DrainTarget` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/priority_backing_queue.rs:33` | `PriorityBackingQueue`、`Ranked` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/snapshot_iterator.rs:27` | `BoundedBlockingQueueIterator` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`backing_queue`、`blocking_queue`、`tagged` |
| `crates/fraktor-actor-kernel/src/kernel/collections/bounded_blocking_queue/tagged.rs:39` | `Tagged` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/collections/double_linked_list.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/double_linked_list/double_linked_list_value.rs:73` | `DoubleLinkedList`、`SlotIndex`、`Slot`、`Node`、`NodeArena` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/collections/double_linked_list/node_id.rs:30` | `NodeId` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_list.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_list/frequency_list_value.rs:71` | `FrequencyList`、`BucketId`、`BucketSlot`、`Bucket`、`Node`、`Accesses`、`Age`、`Priority`、`OverallRecency`、`Stamped`、`FrequencyBuckets` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/bits.rs:42` | `Bits` | 汎用部品 | 要オーナー判断 C | — | — | FraktorBits（既存、kernel から抽出） | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/counter_bits.rs:36` | `CounterBits` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/counter_matrix.rs:47` | `CounterMatrix` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/fast_frequency_sketch.rs:65` | `FastFrequencySketch` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`frequency_sketch_hasher` |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/fast_frequency_sketch_settings.rs:40` | `FastFrequencySketchSettings` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/frequency_sketch_hasher.rs:136` | `FrequencySketchHasher` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/frequency_sketch_settings.rs:40` | `FrequencySketchSettings` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/frequency_sketch_value.rs:68` | `FrequencySketch` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`frequency_sketch_hasher` |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/hasher_seal.rs:42` | `HasherSeal` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/murmur3.rs:45` | `Murmur3` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/reset_size.rs:36` | `ResetSize` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/sketch_depth.rs:36` | `SketchDepth` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/sketch_width.rs:38` | `SketchWidth` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/string_hash_code.rs:46` | `StringHashCode` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`frequency_sketch_hasher`、`hasher_seal` |
| `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/string_hasher.rs:57` | `StringHasher` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`frequency_sketch_hasher`、`hasher_seal` |
| `crates/fraktor-actor-kernel/src/kernel/collections/immutable_int_map.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/immutable_int_map/immutable_int_map_value.rs:38` | `ImmutableIntMap` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/collections/index.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/index/index_value.rs:58` | `Index`、`Table`、`Comparator`、`ConcurrentMultiMap` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/collections/message_buffer.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/message_buffer/message_buffer_map_value.rs:34` | `MessageBufferMap` | ランタイム機構 | kernel 残置 | — | — | — | 閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/collections/message_buffer/message_buffer_value.rs:31` | `MessageBuffer` | ランタイム機構 | kernel 残置 | — | — | — | 閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/collections/recency_list.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/recency_list/recency_list_value.rs:47` | `RecencyList`、`Entry` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/collections/segmented_recency_list.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/segmented_recency_list/segmented_recency_list_value.rs:51` | `SegmentedRecencyList`、`Node`、`SegmentLimits`、`OverallRecency`、`Stamped` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/collections/wildcard_index.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/collections/wildcard_index/wildcard_index_error.rs:30` | `WildcardIndexError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/collections/wildcard_index/wildcard_index_value.rs:55` | `WildcardIndex`、`WildcardTree` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |

### 8.17 `kernel/dispatch`（45 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/dispatch/acquire_cell.rs:23` | `AcquireCell` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/blocking_bounded_queue.rs:42` | `RoomSignal`、`Held`、`BlockingBoundedQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs:44` | `BoundedControlAwareQueue`、`Queues` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_priority_queue.rs:51` | `BoundedPriorityQueue`、`PrioritizedEnvelope` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_queue.rs:34` | `BoundedQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/calling_thread_lock.rs:28` | `CallingThreadLock` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/calling_thread_runner.rs:26` | `CallingThreadRunner` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/cause_origin.rs:26` | `CauseOrigin` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/classified_envelope.rs:30` | `ClassifiedEnvelope` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`envelope` |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/close_drain.rs:27` | `CloseDrain` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`system_message` |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs:41` | `ControlAwareQueue`、`Queues` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/control_message.rs:30` | `ControlMessage` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatch_failure_reporting.rs:60` | `DispatchFailureReporting`、`Publishing` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_config.rs:29` | `DispatcherConfig` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_executor_registration.rs:34` | `DispatcherExecutorRegistration` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_kind.rs:24` | `DispatcherKind` | VO（判定なし） | kernel 残置 | — | — | — | 種類の列挙で判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_pool.rs:41` | `ReportDone`、`ParkOnUnwind`、`Slots`、`Ticket`、`DispatcherPool` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_prerequisites.rs:42` | `DispatcherPrerequisites` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/dispatchers.rs:50` | `Dispatchers` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/execution_context_executor.rs:45` | `ExecutionContextExecutor`、`Handing`、`HandingOver` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/initialization_wrapper.rs:27` | `InitializationWrapper` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/logger_queue.rs:38` | `LoggerQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/mailbox.rs:47` | `CellSlot`、`Offer`、`MailboxGate`、`Mailbox`、`SystemBatchGuard`、`ProcessingGuard`、`WatchingEntry` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/mailbox_cell.rs:36` | `MailboxCell` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/mailbox_run.rs:41` | `MailboxRun`、`RunGuard` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/mailbox_status.rs:46` | `MailboxStatus` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/manual_executor.rs:51` | `ManualExecutor`、`ManualQueue`、`ReadyTask`、`UserTurn` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/manual_task.rs:30` | `ManualTask` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/message_dispatcher.rs:32` | `MessageDispatcher` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/message_priority.rs:27` | `MessagePriority` | VO（判定なし） | kernel 残置 | — | — | — | 整数の包みで、順序は `i32` のまま。判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/message_queue.rs:44` | `MessageQueue` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/message_queue_factory.rs:31` | `MessageQueueFactory` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/next.rs:22` | `Next` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/priority_queue.rs:44` | `PriorityQueue`、`Heap`、`Entry` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/push_wait_decision.rs:31` | `PushWaitDecision` | ドメインサービス候補 | 要オーナー判断 6.2（W1b） | `fraktor_actor_kernel_domain::dispatch::push_wait_decision` | fraktor-actor-kernel、tools/lean | BoundedPushWait（承認後に抽出へ）：`zero_capacity_always_gives_up`・`room_precedes_timeout`・`immediate_never_sleeps`・`infinite_never_gives_up_when_host_can_wait`・`non_waiting_host_always_gives_up_when_full`・`finite_expired_gives_up_when_full`・`finite_sleep_clamped_by_remaining_and_cap` | 6 つの入力にまたがる `decide`（6.2 節） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/reservation_tracker.rs:41` | `ReservationTracker` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/run_limits.rs:33` | `RunLimits` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/run_outcome.rs:22` | `RunOutcome` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`mailbox_run` |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/run_report.rs:22` | `RunReport` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`run_outcome` |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/system_batch.rs:26` | `SystemBatch` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`system_message` |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/system_message.rs:39` | `Failure`、`RestartCause`、`CauseMessage`、`ActorInitializationException`、`SystemMessage` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/throughput.rs:26` | `Throughput` | VO | 移設対象 W5 | `fraktor_actor_kernel_domain::dispatch::throughput` | fraktor-actor-kernel、fraktor-actor、fraktor-testkit、tools/kernel-loom-tests | 新規 DispatchSettings：`new_zero_is_one`・`new_positive_keeps_messages`・`messages_is_positive` | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/throughput_deadline.rs:28` | `ThroughputDeadline` | VO | 移設対象 W5 | `fraktor_actor_kernel_domain::dispatch::throughput_deadline` | fraktor-actor-kernel | 新規 DispatchSettings：`new_rejects_below_one_milli`・`new_accepts_from_one_milli`・`from_saturates` | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/unbounded_queue.rs:31` | `UnboundedQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/dispatch/unstarted_queue.rs:42` | `UnstartedQueue` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |

### 8.18 `kernel/event`（8 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs:78` | `ActorEventBus`、`Subscriptions`、`SharedSubscriptions` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs:65` | `DeadLetterListener` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/event/event_class.rs:36` | `EventClass` | ランタイム機構 | kernel 残置 | — | — | — | `core::any::TypeId` で Rust の実行時の型を名指しする。Lean に写せず、ドメインの値ではない |
| `crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:92` | `UnsubscriberNotice`、`EventStream`、`StreamSetup` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs:54` | `EventStreamBus`、`EventStreamBusWeak`、`InheritedBranches`、`ChannelEntry`、`BusState` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/event/lookup_event_bus.rs:23` | `Deliver`、`LookupEventBus` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/event/reentrant_guard.rs:39` | `LeaveSignal`、`ReentrantGuard`、`Holding`、`Entered` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/event/scanning_event_bus.rs:23` | `Matches`、`Deliver`、`ScanningEventBus` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |

### 8.19 `kernel/executor`（30 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/executor/actor_cell.rs:46` | `DeferredReply`、`CellLocalState`、`WatchKey`、`TerminatedNotice`、`DeathWatch`、`ActorCell` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/cell/all_for_one_children.rs:33` | `AllForOneChildren` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`system_message` |
| `crates/fraktor-actor-kernel/src/kernel/executor/arrival_notice.rs:32` | `ArrivalNotice` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/boundary_gate.rs:39` | `BoundaryGate` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/child_names.rs:35` | `ChildNames` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない。無名の子の名前の連番を持つエンティティ候補。判断 B が通れば候補（定理案：`next_name_strictly_increases`） |
| `crates/fraktor-actor-kernel/src/kernel/executor/timing/clock_generation.rs:19` | `ClockGeneration` | VO（判定なし） | kernel 残置 | — | — | — | 世代の数を進めるだけで比較の判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/executor/dispatcher_execution_context.rs:50` | `BoundaryExecutorState`、`ResolvedExecutor`、`LookupState`、`DispatcherExecutionContext` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/dispatcher_mailbox.rs:58` | `SelectedMailbox`、`DispatcherLookup`、`BuiltMailbox`、`DefaultExecutorFallback`、`MadePool`、`PoolPlace` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/dispatcher_task_executor.rs:44` | `DispatcherTaskExecutor` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/end_stage.rs:21` | `SystemDown`、`EndStage` | VO | 移設対象 W4 | `fraktor_actor_kernel_domain::executor::end_stage` | fraktor-actor-kernel | 新規 SystemLifecycle：`end_stage_reaches_finish`（どちらの順序でも `first` から高々6回の `next` で `Finish`、その次は `None`）・`user_first_runs_hooks_before_system_branch`・`system_first_never_runs_hooks` | 丸ごと（crate 内） |
| `crates/fraktor-actor-kernel/src/kernel/executor/executor_id.rs:28` | `ExecutorId` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:210` | `ActorKey`、`SpawnOrigin`、`ActorEntry`、`WaitReason`、`ParentEntry`、`ChildRecord`、`ChildTable`、`DecisionInputs`、`AllForOne`、`Decision`、`GuardianReceipt`、`FailurePayload`、`HookFailure`、`DeciderFailure`、`LocalDirective`、`TerminationFunction`、`TerminationCallback`、`SystemTerminationCallback`、`SystemTerminationCallbacks`、`StopChild`、`DeadLetterListenerActor`、`NonCellWatch`、`UnsubscriberFollowUp`、`DebugRecipients`、`DebugLane`、`UnsubscriberDeaths`、`PendingUnsubscriberDebug`、`PublicationGuard`、`CtdLockGuard`、`SyncFrameEntry`、`ExecutorState`、`ExecutorTimer`、`SharedTables`、`Executor`、`TerminationCallbackDriver`、`ForgetFailureOnUnwind`、`TerminationCallbackFailureOnUnwind`、`TerminationCallbackLoan`、`DeathReleaseGuard`、`InRunGuard`、`FrameGuard`、`SyncFrameGuard`、`CompleteOnUnwind`、`FatalOnUnwind`、`FinishOnDrop` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/failed_message.rs:30` | `FailedMessage` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/executor/timing/fsm_timers.rs:45` | `FsmTimerSlot`、`FsmClockSource`、`FsmTimerRequest`、`FsmScheduledTimer` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/function_boundary.rs:33` | `Handler`、`FunctionBoundary` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/gated_executor.rs:78` | `GatedExecutor`、`CallingThreadContextGuard`、`CallingThreadRun`、`CallingThreadWaiter`、`Retake`、`ReuseRecord`、`WaitingPermit`、`WaitingState`、`Waiter`、`Permit`、`HolderRecord` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/internal_task_executor.rs:47` | `ExecuteGuard`、`InternalTaskState`、`InFlightGuard`、`DeferredCompletionGuard`、`InternalTaskExecutor` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/live_actors.rs:46` | `ChildKind`、`TreeChild`、`KindIndex`、`ChildList`、`ActorTreeState`、`ActorTree` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/noop_boundary.rs:29` | `NoOpBoundary` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`shard_boundary` |
| `crates/fraktor-actor-kernel/src/kernel/executor/timing/receive_timeout.rs:40` | `ReceiveTimeoutIndex`、`ReceiveTimeoutIndexed` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/timing/reply_address.rs:45` | `ScatterGatherTimeout` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/executor/routing.rs:53` | `RouterHeadMode`、`PoolRoutees`、`DeferredPool`、`PoolPlan`、`PreparedRoutee`、`RouterHeadActor` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/executor/scatter_gather_timeout_key.rs:19` | `ScatterGatherTimeoutKey` | VO（判定なし） | kernel 残置 | — | — | — | 連番の包みで判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:35` | `ShardBoundary` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/executor/cell/supervision_sends.rs:31` | `SupervisionSends` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`system_message` |
| `crates/fraktor-actor-kernel/src/kernel/executor/timing/system_bound_deadline.rs:26` | `SystemBoundDeadline` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/executor/guardian/system_lifecycle.rs:23` | `Guardian`、`SystemGuardianPhase`、`EndProgress`、`TerminationOrder`、`SystemLifecycle` | エンティティ | 移設対象 W4 | `fraktor_actor_kernel_domain::executor::system_lifecycle` | fraktor-actor-kernel | 新規 SystemLifecycle：`mark_told_returns_previous`・`begin_stopping_user_guardian_once`・`begin_stopping_system_guardian_once_and_marks_down`・`take_deferred_completion_once`・`claim_boundary_close_once`・`clear_reservation_clears_end_request` | 丸ごと（crate 内） |
| `crates/fraktor-actor-kernel/src/kernel/executor/guardian/temp_actor_registration.rs:37` | `TempActorRegistration` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/executor/guardian/user_guardian_sender_generation.rs:19` | `UserGuardianSenderGeneration` | VO | 移設対象 W4 | `fraktor_actor_kernel_domain::executor::user_guardian_sender_generation` | fraktor-actor-kernel | 新規 SystemLifecycle：`advanced_generation_does_not_match`（`u64::MAX` 未満の世代について） | 丸ごと（crate 内） |
| `crates/fraktor-actor-kernel/src/kernel/executor/guardian/user_guardian_watch_delivery.rs:20` | `UserGuardianWatchDelivery` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`terminated` |

### 8.20 `kernel/io`（23 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/io/dns.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/cache_policy.rs:26` | `CachePolicy` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/dns_settings.rs:45` | `DnsSettings` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/dns_settings_config.rs:49` | `DnsSettingsConfig` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/dns_settings_error.rs:43` | `DnsSettingsError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/dns_settings_values.rs:52` | `DnsSettingsValues` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/domain_name.rs:47` | `DomainName` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/message.rs:37` | `Message` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/message_flags.rs:36` | `MessageFlags` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/nameservers_setting.rs:44` | `NameserversSetting` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/ndots_setting.rs:41` | `NdotsSetting` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/non_positive_ttl_error.rs:27` | `NonPositiveTtlError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/question.rs:31` | `Question` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/record_class.rs:33` | `RecordClass` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/record_class_code.rs:32` | `RecordClassCode` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/record_type.rs:35` | `RecordType` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/record_type_code.rs:32` | `RecordTypeCode` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/resource_record.rs:41` | `ResourceRecord` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/search_domains_setting.rs:29` | `SearchDomainsSetting` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/ttl.rs:34` | `Ttl` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/ttl_setting.rs:28` | `TtlSetting` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/wire_format_error.rs:29` | `WireFormatError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/io/dns/wire_reader.rs:35` | `WireReader` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |

### 8.21 `kernel/message`（2 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/message/envelope.rs:31` | `Envelope` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/message/message_value.rs:42` | `Payload`、`PlainPayload`、`DisplayPayload`、`DisplayAdapter`、`Message` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |

### 8.22 `kernel/pattern`（18 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/pattern/after.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |
| `crates/fraktor-actor-kernel/src/kernel/pattern/ask_error.rs:11` | `AskError` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/ask_future.rs:46` | `AskFuture` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs:59` | `TimerJob`、`TimerCancel`、`TimerDecision`、`AskTimer`、`AskFailure`、`AskSlot`、`AskReply`、`CompletedAsk`、`AskState`、`AskDeadline`、`AskOutcome`、`PipedRecipient`、`Piped`、`AskSink`、`AskDeadlineWithSystem`、`ReplyHold`、`ArmedDeadline`、`AskSettle`、`AskHandle` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、Future/Waker、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/pattern/error_message.rs:25` | `ErrorMessage` | VO 候補（alloc） | 要オーナー判断 B | — | — | — | `String`・`Vec` などの alloc に依存。domain は今 alloc を使わない |
| `crates/fraktor-actor-kernel/src/kernel/pattern/graceful_stop.rs:1` | 関数のみ | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`ask_protocol`、`message_value`、`poison_pill`ほか |
| `crates/fraktor-actor-kernel/src/kernel/pattern/graceful_stop_future.rs:35` | `GracefulStopFuture` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`ask_error`、`ask_protocol`、`message_value`ほか |
| `crates/fraktor-actor-kernel/src/kernel/pattern/non_positive_ask_timeout_error.rs:31` | `NonPositiveAskTimeoutError` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs:1` | 関数のみ | ランタイム機構 | kernel 残置 | — | — | — | Future/Waker |
| `crates/fraktor-actor-kernel/src/kernel/pattern/reply_outcome.rs:22` | `ReplyOutcome` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`ask_timeout_exception`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/pattern/reply_sink.rs:20` | `ReplySink` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/retry.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/pattern/status_ask_error.rs:11` | `StatusAskError` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/status_ask_future.rs:15` | `StatusAskFuture` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`ask_future`、`message_value`、`status_ask_error`ほか |
| `crates/fraktor-actor-kernel/src/kernel/pattern/status_reply.rs:47` | `StatusReply` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、Future/Waker |
| `crates/fraktor-actor-kernel/src/kernel/pattern/status_reply_ack.rs:25` | `StatusReplyAck` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs:34` | `ReplyWatchers`、`TemporaryReply` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/pattern/timeout.rs:1` | — | 配線 | kernel 残置 | — | — | — | 項目を持たない |

### 8.23 `kernel/routing`（30 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/routing/add_routee.rs:27` | `AddRoutee` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`routee` |
| `crates/fraktor-actor-kernel/src/kernel/routing/adjust_pool_size.rs:26` | `AdjustPoolSize` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/routing/ask_timeout_exception.rs:30` | `AskTimeoutException` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast/subscribe.rs:26` | `Subscribe` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast/subscriber_registry.rs:46` | `Subscribers` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_context`、`actor_ref_value`、`message_value`、`subscribe`ほか |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast/unsubscribe.rs:26` | `Unsubscribe` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value` |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast/with_subscribers.rs:28` | `WithSubscribers` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast_envelope.rs:28` | `Broadcast` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/routing/broadcast_routing_logic.rs:27` | `BroadcastRoutingLogic` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value`、`routee`、`routing_logic` |
| `crates/fraktor-actor-kernel/src/kernel/routing/custom_routee.rs:32` | `CustomRoutee` | ランタイム機構 | kernel 残置 | — | — | — | トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/routing/get_routees.rs:27` | `GetRoutees` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/routing/held_messages.rs:29` | `HeldMessages` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`actor_ref_value`、`message_value` |
| `crates/fraktor-actor-kernel/src/kernel/routing/random_routing_logic.rs:35` | `RandomRoutingLogic` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/routing/remove_routee.rs:29` | `RemoveRoutee` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`routee` |
| `crates/fraktor-actor-kernel/src/kernel/routing/resizable_pool.rs:31` | `ResizablePool`、`EndResize` | ランタイム機構 | kernel 残置 | — | — | — | アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/routing/resize.rs:24` | `Resize` | 制御メッセージ・標識 | kernel 残置 | — | — | — | 不変条件も判定も持たない（#2164 で空の定理を作らない） |
| `crates/fraktor-actor-kernel/src/kernel/routing/resizer.rs:30` | `Resizer` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/routing/round_robin_routing_logic.rs:31` | `RoundRobinRoutingLogic` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/routing/routed_endpoint.rs:58` | `RoutedEndpoint` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/routing/routee.rs:33` | `Routee` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/routing/routees.rs:28` | `Routees` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`routee` |
| `crates/fraktor-actor-kernel/src/kernel/routing/router.rs:35` | `Router` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak）、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/routing/routing_logic.rs:25` | `RoutingLogic` | ランタイム機構 | kernel 残置 | — | — | — | トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_first_completed_routing_logic.rs:33` | `ScatterGatherFirstCompletedRoutingLogic` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs:33` | `GatherSink`、`PendingReply`、`ScatterGatherReply` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、共有所有（Arc/Weak）、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_request.rs:24` | `Phase`、`ScatterGatherRequest` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_routees.rs:35` | `ScatterGatherRoutees` | ランタイム機構 | kernel 残置 | — | — | — | 共有所有（Arc/Weak） |
| `crates/fraktor-actor-kernel/src/kernel/routing/smallest_mailbox_routing_logic.rs:38` | `SmallestMailboxRoutingLogic` | ランタイム依存 | kernel 残置 | — | — | — | ランタイム機構の型に依存：`message_value`、`random_routing_logic`、`routee`、`routing_logic` |
| `crates/fraktor-actor-kernel/src/kernel/routing/timeout_exception.rs:22` | `TimeoutException` | 失敗の値 | kernel 残置 | — | — | — | 判定を持たない失敗の値（alloc 依存） |

### 8.24 `kernel/sync`（9 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/sync/lock_cell.rs:35` | `LockStorage`、`LockCell`、`StaticLockCell` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、トレイトオブジェクト、閉包を保持、トレイト定義（拡張点・ポート） |
| `crates/fraktor-actor-kernel/src/kernel/sync/owner_record.rs:35` | `OwnerRecord`、`OwnerMark` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/sync/reentrant_cell.rs:53` | `ReentrantCell`、`Holder`、`Entered`、`Suspended`、`Borrowed` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック、トレイトオブジェクト |
| `crates/fraktor-actor-kernel/src/kernel/sync/reentrant_monitor.rs:44` | `ReentrantMonitor`、`Exit` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック |
| `crates/fraktor-actor-kernel/src/kernel/sync/spin_lock_factory.rs:36` | `SpinLockFactory`、`SpinRawLock` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、トレイトオブジェクト、閉包を保持 |
| `crates/fraktor-actor-kernel/src/kernel/sync/switch.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/sync/switch/locked_switch.rs:35` | `LockedSwitch` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化 |
| `crates/fraktor-actor-kernel/src/kernel/sync/switch/revert_guard.rs:31` | `RevertGuard` | ランタイム機構 | kernel 残置 | — | — | — | アトミック |
| `crates/fraktor-actor-kernel/src/kernel/sync/switch/switch_value.rs:46` | `Switch` | ランタイム機構 | kernel 残置 | — | — | — | 内部可変性・ロック・一度だけの初期化、アトミック |

### 8.25 `kernel/text`（12 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/text/glob.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/text/glob/glob_pattern.rs:45` | `GlobPattern` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/text/helpers.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/text/helpers/current_time_millis_to_utc_string.rs:1` | 関数のみ | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/text/helpers/timestamp.rs:1` | 関数のみ | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、port 依存（判断 D） |
| `crates/fraktor-actor-kernel/src/kernel/text/version.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/text/version/fraktor_version.rs:30` | `FraktorVersion` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/text/version/pre_release_kind.rs:26` | `PreReleaseKind` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/text/version/release_version.rs:29` | `ReleaseVersion` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/text/version/unsupported_fraktor_version.rs:34` | `UnsupportedFraktorVersion` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/text/version/version_parse_error.rs:32` | `VersionParseError` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当） |
| `crates/fraktor-actor-kernel/src/kernel/text/version/version_value.rs:44` | `Version` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |

### 8.26 `kernel/timing`（8 ファイル）

| ファイル:行 | 型 | 分類 | 判定 | 移設先 | 影響 crate | Lean | 理由 |
|---|---|---|---|---|---|---|---|
| `crates/fraktor-actor-kernel/src/kernel/timing/pretty_duration.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/timing/pretty_duration/pretty_duration_format.rs:1` | 関数のみ | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/timing/pretty_duration/pretty_duration_input.rs:34` | `PrettyDurationInput` | 汎用部品 | 要オーナー判断 C | — | — | — | アクターモデルのドメイン外（Pekko の `util`・`io` 相当）、alloc 依存（判断 B） |
| `crates/fraktor-actor-kernel/src/kernel/timing/timeout.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/timing/timeout/timeout_value.rs:31` | `Timeout` | VO（判定なし） | kernel 残置 | — | — | — | 時間の包みで判定を持たない。判定を切り出す Wave で一緒に移す |
| `crates/fraktor-actor-kernel/src/kernel/timing/token_bucket.rs:1` | — | 配線 | kernel 残置 | — | — | — | `mod`・`use` の配線だけ。子が移る Wave で配線を直す |
| `crates/fraktor-actor-kernel/src/kernel/timing/token_bucket/token_bucket_error.rs:28` | `TokenBucketError` | VO | 要オーナー判断 D（W6） | `fraktor_actor_kernel_domain::timing::token_bucket_error` | fraktor-actor-kernel、fraktor-actor、tools/lean | TokenBucket：`new_rejects_negative_capacity`・`new_rejects_non_positive_period` | 核の切り出し（公開型） |
| `crates/fraktor-actor-kernel/src/kernel/timing/token_bucket/token_bucket_value.rs:43` | `TokenBucket` | エンティティ | 要オーナー判断 D（W6） | `fraktor_actor_kernel_domain::timing::token_bucket` | fraktor-actor-kernel、fraktor-actor、tools/lean | TokenBucket（抽出元を kernel-domain へ）：`offer_negative`・`offer_keeps_state`・`offer_step`・`offer_qnt_invariants`。`Clock` トレイト（port）を外し、`now: i64` を引数で受ける形に直す | 核の切り出し（公開型） |

## 9. この文書の範囲外

- 製品コード・`tools/lean/`・`.github/workflows/` の変更。5 節の各 Wave の PR で行う。
- LoggerInit・PermitAcquire・ResizerBounds を手書きの模型から抽出へ切り替えること（3 節）。#2164 の残りとして追う。
- `fraktor-actor-typed` など kernel の外の crate の棚卸し。
