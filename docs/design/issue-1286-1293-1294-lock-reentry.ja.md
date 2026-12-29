# 設計：ロックの再入で止まるのを構造で防ぐ（#1286・#1293・#1294）

[English](./issue-1286-1293-1294-lock-reentry.md) | 日本語

対象は [#1286](https://github.com/fraktor-io/fraktor-rs/issues/1286)（直の `spin::Mutex` を port に寄せる）、[#1293](https://github.com/fraktor-io/fraktor-rs/issues/1293)（鍵の型でコンパイルエラーにする）、[#1294](https://github.com/fraktor-io/fraktor-rs/issues/1294)（実行時に検知して理由つきで落とす）です。3つの順番と段の分け方を決める材料をまとめます。実装の全面展開はしません。試作は `tools/lock-discipline-trial/` にあり、製品のコードは変えていません。数えは main `4abe8061a`、計測は main `26e8f7b94` で行いました。

## 1. 結論

- **これまでの再入のバグは、#1191 を除いて、どれも「同じ実行文脈が同じロックを取り直す」形でした（§2）。** #1191 は別の文脈との競合で、再入ではありません。 スレッドをまたぐロックの順序の逆転（A が L1 を持って L2 を待ち、B が L2 を持って L1 を待つ）はありません。
- **#1294（実行時の検知）は、その形をまとめて捕まえます。** 止まる代わりに、ロックの名前と、取り直した場所と持った場所を添えて panic します。費用は、取り合いの無い1回の取得あたり 2.6〜3.7 ns です。std のロックを 4 スレッドで取り合うと、1回あたり 6〜11 ns 増えます（§6）。公開 API は変わりません。`LockCell` に入れれば、port を通るロックすべてに一度に効きます。 ただし、届かない物が3つあります。port を通らないロック（#1284 の testkit の `std::sync::Mutex`、#1229 の利用者の mutex）、文脈の番号を返さない host（`no_std` の既定、§4.3）、別の文脈との競合（#1191）です。
- **#1293（鍵の型）は、kernel の中の取り直しと順序違反をコンパイルエラーにできます（§5）。** ただし、効かせるには公開 API に鍵を通す必要があり、Pekko の API の形から外れます。ロックを直接取る関数だけで約 400 あります。過去のバグのうち #1282・#1283・#1285 は、公開 API に鍵を出せばコンパイル時に捕まえられます。公開 API に鍵を出さないなら、鍵が実行時の検知より先に捕まえるものはありません。広げることは勧めません。
- **#1286（port への集約）は、#1294 が届く範囲を決めます。** port を通らないロックには検知が届きません。
- 勧める順番は **#1286 段 1 → #1294 → #1286 段 2〜4（移した所から順に検知が効く）** です。#1293 は試作のまま残し、順序の逆転が実際に起きたときに、その部分系だけに入れるかを判断します。

| 案 | 費用 | 効き目 | 勧め |
|:---|:---|:---|:---|
| #1286 段 1（`RawLock::try_lock`、#1191・#1229 の箇所） | port の trait に必須のメソッドが1つ増える。実装は製品で2つ、kernel の試験で3つ、loom の試験で1つ。移すのは3か所 | loom と adaptor のロックが、その3か所に届く | 先にやる |
| #1294 検知（`LockCell` の中に持ち主の記録） | kernel の `sync` に 100 行ほど（試作からの見積もり）。`LockCell::new` に名前の引数が1つ増える（今は14か所）。取り合いの無い取得で +2.6〜3.7 ns、std の取り合いで +6〜11 ns | port を通るロックでの同じ文脈の取り直しが、止まらずに名前つきの panic になる。release でも有効 | 2番目 |
| #1286 段 2〜4（残りの直の `spin::Mutex` を移す） | 35 か所の生成、183 か所の取得を閉区間の形に直す。障害の区分ごとに段を分ける（§3.3） | 移した所から順に検知と adaptor のロックが届く | 3番目、段ごとに |
| #1293 鍵 | ロックを取る関数（約 400）と、その呼び手に鍵の引数が増える。公開の関数 41 の形が変わる | kernel の中の取り直しと順序違反がコンパイルエラーになる。利用者の閉包は、鍵を受け取る API でないと見えない | 広げない。順序の逆転が出たら、その部分系にだけ |

## 2. 過去のバグとそれぞれの効き目

| バグ | 形 | ロックの持ち主 | #1266 の構文規則 | #1294 検知 | #1293 鍵 |
|:---|:---|:---|:---|:---|:---|
| #1282 `Switch` | 利用者の action が同じ `Switch` を操作する | kernel（直の `spin::Mutex`） | 捕まえた | 捕まえる（試験 `the_switch_shape_of_1282_panics_with_the_name`）。ただし原典は再入できるので、直し方は #1282 の再入可能なモニタ | 公開 API が鍵を取るなら捕まえる（`Key` の compile_fail） |
| #1283 `Index` | 比較関数や `Clone` の中から同じ `Index` を読む | kernel（直の `spin::Mutex`） | 捕まえた | `Index` を `LockCell` に移した後なら捕まえる | 公開 API が鍵を取るなら |
| #1285 `FsmHandle`・`ActorHandle` | 状態の `Clone` などの中から同じ handle を触る | kernel の `test_support`（直の `spin::Mutex`） | 捕まえた | 移した後なら | 公開 API が鍵を取るなら |
| #1284 testkit | フィルタと `with_inner` の閉包をロックの中で呼ぶ | testkit（`std::sync::Mutex`） | 捕まえた | 届かない（port を通らない） | 届かない |
| #1229 `CoordinatedShutdown` | 通知元が、future の読む mutex を持ったまま `wake` を呼び、`wake` がその場で poll する | 利用者の mutex | 構文では見えない | ロックが利用者のものなら届かない。`wake` の中の poll が、通知元の持つ同じ kernel のロックを取り直す形だけを捕まえる。kernel のロック A と利用者の mutex B を持って `wake` し、poll が B を取り直す形は捕まえず、B で止まる | `wake` は鍵を受け取れない。根の鍵を取り直そうとすると実行時に panic（試験 `a_waker_that_locks_on_the_waking_context_panics`）。利用者の mutex には届かない |
| #1191 permit | 別のスレッドの送信が permit を取りに行き、`already borrowed` で panic | kernel の permit | 対象外 | 対象外。再入ではなく、別の文脈との競合（設計 D5） | 対象外 |

利用者の閉包をロックの中で呼ばないことは、#1266 の構文規則と、閉包を外に出す修正が受け持ちます。検知と鍵は、そこを漏れた分を受け止める網です。#1229 の本当の直しは「`wake` は積むだけにする」です。鍵の試作でも、`wake` から鍵つきのロックを取る形は、鍵が無いのでそのままでは書けません。この型の力で、積むだけの形に寄せることになります（`a_waker_that_only_marks_returns`）。

## 3. #1286：port への集約

### 3.1 今の数え

数え方：`cargo run --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_inventory` で数えます。`crates/actor/kernel/src` の非試験のファイル（`*_test.rs` と `kernel/tests/` を除く）から `//` のコメントを除いて数えます。`test_support/` は `test-support` の機能で製品に入るので、別の行にします。全ファイルの表は付録 A にあります。

| 区分 | ファイル | `spin::Mutex` の記述 | spin の Mutex の生成 | `spin::Once` の生成 | `LockCell`（factory を受け取る） | `LockCell`（`SpinLockFactory` を直に使う） | spin の取得 | `LockCell` の取得 |
|:---|---:|---:|---:|---:|---:|---:|---:|---:|
| 製品 | 27 | 70 | 36 | 4 | 10 | 4 | 186 | 315 |
| `test_support` | 3 | 3 | 4 | 0 | 0 | 0 | 39 | 0 |

port の spin のロックそのもの（`spin_lock_factory.rs` の生成1つと取得2つ、`sync.rs` の取得1つ）は移す対象ではないので、移す数は生成 35、取得 183 です。

#1264 の担当の「30 ファイル 73 か所」は、コメントを除いた `spin::Mutex` の記述の数（製品 70 と `test_support` 3、27 と 3 ファイル）と一致します。記述の数には型の名前や引数の型も入るので、移す手間は生成の数（35 と 4）と取得の数（183 と 39）で見ます。`use spin::Mutex;` と書いて `Mutex::new` で作る12ファイルは記述の数では1回にしか数えられないので、生成の数のほうが正確です。

`LockCell` のうち4つ（`executor_value.rs` の `ExecutorState`、`error_cause.rs`、`scatter_gather_reply.rs`、`scatter_gather_request.rs`）は、型は port を通りますが、`SpinLockFactory.new_lock()` を直に呼びます。adaptor のロックは届きません。

### 3.2 `RawLock::try_lock`

`RawLock` は閉区間の形（`lock(&self, section: &mut dyn FnMut())`）で、ガードを返しません。`dyn` で呼ぶので、ガードの型を外に出せないからです。試しの取得も同じ形にします。

```rust
pub unsafe trait RawLock: Send + Sync {
  fn lock(&self, section: &mut dyn FnMut());
  /// Runs `section` and returns true if the lock is free now; returns false
  /// at once, without running it, if any context holds it.
  fn try_lock(&self, section: &mut dyn FnMut()) -> bool;
}
```

既定の実装は置けません（`lock` で代わりをすると、待ってしまう）。必須のメソッドなので、実装する型がすべて変わります。製品は `SpinRawLock`（kernel）と `StdRawLock`（adaptor-std）、kernel の試験は `StdLockFactory`、`HookedRawLock`、`CheckedLock` です。`tools/kernel-loom-tests` の `LoomRawLock`（#1289）も足します。`scripts/pub_api_diff.py` で公開 API の差分を見ます。

`kernel/sync.rs` の `lock` は、`try_lock` に失敗すると `already borrowed: re-entrant or concurrent use` で panic します。使うのは `GatedExecutor` の permit と `actor_event_bus.rs` の5か所で、別の文脈との競合も panic にします（D5）。移した後も、`RawLock::try_lock` が偽を返したら同じ文で panic すれば、意味は変わりません。この panic は再入だけでなく競合でも起きるので、#1294 の検知とは別の物として残します。`actor_event_bus.rs` の5か所は #2454 で無くしました。バスを使っている間に購読者がプールのスレッドで止まることがあり、どちらも断ってはならないからです。今のバスは、購読を指すポインタだけを守る `LockCell` を待ちます。

`GatedExecutor` の permit は、ガードを関数の間で渡します（`take_permit` が `spin::MutexGuard` を返し、`executor_value.rs` の `with_permit` が受け取る）。閉区間の形に直すと、`with_permit` が `take_permit` の閉包の中で動く形になります。#688・#689 の「再入か、別の文脈か」の判定と、`already borrowed` の panic（D5）は、`try_lock` が偽を返したときに今と同じ判定をすれば変わりません。 終了のコールバックの位置も保ちます。今の `with_permit` は、持ち主の記録を消して permit を手放してから、終了のコールバックを走らせます（`executor_value.rs` の `drop(permit)` の後の `run_callbacks`）。閉区間の形でも、コールバックは区間の中で取り出すだけにし、区間を抜けてから走らせます。区間の中で走らせると、コールバックが `register_on_termination` などで `Executor::lend` を通ったとき、記録は消えているのに permit は持たれているので、`already borrowed` で panic します。

### 3.3 段の分け方

障害の種類で段を分けます。各段は、移した箇所の試験と loom の筋書きで閉じます。

| 段 | 対象 | 障害 | 直し方 |
|:---|:---|:---|:---|
| 1 | `GatedExecutor` の permit（#1191）、`CoordinatedShutdown` の `driver`・`reason`（#1229） | permit はガードを関数の間で渡す。`GatedExecutor::new` が `const fn` | §3.2 の閉区間の形にする。factory は `Executor` の生成時に受け取る |
| 2 | 系の中で作られ、factory が届く所（`dead_letters_shared`、`shared_trampoline`、`dispatcher_task_executor`、`routed_endpoint`、`task_holder`、`ask_protocol`、`coordinated_shutdown` の残り、`termination_future`、`executor_value` の5つ） | 障害なし | 生成元から `&dyn LockFactory` を渡す |
| 3 | `SpinLockFactory` を直に使う `LockCell` の4つ | factory が生成の場所まで来ていない | 段 2 と同じ |
| 4 | 公開型で、利用者が factory 無しに作るもの（`Switch`、`Index`、`EventStream`、`EventStreamBus`、`ActorEventBus`、`AtomicCancellable`、`Fsm`、`LightArrayRevolverScheduler`）と `test_support` の3つ | `pub fn new` に factory を渡す場所が無い | `SpinLockFactory` を既定にして `LockCell` に乗せる。検知は `LockCell` に入るので（§4.2）、factory が spin のままでも効く。`Switch` は #1282 で再入可能なモニタになるので対象から外れる |
| 移さない | `spin::Once` の4つ、`wait_drivers`・`reservation_tracker`・`GatedExecutor` の `const fn` の生成 | 1回だけの初期化。`const fn` | `Once` は初期化の中で同じ `Once` を読まない限り再入しない。`const fn` は段 1 で外すか、移さない理由を一覧に残す |

段 2 と段 4 の境は、型を作るのが系か利用者かで決まります。上の割り振りは付録 A の「pub fn ctor」の列と型の公開範囲から付けた見込みで、各段の着手時に生成の経路を確かめます。

段 0 として、付録 A の数えを試験にし、直の `spin::Mutex` が増えたら落とすこともできます。これは他の PR を止める規則なので、入れるかはオーナーの判断です。オーナーは入れると決めました（2026-12-08）。検査は #1979（PR #1982）で、2026-12-08 時点では未導入です（オーナー判断で、CI の振り返りの後に入れる）。

### 3.4 移した結果と移さない一覧（2026-12-08）

§3.3 の段は、実際には open の PR と同じファイルに触らない所から、同じ責務の数か所ずつ移しました（2026-12-07 決定）。§3.3 の「段」と PR は1対1になっていません。移した PR は次のとおりです。

| まとまり | PR |
|:---|:---|
| `CoordinatedShutdown`・`TerminationFuture`・終了の監視役（#1229 の箇所。loom で #1229 の形を退ける負の対照つき） | #1652 |
| `DeadLettersShared`・`SharedTrampoline`・`TaskHolder`・`Index`・`AtomicCancellable`・`LightArrayRevolverScheduler`・FSM のタイマーの表・`test_support` の共有の状態・`ActorEventBus` | #1637 |
| `EventStreamBus`・`ReentrantGuard` | #1667 |
| `EventStream` の `setup`・actor の MDC の共有 | #1809 |
| `RoutedEndpoint`・`DispatcherTaskExecutor` の `event_stream`・同期の `set_state` の `data` | #1736 |
| 系の型の表（`control_messages`・`not_influence_receive_timeout`） | #1741 |
| unsubscriber の debug の受け手の残り | #1745 |
| アクターの終了の callback の入れ物 | #1755 |
| 同期の `set_state` の返答 | #1838 |
| 系の `event_sink` | #1928 |
| `UnstartedQueue`・`ExecutionContextExecutor` | #1946 |
| ScatterGather の返答の受け口 | #1961 |
| `WaitDrivers`・`ReservationTracker` | #1970 |
| `static` の `REPORTING`（`dispatch_failure_reporting.rs`）・`WAITING_HOLDS`（`gated_executor.rs`） | #1962 |

§3.3 で「移さない」に入れた `wait_drivers`・`reservation_tracker` の `const fn` は、`static` や `const` の文脈で使う呼び手が無かったので、`const fn` をやめて移しました（#1970）。

`REPORTING` と `WAITING_HOLDS` は、どちらも系や `EventStream` をまたいで同じ実行文脈の状態を共有するガードであるため、`static` のまま残します（`REPORTING` は `report_from` が同じ文脈番号を取得できる場合に別ストリームへの入れ子報告も標準出力へ逃がし、文脈番号が無い場合や境界ごとに別番号になる場合は最初の入れ子報告を publish する、`WAITING_HOLDS` は異なる2つの系の間で待ちが循環するのを W1 で防ぐ）。`LockCell<T, L = Box<dyn RawLock>>` に `StaticLockCell<T> = LockCell<T, SpinRawLock>` と `const fn new_static` を足し、port の公開 API を変えずに既存の `LockCell::with`（`OwnerRecord` と `held_at` による名前・両方の場所つきの再入 panic）を2箇所へ届けました（#1962）。`SpinRawLock` は既存の `RawLock` 実装をそのまま使うため、`no_std`・`thumbv7em` 互換と `syn-check` の `lock-callback`（allow なし）を保ち、既存の `LockCell<T>` にも実行時の分岐や大きさの増加はありません。

まだ移していないのは `ask_protocol.rs` と `dispatcher_pool.rs` です。どちらも open の PR（`ask_protocol.rs` は #1721、`dispatcher_pool.rs` は #1843）が同じ行を書き換えているので、そのマージの後に移します。

次の4つは移しません。段0の検査（#1979、PR #1982）は、入ればこれらだけを数えない形にします。2026-12-08 時点で段0の検査は main に入っておらず（オーナー判断で導入を待っている）、`scripts/check_fast_gates.sh` にもありません。それまで、これら以外の直の `spin::Mutex` を止める検査はありません。一覧に足すにはオーナーの許可が要ります。

| 場所 | 区分 | 理由 | 移す issue |
|:---|:---|:---|:---|
| `kernel::sync::lock` | 定義 | 取れなければ `already borrowed` で panic する、直の `spin::Mutex` を受ける関数そのもの。使うのは permit だけ | （permit と一緒） |
| `SpinRawLock`（`kernel/sync/spin_lock_factory.rs`） | 定義 | `LockCell` が既定で乗る port の `RawLock` の、spin による実装そのもの | — |
| `GatedExecutor` の permit | まだ移せない | ガードを関数の間で渡し、その間に利用者の work を走らせる実行の許可。§3.2 の閉区間にすると、利用者の work を `LockCell` の区間の中で呼ぶことになり、#1266 の `lock-callback` に当たる | #1737 |
| `FsmControl::SetState` の `data`（`test-support` の公開 enum） | まだ移せない | 公開 enum のフィールドなので、crate の中だけの `LockCell` を出せない | #1963 |

`spin::Once` は mutex ではなく、§3.3 のとおり移しません。`id_allocator.rs` の `critical_section::Mutex` は、64 bit の atomic が無い target のための critical section で、spin の mutex ではないので対象外です。

## 4. #1294：実行時の検知

### 4.1 持ち主の覚え方

`OwnerRecord`（`tools/lock-discipline-trial/src/owner_record.rs`）が、ロックを持つ文脈の番号を1つの atomic に持ちます。番号を書くのは、その文脈自身だけです。手放す前に消すので、自分の番号を読んだ文脈は、呼び出しのもっと外でロックを持っています。別の文脈は、古い番号か「誰もいない」を読むことはあっても、自分の番号は読みません。これは `GatedExecutor::is_held_by`（#688）と同じ論法です。

`OwnerCheckedLock`（`owner_checked_lock.rs`）は、取る前に記録と自分の番号を比べます。一致すれば、内側のロックに頼まず、名前を添えて panic します。`RawLock` の約束は、入れ子の `lock` に「panic してもよい、止まってもよい、入ってはいけない」と書いているので、約束は変わりません。区間が unwind しても、記録は消えます（`an_unwound_section_frees_the_owner_record`）。

文脈の番号は、製品と同じく `ExecutionHost::context_id` から読みます（`context.rs`）。試作の試験と計測は `tools/kernel-test-host` の host をリンクするので、`std` の adaptor と同じ thread local を通ります。

### 4.2 置き場

試作は2つの置き場を持ちます。`OwnerCheckedLockFactory` は `RawLock` を包む形で、adaptor が factory を包めば、場所を変えずに全部に効くことを示します。`CheckedCell`（`checked_cell.rs`）は `LockCell` の中に置く形で、製品にはこちらを勧めます。

- `LockCell::with` は `dyn` を通らない総称の関数なので、`#[track_caller]` で呼んだ場所を取れます。`CheckedCell` は、取るたびに `&'static Location` を1回 store し、取り直した場所と持った場所の両方を panic に添えます（試験 `a_reentry_names_both_call_sites`）。
- adaptor がどの factory を渡しても効きます。段 4 の `SpinLockFactory` 既定の所にも効きます。
- 名前は `LockCell::new(lock, name)` で渡します。`LockFactory::new_lock` は変えません。factory で名前を付けるなら、port の trait を変えることになります。

### 4.3 文脈の番号が無い host

`context_id` が `None` を返す host（`no_std` の既定）では、記録と比べるものがありません。そのときは内側のロックのまま振る舞います。spin なら回り続け、止まります（`a_host_without_context_names_keeps_the_inner_behaviour`）。`GatedExecutor` は境界の番号（`ShardBoundary::reentry_context_id`）に頼れますが、ロックの所からは境界が見えません。

一つの文脈しか動かない host（割り込みを止めて取る critical section のロックなど）では、「持たれているなら再入」と決められます。`RawLock` の doc が critical section の実装に求めている「ロックごとの旗を見て panic する」がこれにあたります。そうした host の adaptor が、自分のロックに旗を持てば足ります。kernel の検知とは別の物です。

### 4.4 #1282 との方向合わせ

#1282 の担当は、`Switch` を `ReentrantMonitor`（kernel の `sync`、持ち主の番号と入れ子の深さを atomic に持つ）にする方向で進めています（2026-12-06 時点、作業ツリー arowana、未コミット）。持ち主の番号の記録は、検知（一致したら panic）と再入（一致したら深さを足す）で同じ物です。#1282 が先にマージされる見込みなので、#1294 の段では `ReentrantMonitor` の持ち主の記録を `OwnerRecord` として取り出し、両方がそれを使う形にします。番号が無い host で待つ、という振る舞いもそろっています。

### 4.5 事例：typed の `StashBuffer` の貸し出し（#1312、PR #1313、2026-12-06 時点で未マージ）

`StashBuffer` は、`T: Send` だけで `Send` と `Sync` にしたい型です。ここでは、メッセージの `Clone`・`PartialEq`・利用者の関数をロックの下で呼ばずに済ませています。`Arc<T>` で共有すると `T: Sync` が要ります。メッセージごとの `spin::Mutex` の下で呼ぶと、`Clone` が同じ buffer の `contains` を呼ぶ形で止まります。

- buffer は各メッセージを key 付きの `Option<T>` で持ちます。読むときは、buffer のロックの中でその1件を `take` して貸し出し、ロックを外してから `Clone`・`PartialEq`・利用者の関数を呼びます。貸し出しは `Drop` で戻ります。panic の巻き戻しでも戻り、戻す先が `clear` などで消えていれば、ロックの外で drop します。
- 貸し出し中の1件をもう一度読むと、止まる代わりに `StashBuffer: the message at position N is lent out ...` で panic します。同じスレッドの再入でも、別スレッドでも同じです。
- 原典は単一スレッドで値を共有して読めるので、`docs/pekko-differences.md` に「環境の違い」として載っています。回帰は `crates/actor-typed-testkit/bundle/tests/stash_buffer_lock_test.rs` です。

これは「利用者のコードをロックの外で呼ぶ」構造の直し（#1266 の規則が求める形）と、「止まる代わりに理由つきで落とす」#1294 の方針を、値の単位で組み合わせた例です。ロックの単位の検知（§4.1）が届かない所、つまり値を取り出してロックを外した後の再入でも、同じ方針で失敗を説明できます。逆に、この形はロックの中身ごとに貸し出しの状態を設計する必要があり、kernel のロック全体に一律にかぶせる仕組みにはなりません。#1294 の検知は、こうした個別の直しが漏れた所を受け止める網として置きます。

### 4.6 release でも有効にするか

勧めは「有効にする」です。費用は §6 のとおり1回の取得あたり数 ns から 10 ns ほど で、止まって原因が分からない失敗を、その場で名前つきの panic に変えます。`#[cfg(test)]` だけで入れることは、製品に試験専用の処理を置かない決まりに反するので、しません。

### 4.7 製品に入れた形（#1294）

§4.2 の勧めどおり、検知は `LockCell` の中に入れました（`crates/actor/kernel/src/kernel/sync/lock_cell.rs`）。

- 持ち主の記録は `OwnerRecord`（`kernel/sync/owner_record.rs`）です。#1282 の `ReentrantMonitor` が持っていた番号の記録を取り出したものです（§4.4）。`LockCell` が錠の隣に 1 つ持ちます。#2535 で `ReentrantMonitor` に代わった `ReentrantCell` は、持ち主の番号を自分の閉じた区間の中に持ちます。番号は `ExecutionHost::context_id` から読み、`None` の host では何も記録しません。
- `LockCell::new(lock, name, value)` で名前を受け取ります。今の14か所は `型::欄`（`Mailbox::gate`、`SharedTables::inner` など）で名付けました。
- `LockCell::with` は `#[track_caller]` で呼んだ場所を取り、区間の中で記録と場所を書きます。区間が戻るか unwind すると、記録を消してから手放します。
- 取得は、まず `RawLock::try_acquire` で空いているロックを取ります（#2379。それまでは `RawLock::try_lock`、#1286 段 1）。取れたら、区間は呼んだ側の関数の中でそのまま走り、戻るか unwind すると、ガードが記録を消してから `RawLock::release` を呼びます。閉じた区間しか走らせないロックは、`try_acquire` でそう答えるので、それまでと同じく `try_lock` で取ってみます。ロックが塞がっていれば、記録と自分の番号を比べ、一致すれば、ロックの名前、取り直した場所、持った場所を添えた `re-entrant lock` の文で panic し、一致しなければ `lock` で待ちます。§6 の推定どおり、取り合いのときに待つ側が毎回記録を読むことはなくなりました。
- release でも有効です（§4.6）。

回帰は `lock_cell_test.rs`（同じ文脈の取り直しが名前と両方の場所つきで panic する、別のスレッドは待つ、unwind の後は記録が消える、負の対照として同じ取り直しを検知の無い std のロックで行うと止まったままになる）と、`crates/actor/kernel/specs/impl/lock_owner_impl.qnt` の再生 `lock_owner_mbt_test.rs` です。再生は文脈2つで、セルの取得・取り直し・戻り・unwind、モニタの入れ子の取得と解放を、本物の `LockCell` と `ReentrantCell`（#2535 より前は `ReentrantMonitor`）に当てます。負の対照の変異は、unwind で記録を消さない版、待つ側が記録を上書きする版、モニタが深さを数えない版の3つです。

1回の取得の手順（取る、記録する、記録を消す、放す）には、専用のモデル `crates/actor/kernel/specs/impl/lock_take_release_impl.qnt` があります（#2379）。`lock_take_release_mbt_test.rs` が、2つの呼び出しを書いたロックと既定の実装のままのロックのそれぞれで、本物の `LockCell` に再生します。負の対照には、区間が unwind してもロックを放さないセル、放してから記録を消すセル、記録なしで区間を走らせるセルがあります。下の計測は #2379 より前のものです。

製品の `LockCell` での再計測（Apple M4 Pro、14 コア、1分の load average 5.6〜7.7、5回、各回は 200 万回の取得を 15 回の中央値。比べる相手は同じ `RawLock` を検知なしで閉区間で取る形）：

| 場合 | 検知なし | `LockCell`（検知つき） |
|:---|---:|---:|
| 単一スレッド、spin | 2.63〜2.71 ns | 5.44〜5.58 ns |
| 単一スレッド、std | 4.85〜4.97 ns | 6.54〜6.62 ns |
| 4 スレッドで取り合い、spin | 113〜177 ns | 47〜75 ns |
| 4 スレッドで取り合い、std | 21〜48 ns | 22〜25 ns |

取り合いの無い取得では、spin で +2.8 ns、std で +1.6 ns です。取り合いでは、検知つきが遅くなった回はありません。spin で検知つきが速いのは、`try_lock` に失敗してから `lock` に入るまでの間に、取り合う行への書き込みが減るためと推定します（確かめていません）。取り合いの値は回ごとに揺れが大きく、差の大きさは測れたとは言えません。

## 5. #1293：鍵の型

### 5.1 形

- `Level` はロックの段、`LockAfter<A>` は「段 A を持ったまま取ってよい」です。`lock_order!(Driver, Task, Switch)` が鎖と推移の impl を作ります。自分の後に自分は来ないので、同じロックの二度取りと同じ段の2つは、型が合いません。 試作は外の crate から使うので `LockAfter` を公開していて、使う側が自分の段に好きな関係（自分の後に自分、逆の順序）を足せます。そうすると、型の検査は抜けて、残るのは spin のロックの待ちだけです。kernel に入れるなら、`LockAfter` を crate の中だけの trait にし、順序は1か所の `lock_order!` で宣言します。
- `Key<L>` は「段 L より後のロックを持っていない」ことの証拠です。外から作れず、`Send` でも `Sync` でもありません。
- `KeyedCell::with(&self, key: &mut Key<A>, f: impl FnOnce(&mut T, &mut Key<L>) -> R)` は `LockCell::with` に鍵を足した物です。渡された鍵を可変で借りたまま、区間の中では段 L の鍵だけを渡します。
- 鍵の始まりは `with_root_key` です。ここだけは型で守れないので、同じ文脈が根の鍵を二度取ると実行時に panic します（`root_key.rs`）。`Waker::wake` や `Drop` のように形の決まった呼び出しは、鍵を受け取れないので、ここに来ます。 根を持つ文脈の表は `spin::Mutex<BTreeSet<usize>>` で、名前を足し引きする間だけロックを持ちます。数の上限は無く、ある文脈の根の取得が、別の文脈の根の終わりを待つことはありません。

鍵は大きさ 0 の型で、`no_std`（`thumbv7em-none-eabihf`）でもそのまま組めます。根の検査は `context_id` を使うので、番号の無い host では検査されません。

### 5.2 compile_fail の結果

試作の doc の試験（`cargo test --doc`）で示します。どれも、違反だけを除いた対の例がコンパイルされることも示します。stable の rustdoc は誤りの番号を確かめないので、番号は手で確かめました。

| 形 | 結果 | 対の例 |
|:---|:---|:---|
| 区間で渡された鍵で同じセルを取る | エラー（E0308。前の段が1つしかないと、rustc は段の不一致を型の不一致として出す） | 段が後のセルなら通る |
| 外の鍵で同じセルを取る | エラー（E0500・E0501、鍵の二重の可変借用） | 区間が終わってからなら通る |
| 順序に反して取る | エラー（E0308） | 順序どおりなら通る |
| 同じ段の別のセル（mailbox を2つ） | エラー。段では個体を見分けられない。デッドロックではない物も退ける、この方式の限界 | 一つずつなら通る |
| #1282 の `Switch`（action から同じ `Switch` を操作） | エラー | action が後の段を取るなら通る |
| 鍵を渡されない所（`Waker`）で鍵を作る | エラー（E0624、`Key::new` は非公開） | 根の鍵を取る。実行時に検査 |

### 5.3 費用

- 付録 A の数えでは、製品で直接ロックを取る関数が 400 あります（spin の取得 186 と `LockCell` の取得 315 を含む関数）。文字の照合による近似です。`LockCell` の取得は `.with(|` で数えていて、`executor_value.rs` の 238 のうち 236 は `inner.with(|` でした。`.with(` に関数を渡す形は数えていないので少なめに、thread local の `.with(|` があれば多めに出ます。そのすべてと、呼び手を推移的にたどった関数に、鍵の引数が増えます。推移の分は数えていません。
- そのうち 41 は公開の関数です。`Switch`、`Index`、`EventStream` などの公開 API に鍵が出ます。Pekko の API の形から外れるので、`docs/pekko-differences.md` に差分の行が増えます。
- 利用者の閉包をロックの中で呼ぶ所（#1282 から #1285 の形）は、公開 API が鍵を取らない限り、閉包の中が見えません。鍵を内部で作ると、穴が開きます。
- 同じ段の2つを同時に持てません。mailbox から mailbox へ移す処理などは、段を分けるか、鍵の外で書く必要があります。
- `'static` の閉包（登録する callback）には鍵を入れられません。鍵を要る処理は、根の鍵を取り直すことになり、実行時の検査に頼ります。

### 5.4 `LockCell::with` との関係

`KeyedCell` は `LockCell` に鍵の引数を足しただけで、区間の中身は同じです。同じセルに鍵なしの `with` と鍵つきの `with_key` を並べると、`with_key` の区間の中から同じセルの鍵なしの `with` を呼べてしまいます。これは型では防げず、コンパイルが通って、実行時に止まります。そこで、入れるならセルごとに型を替えます。あるセルを `LockCell` から `KeyedCell` に替えると、そのセルには鍵なしの取得が無くなり、そのセルを取る呼び手はすべて同じ変更で鍵を通すことになります。移す単位はセルで、部分系はセルを一つずつ替えて移します。替えたセルの中の区間から、まだ `LockCell` のままの別のセルを取ることは型で見えません。このため、部分系の移行は、その部分系が取るロックがすべて鍵を要る形になったときを完了とします。`LockCell` だけでなく、直に使う `spin::Mutex` も含みます。たとえば executor は `inner`（`LockCell`）のほかに permit（直の `spin::Mutex`）を持ち、permit を持ったまま `inner.with` を呼ぶので、permit も段を持つ鍵つきのロックにしないと、permit と `inner` の順序は鍵で検査されません。#1286 で直の `spin::Mutex` を port に寄せることが、鍵を入れる前提になります。鍵は大きさ 0 の型なので、鍵の受け渡しに実行時の費用は無いと推定します。根の鍵の取得は別で、文脈の番号を読み、共有の `BTreeSet` のロックの中で名前を足して消します。§6 の計測は根を1回取ってから 200 万回のループを回すので、この費用は含まれず、測っていません。公開の入口ごとに根を取る形にするなら、その段で測ります。§6 で `KeyedCell` が `dyn RawLock` より 1 ns 遅いのは、`LockCell::with` と同じ「閉包を `Option` から取り出し、結果を `Option` に入れる」扱いの分と推定します（確かめていません）。

## 6. 計測

`cargo run --release --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_bench`。Apple M4 Pro（14 コア）、他の作業と共用の機械で、1分の load average は 24〜45 でした。止められない負荷なので、5回の実行を時間を置いて並べ、ばらつきごと示します。各場合は区間の中で数を1つ足し、終わりに数が取得の回数と一致することを確かめます（後の2回で追加）。値は1回の取得あたりの ns の中央値です。

単一スレッド（1回 200 万回の取得を 15 回）：

| 場合 | 1 | 2 | 3 | 4 | 5 |
|:---|---:|---:|---:|---:|---:|
| `spin::Mutex` を直に | 1.85 | 1.85 | 1.92 | 1.79 | 1.84 |
| `dyn RawLock`（spin） | 2.31 | 2.28 | 2.32 | 2.32 | 2.21 |
| `OwnerCheckedLock`（spin） | 5.62 | 5.54 | 5.56 | 5.58 | 5.74 |
| `dyn RawLock`（std） | 5.85 | 5.76 | 5.86 | 5.88 | 6.02 |
| `OwnerCheckedLock`（std） | 9.10 | 9.06 | 9.17 | 9.11 | 8.66 |
| `KeyedCell`（spin） | 3.38 | 3.41 | 3.41 | 3.39 | 3.38 |
| `CheckedCell`（spin、場所の記録つき） | 6.94 | 6.61 | 6.94 | 7.10 | 6.92 |
| `host_context()` だけ | 2.66 | 2.73 | 2.73 | 2.81 | 2.60 |

取り合いの無い取得では、検知が spin で +3.2〜3.5 ns、std で +2.6〜3.3 ns 足します。`LockCell` の形どうし（`KeyedCell` と `CheckedCell`）で比べると +3.2〜3.7 ns です。5回のばらつきより十分大きい差です。そのうち約 2.7 ns は文脈の番号を読む分（`execution_host()` の `dyn` の呼び出しと thread local）で、残りは記録の store と load です。

4 スレッドで1つのロックを取り合う場合（1スレッド 200 万回を 7 回。壁時計の時間を全取得の数で割った値）：

| 場合 | 1 | 2 | 3 | 4 | 5 |
|:---|---:|---:|---:|---:|---:|
| `dyn RawLock`（spin） | 60.43 | 93.42 | 43.09 | 41.80 | 48.15 |
| `OwnerCheckedLock`（spin） | 42.51 | 61.04 | 51.08 | 48.28 | 52.75 |
| `dyn RawLock`（spin）、番号を区間の外で読むだけ | 44.59 | 81.51 | 61.01 | 25.90 | 47.01 |
| `dyn RawLock`（std） | 16.73 | 9.22 | 10.05 | 12.12 | 11.81 |
| `OwnerCheckedLock`（std） | 17.82 | 20.06 | 20.08 | 18.36 | 18.44 |

- spin の取り合いは、実行ごとの中央値が 26〜93 ns と揺れ、検知の有無の差はその揺れの中に収まります。判定は「差は測れない」です。番号を区間の外で読むだけの対照も同じ揺れの中にあり、前の短い計測で検知つきが速く見えたのは、この揺れと推定します。
- std の取り合いでは、検知が 5回中 4回で +6〜11 ns 足しました（中央値 9〜12 ns が 18〜20 ns に）。原因は確かめていません。推定では、持ち主の記録を持ち主が書き、待つ側が毎回読むので、同じキャッシュ行の取り合いが増えています。#1286 の `try_lock` があれば、まず `try_lock` を試し、失敗したときだけ記録と比べる形にできます。取り合いの無い取得では、番号を読む分は残ります。
- メッセージ1通あたりのロックの取得の回数は測っていないので、1通の処理の時間に占める割合は出していません。製品に入れる段で、mailbox の送受信の一巡を測って判断します。

## 7. 試作の中身と再現

- `tools/lock-discipline-trial/` は独立した workspace の crate です。製品の crate からは使いません。
- `cargo test --locked --manifest-path tools/lock-discipline-trial/Cargo.toml` が、検知の試験（`RawLock` を包む形 8件、`LockCell` の形 2件）、根の鍵の試験（4件）、doc の試験（compile_fail 6件と通る例 3件）を流します。panic を待つ試験は 10 秒まで待ち、止まることを確かめる試験は 300 ms 見て止まったとみなします。
- 負の対照：同じ取り直しを検知なしの std のロックで行うと、止まったままになることを、別スレッドと時間の限りで確かめます（`the_same_reentry_without_the_detector_hangs`、`the_switch_shape_of_1282_hangs_without_the_detector`）。spin で止まると CPU を使い続けるので、負の対照は std のロックで行います。
- `cargo check --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf` で、鍵と検知が `no_std` で組めることを確かめます。
- `scripts/check_pr.sh` と CI の `check` のジョブがこれらを流します。

## 付録 A：kernel のロックの一覧（main `4abe8061a`）

`cargo run --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_inventory` の出力です。「fns that lock」は、ロックを取る行を含む関数の数で、括弧の中は `pub fn` の数です。「const fn ctor」「pub fn ctor」は、spin の Mutex を作る行を含む関数がそれにあたるかです。「guard returned」は、ガードの型が関数の境を越えるかです。数えは文字の照合なので、近似です。

| file | `spin::Mutex` in code | spin Mutex made | spin Once made | LockCell (factory passed) | LockCell (SpinLockFactory) | spin acquisitions | LockCell acquisitions | fns that lock (pub) | const fn ctor | pub fn ctor | guard returned |
|---|---|---|---|---|---|---|---|---|---|---|---|
| kernel/actor/dead_letters_shared.rs | 1 | 3 | 1 | 0 | 0 | 7 | 0 | 6 (0) |  |  |  |
| kernel/actor/fsm.rs | 2 | 1 | 0 | 0 | 0 | 14 | 0 | 4 (1) |  | yes |  |
| kernel/actor/fsm_view.rs | 5 | 0 | 0 | 0 | 0 | 6 | 0 | 6 (5) |  |  |  |
| kernel/actor/shared_trampoline.rs | 1 | 1 | 0 | 0 | 0 | 3 | 0 | 2 (0) |  |  |  |
| kernel/actor/test_support/actor_handle.rs | 1 | 1 | 0 | 0 | 0 | 16 | 0 | 16 (8) |  | yes |  |
| kernel/actor/test_support/fsm_control.rs | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 (0) |  |  |  |
| kernel/actor/test_support/fsm_handle.rs | 1 | 3 | 0 | 0 | 0 | 23 | 0 | 23 (23) |  | yes |  |
| kernel/actor_system/coordinated_shutdown/coordinated_shutdown_future.rs | 2 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (2) |  |  |  |
| kernel/actor_system/coordinated_shutdown/coordinated_shutdown_value.rs | 5 | 2 | 0 | 0 | 0 | 18 | 0 | 10 (2) |  |  |  |
| kernel/actor_system/coordinated_shutdown/shutdown_task.rs | 2 | 1 | 0 | 0 | 0 | 3 | 0 | 3 (0) |  |  |  |
| kernel/actor_system/coordinated_shutdown/task_registry.rs | 4 | 2 | 0 | 0 | 0 | 7 | 0 | 5 (0) |  |  |  |
| kernel/actor_system/termination_future.rs | 2 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (2) |  |  |  |
| kernel/actor_system/wait_drivers.rs | 2 | 1 | 1 | 0 | 0 | 2 | 0 | 2 (0) | yes |  |  |
| kernel/actor_system/weak_actor_system.rs | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 (0) |  |  |  |
| kernel/dispatch/blocking_bounded_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 9 | 9 (0) |  |  |  |
| kernel/dispatch/message_queue/bounded_control_aware.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/dispatch/message_queue/bounded.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/dispatch/control_aware_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 5 | 5 (0) |  |  |  |
| kernel/dispatch/logger_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 3 | 3 (0) |  |  |  |
| kernel/dispatch/mailbox.rs | 0 | 0 | 0 | 1 | 0 | 0 | 17 | 17 (0) |  |  |  |
| kernel/dispatch/manual_executor.rs | 0 | 0 | 0 | 1 | 0 | 0 | 8 | 8 (0) |  |  |  |
| kernel/dispatch/priority_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 5 | 5 (0) |  |  |  |
| kernel/dispatch/reservation_tracker.rs | 2 | 1 | 0 | 0 | 0 | 2 | 0 | 2 (0) | yes |  |  |
| kernel/dispatch/unbounded_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/event/actor_event_bus.rs | 2 | 1 | 0 | 0 | 0 | 5 | 0 | 4 (3) |  | yes |  |
| kernel/event/event_stream.rs | 2 | 1 | 0 | 0 | 0 | 12 | 0 | 9 (4) |  | yes |  |
| kernel/event/event_stream_bus.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (1) |  | yes |  |
| kernel/executor/dispatcher_task_executor.rs | 4 | 1 | 0 | 0 | 0 | 3 | 0 | 2 (0) |  |  |  |
| kernel/executor/executor_value.rs | 15 | 5 | 2 | 0 | 1 | 21 | 238 | 193 (0) |  |  | yes |
| kernel/executor/gated_executor.rs | 4 | 1 | 0 | 0 | 0 | 2 | 0 | 2 (0) | yes |  | yes |
| kernel/executor/live_actors.rs | 0 | 0 | 0 | 1 | 0 | 0 | 13 | 13 (0) |  |  |  |
| kernel/index/index_value.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (10) |  | yes |  |
| kernel/pattern/ask_protocol.rs | 2 | 1 | 0 | 0 | 0 | 8 | 0 | 6 (0) |  |  |  |
| kernel/routing/routed_endpoint.rs | 1 | 1 | 0 | 0 | 0 | 6 | 0 | 6 (0) |  |  |  |
| kernel/routing/scatter_gather/reply.rs | 0 | 0 | 0 | 0 | 1 | 0 | 2 | 2 (0) |  |  |  |
| kernel/routing/scatter_gather/request.rs | 0 | 0 | 0 | 0 | 1 | 0 | 2 | 2 (0) |  |  |  |
| kernel/scheduler/atomic_cancellable.rs | 1 | 1 | 0 | 0 | 0 | 3 | 0 | 3 (1) |  | yes |  |
| kernel/scheduler/light_array_revolver_scheduler.rs | 1 | 5 | 0 | 0 | 0 | 19 | 0 | 14 (0) |  |  |  |
| kernel/scheduler/task_holder.rs | 1 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (0) |  |  |  |
| kernel/supervision/error_cause.rs | 0 | 0 | 0 | 0 | 1 | 0 | 1 | 1 (0) |  |  |  |
| kernel/switch/switch_value.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (10) |  | yes |  |
| kernel/sync/spin_lock_factory.rs | 2 | 1 | 0 | 0 | 0 | 2 | 0 | 1 (0) |  |  |  |
| kernel/sync.rs | 2 | 0 | 0 | 0 | 0 | 1 | 0 | 1 (0) |  |  | yes |

product: 27 files with a spin Mutex, `spin::Mutex` in code 70, spin Mutex made 36, spin Once made 4, LockCell factory passed 10, LockCell SpinLockFactory 4, spin acquisitions 186, LockCell acquisitions 315, fns that lock 400 (pub 41)

test_support: 3 files with a spin Mutex, `spin::Mutex` in code 3, spin Mutex made 4, spin Once made 0, LockCell factory passed 0, LockCell SpinLockFactory 0, spin acquisitions 39, LockCell acquisitions 0, fns that lock 39 (pub 31)
