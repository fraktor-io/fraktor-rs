# 設計：#234 1 つの ActorSystem を複数のスレッドで回す実行器（dispatcher の移植の前提）

[English](./issue-234-multithread-executor.md) | 日本語

[Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) の設計である。親は
[Issue #179](https://github.com/fraktor-io/fraktor-rs/issues/179)（台帳の unported を 0 件にする）。原典は
Pekko v2.0.0（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）。

状態：設計の案。設計の独立レビューは実施済み（2026-11-26、固定 `e702bbe`、判定は要修正。高 2・中 8・低 8）。
再レビュー（固定 `7ecb3f5`）の判定は承認（D2 を除く）で、低の指摘 7 件があった。指摘の処理と、それで変わった
箇所は §11 にある。再レビュー 2（固定 `29908ed`）は要修正（文書だけの小さな直し）だった。D1 は決定済み（オーナー、2026-11-26）。
D2 は承認済み（オーナー、2026-11-26、オーナー承認）で、
所有権モデルの決定文書もこの PR で改めた。tokio と embassy の adaptor を作れる形にするための C1〜C4 は、オーナーが決めた
（2026-11-26。§3.2、§3.7、§6 の段 0）。再レビュー 3（固定 `0415893`）の指摘と、オーナーの M1・M2 の決定は §11.5 にある。速さより Pekko の意味論を優先する指針（オーナー、2026-11-26）も、決定として
この PR に入れ、§7.5 をそれに合わせた。段 1 の実装は、この PR のマージのあとに別の issue と PR で行う。
この issue では実装しない。実装は §6 の段ごとに別の issue に分ける。

この PR に入れるものは 5 つである。

| ファイル | 中身 |
|:---|:---|
| `docs/design/issue-234-multithread-executor.md` | この文書 |
| `crates/actor/bundle/specs/mailbox_scheduling.qnt` | §5 の Quint 仕様。CI の `quint` ジョブが typecheck・test・run を流す |
| `docs/guides/porting-rules.md` | 所有権モデルの決定文書。D2 の承認を受けて、末尾に「改訂（2026-11-26）」の節を足した。条件 5 は、速さでは止めない形にした |
| `docs/guides/porting-rules.md` | 新しい決定。速さより Pekko の意味論を優先する（オーナー、2026-11-26） |
| `docs/guides/porting-and-design.md` | crate の作りの決定。fraktor-actor の kernel について no_std の要求が確定した節を足した（段 0 の根拠） |

## 1. 目的と範囲

### 1.1 目的

1 つの `ActorSystem` の中のアクターを、複数のスレッドで同時に動かせるようにする。そのうえで、次の Spec を移植できる状態にする。

- #179 の順番表の 38〜46：SystemMessageListSpec、DispatcherShutdownSpec、ControlAwareDispatcherSpec、
  PriorityDispatcherSpec、StablePriorityDispatcherSpec、MailboxConfigSpec、ExecutionContextSpec、
  BalancingDispatcherSpec、DispatcherActorsSpec、PinnedActorSpec、DispatcherActorSpec、ActorModelSpec
  （同じファイルの DispatcherModelSpec と BalancingDispatcherModelSpec を含む）、DispatchersSpec、
  CallingThreadDispatcherModelSpec
- [Issue #235](https://github.com/fraktor-io/fraktor-rs/issues/235) の ConsistencySpec

### 1.2 最小限、要るもの

上の Spec が実際に使う機能から逆算した。§8 の対応表が、ケースごとの根拠である。

| 要るもの | 使う Spec |
|:---|:---|
| アクターごとのメールボックスと、状態（idle、scheduled、running、suspended、closed） | すべて |
| 複数スレッドの実行器（固定のスレッド数、fork-join 相当の並列度の決め方） | ConsistencySpec、DispatcherActorsSpec、ActorModelSpec ほか |
| throughput と throughput の期限 | DispatcherActorSpec、ConsistencySpec（throughput = 1） |
| Pinned（アクター 1 つにスレッド 1 本） | PinnedActorSpec、ActorModelSpec（boss）、DispatchersSpec |
| Balancing（共有のキューを複数のアクターで分け合う） | BalancingDispatcherSpec、BalancingDispatcherModelSpec |
| CallingThread（送った側のスレッドでそのまま処理する） | CallingThreadDispatcherModelSpec |
| メールボックスの種類：unbounded、bounded（容量と push の待ち時間）、priority、stable priority、control-aware | Priority／StablePriority／ControlAware の各 Spec、MailboxConfigSpec |
| dispatcher の登録表（id での参照、別名、既定の dispatcher）。設定はコードで与える | DispatchersSpec、ほかの Spec の `withDispatcher` |
| dispatcher の観測口（register、unregister、suspend、resume、dispatch、shutdown の回数） | ActorModelSpec と、それを継承する 3 クラス |
| 外からの suspend／resume（内部 API） | ActorModelSpec「not process messages for a suspended actor」 |
| 住人がいなくなった dispatcher の自動停止と、再利用での再起動 | ActorModelSpec「dynamically handle its own life cycle」 |
| dispatcher を、クロージャを実行する場所として使う口（`Future { … }(dispatcher)` 相当） | ActorModelSpec、ExecutionContextSpec の一部 |
| システムの終了で、dispatcher のスレッドがすべて終わること | DispatcherShutdownSpec |
| testkit の待ち方：テストのスレッドがシステムを回さずに、届くのを待つ | 複数スレッドで動く Spec のすべて |

### 1.3 後回しにするもの

- 設定ファイル（HOCON）からの読み込み。dispatcher とメールボックスの設定は、コードで組み立てて渡す
  （G0b の承認済みの判断 E と同じ方針）。DispatchersSpec の「get config for dispatcher」などの 4 ケースは、
  設定の層を作るまで待つ（§8）
- deployment の設定と router（DispatchersSpec の deployment の 4 ケース。#179 の 47 以降の router の仕事）
- work stealing。fork-join 相当は、並列度の決め方（`parallelism-min`、`factor`、`max`）だけを写し、
  実行器は 1 本の共有キューを N 本のスレッドで取り合う形から始める（§3.5）。work stealing は計測で要ると
  分かってから
  その後 [#118](issue-118-std-fork-join.md) で、既定と内部のディスパッチャはワーカーごとに列を持つ実行器に替わった
- 仮想スレッド（JVM の機能。§8）
  （`affinity-pool-executor` は [#2695](https://github.com/fraktor-io/fraktor-rs/issues/2695) で、
  `fork-join-executor` の `blocking` による補償スレッドは [#2715](https://github.com/fraktor-io/fraktor-rs/issues/2715) で実装済み）
- Thread の interrupt（JVM の機能。Rust に同じものは無い。§8）
- 遠隔（remote）と cluster の dispatcher

## 2. 今の形の問題

### 2.1 どこが !Send なのか

試作（§10 の 1）で `assert_send` と `assert_sync` を `cargo check` した。E0277 が 9 件出る。原因は 3 つの型である。

| 型 | 場所 | 何が !Send か |
|:---|:---|:---|
| `ActorSystem` | `kernel/actor_system/actor_system_value.rs` の `ActorSystem` | `executor: Rc<RefCell<Executor>>`。`event_stream` の中の 2 つも |
| `WeakActorSystem` | `kernel/actor_system/weak_actor_system.rs` の `WeakActorSystem` | `executor: rc::Weak<RefCell<Executor>>` |
| `EventStream` | `kernel/event/event_stream.rs` の `EventStream` | `setup: Rc<RefCell<StreamSetup>>` と、中の `WeakActorSystem` |

外側の `Rc` を外しても、`Executor` 自体が Send ではない（試作 2）。中身の 4 か所である。

| 中身 | 場所 |
|:---|:---|
| `Box<dyn Actor>`（`Actor` に `Send` が無い） | `kernel/actor/actor_trait.rs` の `trait Actor`、`executor/actor_cell.rs` の `ActorCell::behavior` |
| `become` の枠 `Box<dyn FnMut(&mut ActorContext, Message)>` | `kernel/actor/behavior_stack.rs` の `type Frame`、`actor_context.rs` の `change_behavior`／`push_behavior` |
| 終了の通知 `Box<dyn Fn(&ActorRef)>` | `executor/executor_value.rs` の `type TerminationCallback` と `Executor::on_termination` |
| FSM の状態関数と遷移の関数（`Box<dyn FnMut …>`） | `kernel/actor/fsm.rs` の `type StateFunction` と `type TransitionHandler` |

`ActorRef`、`Props`、`Message`、`Envelope` は、すでに `Send + Sync` である（`ActorRef` は試作 1 で通る）。

### 2.2 !Send より深い問題

Send にしただけでは、アクターは同時には動かない。今の実行器は、次の 3 点で 1 本のスレッドを前提にしている。

1. **1 つのシャードに、ローカルのキューが 1 本だけある**（`executor/shard_queue.rs`）。メールボックスは
   アクターごとに無い。配送のたびに、`cells` を先頭から探して宛先を見つける（`Executor::deliver` の `self.cells.iter().position(…)`、
   アクターの数に比例する）
2. **アクターの文脈が、実行器全体を `&mut` で借りている**（`ActorContext { executor: &'a mut Executor }`、
   `actor_context.rs` の `ActorContext`）。子を作る、watch する、止めるといった操作は、実行器の表をその場で書き換える。
   子の `pre_start` は、親の `receive` の中で同期して走る（入れ子の枠、`enter_frame`／`finish_boundary`）
3. **アクターの間の操作が、メッセージではなく関数の呼び出しで進む**。監督の判断、`Terminated` の通知、
   子の停止の待ち合わせは、`pending_*` の表と枠の深さで、Pekko の順序をまねている

Pekko では、この 3 つは次の形である。アクターごとにメールボックスがある。アクターの間の操作は system message
（Create、Suspend、Resume、Recreate、Terminate、Supervise、Watch、Unwatch、Failed、DeathWatchNotification）で、
宛先のアクターを実行しているスレッドが処理する。複数スレッドにするには、この形に寄せる必要がある。

### 2.3 Rc と RefCell を、どこからどこまで置き換えるか

| 置き換える（段 1） | 置き換え方 |
|:---|:---|
| `ActorSystem.executor`、`WeakActorSystem.executor` | `Arc<spin::Mutex<Executor>>` と `sync::Weak`。`spin` はすでに依存にある |
| `EventStream.setup` | `Arc<spin::Mutex<StreamSetup>>` |
| `ActorEventBus.subscriptions`（`kernel/event/actor_event_bus.rs` の `ActorEventBus`。終了の通知の中から触る） | 購読の表と、watch している購読者の集合に分ける。購読の表はロックなしでバスが持ち、集合と外す予定の一覧と印だけを `Arc<spin::Mutex<…>>` で共有する（§2.4）。この形は #2454 で替えた |
| 上の 4 か所の中身 | `Actor: Send`、枠と FSM の関数に `+ Send`、`Fsm<S, D>` に `S: Send, D: Send`、終了の通知に `+ Send` |
| 単体テスト `actor_system_value_test.rs`（3 か所）と `actor_event_bus_test.rs`（2 か所） | `borrow` を `lock` に |

段 1 は段 0 のあとに行うので、この表の `Arc` は `kernel::sync::Arc`（§3.2 の C3）、`spin` は `portable_atomic` の機能つき
（C1）である。実行器全体のロック（`spin::Mutex<Executor>`）は、`try_lock` で再入を panic にするために要る一時のもので、
段 3〜4 で無くなる。そのため、C2 のロックの port には載せない。

| 置き換えない | 理由 |
|:---|:---|
| `adaptor/ask_driver.rs` の `thread_local!` の `RefCell<Vec<Step>>` | スレッドごとの登録表で、作りとしてスレッドをまたがない |
| `adaptor/random_id_generator.rs` の `thread_local!` の `Cell` | 同上 |
| testkit の `TestKitBase`、`TestKit`、`FraktorSpec` の `Rc<RefCell<Option<Instant>>>`（`within` の期限） | テストのスレッドだけが使う。ActorModelSpec でも、別のスレッドへ渡すのは `ActorRef` だけである |
| `kernel/event/scanning_event_bus.rs` の `Box<dyn Fn>` | システムが持たない、利用者の値である |

### 2.4 段 1 で Arc が増える場所

段 1 で `Rc` を `Arc` に替えるのは、次の 4 か所だけである。どれも、システムの制御の側の値（システムそのもの、
event stream の設定、バスの購読表）を共有するためのハンドルである。セル、メールボックス、`ActorRef`、配送の経路には
入らない。所有権モデルの言葉では、「スレッドの境界」の側の変更である。

| 場所 | 今 | 段 1 | 数 | 参照の数が動くとき |
|:---|:---|:---|:---|:---|
| `ActorSystem.executor`（`actor_system_value.rs` のフィールドと `ActorSystem::with_setup`） | `Rc<RefCell<Executor>>` | `Arc<spin::Mutex<Executor>>` | システム 1 つに 1 つ | 作るときと捨てるときだけ。`ActorSystem` のメソッドは参照の数を変えない（ロックの `try_lock` で CAS が 1 回） |
| `WeakActorSystem.executor`（`weak_actor_system.rs` のフィールド） | `rc::Weak` | `sync::Weak` | `downgrade` のたびに 1 つ。今の呼び出し元は `ActorSystem::with_setup`（event stream の分）、`ActorSystem::downgrade`、`adaptor/ask_driver.rs` の `attach_wait_driver`、testkit の `TestKit::with_settings`、`TestProbe::with_settings_and_name`、`TestLatch::ready` | メソッドを呼ぶたびの `upgrade`（原子操作の増減 1 組）。メッセージごとに走るのは 2 つの経路だけである。testkit が `WeakActorSystem::run_one` でシステムを回すときと、`attach_wait_driver` で登録した ask の待ち（`AskFuture::try_await_result` → `drive_until` → `step_system` → `WeakActorSystem::run_one`。adaptor の公開 API で、今の呼び出し元は testkit の `FraktorSpec::new` だけ）である。本番の実行の繰り返しは強い参照を持つので、走らない（再レビュー 2 の (b)）。§7.5 の S3 が同じ関数を通るので、速さはそこで測る |
| `EventStream.setup`（`event_stream.rs` のフィールドと `EventStream::new`） | `Rc<RefCell<StreamSetup>>` | `Arc<spin::Mutex<StreamSetup>>` | システム 1 つに 1 つ。`EventStream` を複製するたびに参照が 1 増える | 複製と、設定を読み書きするとき（購読、ロガーと unsubscriber の開始）。`publish` の経路では触らない |
| `ActorEventBus.subscriptions`（`actor_event_bus.rs` のフィールドと `ActorEventBus::new`） | `Rc<RefCell<Subscriptions>>` と `rc::Weak` | 購読の表はロックなしでバスが持つ。watch している購読者の集合、外す予定の一覧、`AtomicBool` の印を `Arc<spin::Mutex<…>>`（印は Mutex の外）と `sync::Weak` で終了の通知と共有する | バス 1 つに 1 つ。終了の通知の中に `Weak` が 1 つ | 購読、解除、終了の通知のとき。`publish` では、印を Acquire で 1 回読むだけで、ロックも参照の数も動かない（下の段落）。この形は #2454 で替えた |

**`ActorEventBus` の作りを替える（再レビュー 2 の (a)）**：今の `ActorEventBus::publish` は、イベント 1 件ごとに
`self.subscriptions.borrow().subscribers_of(&classifier)` で購読表を借りる。そのまま `Arc<spin::Mutex<_>>` にすると、
イベントごとにロックを取ることになり、制御プレーンとは書けない。そこで段 1 では、次の形にする。`ActorEventBus` は、段 1 で作りを替え、`publish` の経路からロックを外す。publish が読む購読の表（分類と購読者の組）は、ロックなしでバスが直に持つ（`publish` は `&mut self` で、バスは 1 か所だけが持つ）。終了の通知と共有するのは、watch している購読者の集合と「外す予定の一覧」と `AtomicBool` の印だけで、`Arc<spin::Mutex<…>>` に入れる。終了の通知は、集合から外し、外したときは debug のイベントを今と同じ時点で出し、外す予定の一覧に積んで印を立てる。`publish`、`subscribe`、`unsubscribe` は、まず印を Acquire で読み、立っているときだけロックを取って一覧を片づける。ふだんの `publish` はロードが 1 回だけで、ロックを取らない。
片づけの時点は変わるが、観測できる振る舞いは変えない。止まった購読者は、次の `publish` が宛先を決める前に表から外れるので、
止まった購読者には今と同じく届かない。止まった直後の `unsubscribe` も、先に片づけるので、今と同じく `false` を返す
（`tests/g0f_review_f_terminated_subscription.rs`）。debug のイベントは、終了の通知の中で今と同じ時点に出すので、
バスを使う前に debug のイベントを待つ `tests/event_bus_spec.rs` の「unsubscribe subscriber when it terminates」も、今と同じく通る。
最初はレビューの案どおり片づけと debug のイベントを両方とも次の操作まで遅らせる形を考えたが、それではこのテストが
壊れるので、watch している集合だけを共有する形にした。

**今のバスが購読を共有する形（#2454）**：段 1 の形は、ロックを `try_lock` で取り、取れなければ panic した（D5）。これは、
1 本のスレッドがシステムを回す段のための決まりである。段 5 からは、購読者がプールのスレッドで止まるので、終了の通知が、
バスを使っているスレッドと重なる。そのとき、どちらかが panic した。バスの呼び出しが失敗するか、止まった購読者が表に
残るかである。今のバスは、Pekko の `ManagedActorClassification`（`event/EventBus.scala:277-383`、v2.0.0）と同じ形にした。
購読は、書き換えない `Mappings` 1 つで表し、それを指すポインタを 1 つ置く。バスと終了の通知は、それぞれ自分が見た状態から
次の状態を作り、差し替える。相手が先に差し替えていたら、新しい状態から作り直す。ロックが守るのはポインタだけで、塞がって
いれば待つ。`subscribe` は 2 回差し替える。購読を足し、ログに出し、そのあとで購読者を watch する。Pekko の unsubscriber と
同じ順である（`event/ActorClassificationUnsubscriber.scala:44-50`）。すでに watch している購読者は、watch をそのまま残し、
2 回目の差し替えをしない（`actor/dungeon/DeathWatch.scala:36-49`）。だから、watch していなかった購読者の終了のログは、
必ず登録のログの後に出る。`unsubscribe` は、購読を外し、ログに出し、そのあとの差し替えで watch を外す
（`event/ActorClassificationUnsubscriber.scala:55-61`）。購読者が止まったときは、watch を外し、終了をログに出してから、
その購読者を表から順に外す。Pekko と同じく、まず分類としての削除で 1 回、そのあと購読 1 件ごとに 1 回ずつ差し替える
（`event/EventBus.scala:332-364`）。`publish` は今も Acquire のロード 1 回で済む。バスが最後に見た状態のアドレスを今のものと比べ、
その後に購読者が止まったときだけロックを取る。その代わり、`subscribe`、`unsubscribe`、購読者の終了は、表のうち変える部分を
写す。2 本のスレッドの手順は `crates/actor/kernel/specs/impl/actor_event_bus_swap_impl.qnt` で仕様にした。

この変更も、Arc をシステムの中に広く入れることになり、所有権モデルの決定に触れる。そのため、段 1 の実装は
D2 とあわせて待っていた（オーナーの訂正、2026-11-26）。D2 の承認を受けた決定文書の改訂では、この 4 か所を「制御
プレーンの共有」に当たるものとして書いた。段 1 の実装は、この PR のマージのあとに行う。

## 3. 型と API の形

### 3.1 移り方の方針：実行器は 1 つのまま、中身を段ごとに入れ替える

既存の `Executor` を残したまま、新しい実行器を横に作る形は取らない。監督、DeathWatch、stash、`become`、FSM、
event stream の意味論は、今の `executor_value.rs`（1787 行）と、それを確かめる既存のテスト 1148 件（`7ecb3f5`、
101 個のバイナリ）にある。2 つの実行器を並べると、
意味論が 2 か所に分かれ、新しい側は既存のテストで確かめられない期間が長くなる。

そこで、今の実行器の中身を、§6 の段に分けて入れ替える。どの段の終わりでも、既存のテストがすべて同じ実行器で
通ることを完了の条件にする。決定論的に回す今のやり方（テストのスレッドが `run_one` でシステムを回す）は、
「手で回す dispatcher」（`MessageDispatcher` と `ManualExecutor`）として残す。`ActorSystem::new(name, boundary)` で
作ったシステムの既定の dispatcher はこれにする。複数スレッドの dispatcher は、dispatcher を登録して作ったシステムで使う。
そのシステムでは、既定の dispatcher も複数スレッドにできる（DispatcherActorsSpec は `withDispatcher` を使わず、
既定の dispatcher の上で遅いアクターと速いアクターを並べて動かす）。

この方針は D1 として決まった（オーナー、2026-11-26）。条件が 2 つ付いている（§9.1）。1 つ目は、段 3 の設計の前に、
順序に頼っている既存のテストの一覧と、その直し方を作ること。2 つ目は、段 2 の型の形を、Balancing と、std の
ロックも使える形に合わせることである。

### 3.2 kernel（no_std）と adaptor（std）の分け方

adaptor には、std のスレッドプールのほかに、tokio や embassy が来ることがある（オーナー、2026-11-26、オーナー承認）。
そのため kernel は、std も、CAS（compare-and-set）の命令も前提にしない。今の crate には `#![no_std]` が無く、kernel も
no_std では build できない（std の prelude の `String`、`Vec`、`Box`、`format!` に暗黙に頼り、64 ビットの原子操作も使う）。
これは段 0（§6）で直す。段 0 のあとは、CI が thumbv7em（Cortex-M4。32 ビットの CAS はある）で kernel を `cargo check`
する。thumbv6m（Cortex-M0、RP2040。CAS が無い）は、段 0b（[Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)）
のあとに CI へ足す。段 0 の試作（再レビュー 3）では、C3 の別名を入れても thumbv6m に 39 件のエラーが残った。
`Arc<T>` から `Arc<dyn Trait>` への暗黙の変換（unsized coercion）が `portable_atomic_util::Arc` では stable で使えないことと、
公開 trait `EventSink` の `into_any(self: Arc<Self>)` が std の `Arc` 以外では受け手にできないことによる（オーナーの M2、2026-11-26）。

kernel が使う原子操作、Arc、ロックは、次の 3 つの決まりで扱う（オーナーが決めた、2026-11-26）。

| 番号 | 決まり | 中身 |
|:---|:---|:---|
| C1 | 原子操作は `portable-atomic` 越しにする | API は core と同じで、その型の幅に対応する原子操作がある target では core の命令になる。段 0 の thumbv7em では、64 ビットの更新に使うスピンロックに割り込みから再入すると止まる問題があった（§3.7、[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)）。64 ビットの原子操作がない target では、ActorRef の ID（`NEXT_ID`）、無名の子の名前（`NEXT_SPAWN`）、`DoubleLinkedList` の ID（`NEXT_LIST`）を critical section 内で採番する。排他実装は実行環境が提供する（単一コアでの割り込みマスクと復元は §3.7）。64 ビットの原子操作がある target では、この 3 用途も `portable-atomic` を使う。`MailboxStatus` は `portable-atomic` を使う。CAS の無い target では critical-section で代わりに行い、その実装は adaptor（embassy や HAL）が渡す。各ファイルが `portable_atomic` を直接 import し、`kernel::sync` からは再公開しない（段 0 のあとの直し。§11.9）。switch の `AtomicBool` は段 0 では core のままにし、CAS の無い target 向けの置き換えは段 0b（[Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)）で行う |
| C2 | ロックは kernel が持つ port 越しにする | 閉じた区間を渡す形にする。取ることと放すことを別々にできるロックのために、書いても書かなくてもよい呼び出しを 2 つ足した（下の「ロックの port」、#2379）。embassy-sync のロック（`CriticalSectionRawMutex`、`ThreadModeRawMutex`）と同じ形で、std の `Mutex`、`parking_lot`、`spin` でも作れる。ただし embassy-sync のロックは同じスレッドからの再入を許すので、それで作るときは再入を断る印を足す（§11.10 の `RawLock`）。システム全体の表も、この port を使う（再レビュー L6 の「spin のまま」は取りやめた） |
| C3 | Arc は kernel の中の別名 `kernel::sync::Arc` を使う | `cfg(target_has_atomic = "ptr")` なら `alloc::sync::Arc`、無ければ `portable_atomic_util::Arc`。target の cfg で選ぶので、kernel に `feature = "std"` を置かない決まり（syn-check の `cfg-std-forbid`）には触れない。所有権モデルの決定文書の「Arc」は、この別名を含む。CAS の無い target（thumbv6m、RP2040）も対象に入れる。ただし、その target で build できるようにするのは段 0b（#243）で、`Arc<dyn …>` の作り方と、`self: Arc<Self>` を使う公開 API の変更を含む |

| 置き場所 | 型（名前は案） | 中身 |
|:---|:---|:---|
| kernel `sync.rs` | `Arc`、`Weak`（別名だけ。原子操作の型は再公開しない） | C3。原子操作の型は各ファイルが `portable_atomic` を直接 import する（C1。syn-check の module-wiring のため、`kernel::sync` からは再公開しない。段 0 のあとの直し。§11.9）。`sync.rs` は `kernel.rs` で可視性なしの `mod sync;` として宣言する |
| kernel `sync/raw_lock.rs` | trait `RawLock: Send + Sync`（port） | `fn lock(&self, f: &mut dyn FnMut())`。閉じた区間を 1 つ走らせる。dyn で呼べる形なので、型引数が公開 API に伝わらない |
| kernel `sync/lock_cell.rs` | `LockCell<T>` | `Box<dyn RawLock>` と中身を持ち、`with(&self, f: impl FnOnce(&mut T) -> R) -> R` だけを出す。中は `UnsafeCell` で、unsafe はこの型の中に閉じる |
| kernel `sync/lock_factory.rs` | trait `LockFactory: Send + Sync`（port） | `RawLock` を作る。システムを作るときに adaptor が渡す。kernel の既定の工場は `spin`（`portable_atomic` の機能つき）で作る |
| kernel `dispatch/mailbox_status.rs` | `MailboxStatus` | `portable_atomic::AtomicU32` 1 つ。bit 0 が closed、bit 1 が scheduled、bit 2 から上が suspend の数（Pekko `Mailbox.scala:47-55` と同じ配置）。`set_as_idle`、`suspend`、`resume`、`become_closed` は compare-and-set の繰り返し。§3.8 の工夫 2 と 5 を段 2 で入れると、予約は `fetch_or` の 1 手になり、bit 2 が「system message がある」の印になって、suspend の数は bit 3 から上へ移る |
| kernel `dispatch/message_queue.rs` | trait `MessageQueue: Send + Sync` | `enqueue(Envelope)`、`dequeue`、`has_messages`、`number_of_messages`、`drain`。**閉じたかどうかは持たない**（下の「閉じる門」）。ただし、ドレインで閉じる列は別である。`UnboundedQueue` は #95 からこの形になった（[設計](./issue-95-lock-free-default-queue.ja.md)）。§3.8 の工夫 3 により、列そのものは adaptor が差し替えられる |
| kernel `dispatch/…` | `UnboundedQueue`、`BoundedQueue`（待たない）、`PriorityQueue`（stable の有無）、`ControlAwareQueue` | kernel の既定の列。`VecDeque<Envelope>` を `LockCell` で守る。ただし `UnboundedQueue` の送り手は、#95 からロックを取らない |
| kernel `dispatch/message_queue_factory.rs` | trait `MessageQueueFactory: Send + Sync`（port） | dispatcher の設定が持ち、メールボックスごとに列を作る。std と tokio はロックを使わない列、embassy は固定長の列を渡せる（§3.7、§3.8 の工夫 3） |
| kernel `dispatch/system_message.rs` | enum `SystemMessage` | Create、Suspend、Resume、Recreate、Terminate、Supervise、Watch、Unwatch、Failed、DeathWatchNotification、ChildTerminated |
| kernel `dispatch/mailbox.rs` | `Mailbox` | 状態、閉じる門、通常のキュー（`Arc<dyn MessageQueue>`。Balancing では team で共有）、system message のキュー、`ActorCell` を入れる場所（`LockCell<Option<ActorCell>>`）、dispatcher への戻りの辺（§3.4 の条件 2 により `Weak` か id）。1 アクターに 1 つ |
| kernel `dispatch/mailbox_run.rs` | `MailboxRun`（kernel が adaptor に渡す仕事） | `run(self) -> RunOutcome`。1 回の実行で、system message を処理し、通常のメッセージを throughput 件まで処理し、まだ残っているかを返す（§3.8 の工夫 1）。`RunOutcome::Again` は、run が読み直しで予約に勝った（scheduled の bit が立ったままの）状態で返す。adaptor は bit に触らず、受け取った仕事を `execute` で列に積み直すだけにする（予約を取り直さない。取り直すと、自分の立てた bit に阻まれて仕事を失う。Devin の指摘、PR #236）。`Idle` なら何もしない。`Idle` を返してよいのは、`set_as_idle` のあとに予約を読み直し、その予約に負けたとき（ほかの送り手が先に予約した、または仕事が無い）だけである。読み直して勝ったら `Again` を返す。この順を守らないと、`LostWakeup` と同じ取りこぼしになる。段 2 で、仕様の `finishIdle` と `finishRegister` に対応づける（再レビュー 3 の L2）。`Again` を積み直すときに `execute` が `Rejected` を返したら、ほかの予約と同じく §3.5 の扱い（1 回だけ試し直し、だめなら bit を下ろしてエラー）にする（再レビュー 5 の L3。bit を下ろす口は段 5 で I15 と一緒に入れる） |
| kernel `dispatch/message_dispatcher.rs` | `MessageDispatcher` | id、throughput、期限、住人の数、観測口、`register_for_execution`（Pekko `Dispatcher.scala:146` の形）、Balancing の team |
| kernel `dispatch/task_executor.rs` | trait `TaskExecutor: Send + Sync`（port） | `execute(Task) -> Result<(), Rejected>`、`shutdown`。`Task` は `MailboxRun` か、`Box<dyn FnOnce() + Send>`。これが kernel と adaptor の境目の 2 つ目（「このメールボックスを動かしてほしい」）である。断られたときの扱いは §3.5 |
| kernel `dispatch/manual_executor.rs` | `ManualExecutor` | 実行待ちのメールボックスを `VecDeque` に積むだけ。`run_one` が 1 つ取り出して回す。今の決定論的な回し方の後継 |
| kernel `dispatch/dispatchers.rs` | `Dispatchers`、`DispatcherConfig` | id から dispatcher への表、別名、既定の id。設定はコードで組む |
| kernel `dispatch/dispatcher_observer.rs` | trait `DispatcherObserver: Send + Sync` | 既定は何もしない `registered`、`unregistered`、`suspended`、`resumed`、`dispatched`、`shut_down` |
| kernel（既存） | `Clock` | throughput の期限を測る。今の port をそのまま使う |
| kernel（新しい port） | trait `Scheduler: Send + Sync` | 一度だけ後で動かす（`schedule_once(delay, task) -> Cancellable`）。dispatcher の停止の猶予（T9〜T11）に使う。原典は `prerequisites.scheduler.scheduleOnce`。adaptor はタイマーのスレッド（std）、`tokio::time::sleep`、`embassy_time::Timer` で、testkit は今の `ManualScheduler` で実装できる |
| kernel `dispatch/wake_signal.rs` | trait `WakeSignal: Send + Sync`（port） | `notify`、`wait(max)`。手で回す実行器に仕事が積まれたとき、または test actor にメッセージが届いたときに鳴らす。止まって待つ形なので、**std と testkit 用**である。tokio と embassy の adaptor は使わない。段 3 から使う（§3.6） |
| adaptor `thread_pool_executor.rs` | `ThreadPoolExecutor` | N 本までのスレッド。仕事が来ると起こし、暇なら終わらせる（[#2399](https://github.com/fraktor-io/fraktor-rs/issues/2399)）。1 本の列と `Mutex` と `Condvar`。スレッドの名前は `<システム名>-<dispatcher id>-<番号>`。生きたスレッドの join の完了を数える（T8、§8 の DispatcherShutdownSpec） |
| adaptor | `ForkJoinConfig::scaled_pool_size(min, factor, max)` | `ceil(コア数 × factor)` を `[min, max]` に収める（`ThreadPoolConfig.scaledPoolSize` と同じ式。ConsistencySpec が使う） |
| adaptor | `PinnedExecutor` | スレッド 1 本。持ち主のアクター以外の登録を断る（Pekko `PinnedDispatcher.scala` の `register`） |
| adaptor | `BlockingBoundedQueue` | 満杯のとき push の待ち時間だけ待つ bounded キュー（`Condvar` が要るので std） |
| adaptor | `CondvarSignal` | `WakeSignal` の std の実装 |
| adaptor | std のロックの工場 | `LockFactory` の std の実装。待つときにスレッドを休ませる（std の `Mutex`、または `parking_lot`。どちらにするかは段 2 で決める） |
| testkit | `CallingThreadDispatcher` | 送った側のスレッドで処理する。スレッドごとの再入のキューは `thread_local!` なので std の testkit に置く（Pekko でも testkit にある） |

**閉じる門（設計レビュー M4）**：閉じたかどうかは、キューではなく `Mailbox` が持つ。送るときは、門のロックの中で
「閉じているか」を見てから積む。閉じるときは、同じロックの中で閉じる。こうして I6（閉じたかを見ることと積むことを
分けない）を得る。閉じたあとの扱いは、キューが自分専用か共有かで分ける。

| キュー | 閉じるときにすること |
|:---|:---|
| 自分専用（Balancing 以外） | 残りの通常のメッセージを dead letters へ流す |
| Balancing の共有のキュー | 流さない。team の残りが処理する（原典 `BalancingDispatcher.scala:75-89` の `SharingMailbox.cleanUp`）。止まった一員宛てに後から来たものも共有のキューに積む（`:106-109`） |
| system message のキュー（どちらでも） | 残りを dead letters へ流す。閉じたあとに来たものも dead letters へ回す（§4.1 の I12） |

自分専用のキューでは、門とキューを同じロックで守ってよい（送るたびのロックは 1 回で済む）。

bounded のキューが満杯で、push の待ち時間だけ待つとき（`BlockingBoundedQueue`）は、門のロックを外して待つ。門を持ったまま
待つと、閉じる側も待たされる。門とキューが同じロックなら、取り出しも進まず、止まってしまう。空きができて起きたら、門の中で
閉じたかを見直してから積む。閉じていれば dead letters へ送る（I6）。待ち時間が切れたら、今と同じく dead letters へ送る。
この形は段 5 で入れる（Devin の指摘、PR #236）。§3.8 の工夫 3 で、ロックを
使わない列に替えるときは、門の作りも替える。その形は段 5 の設計で決め、`LateEnqueue` の負の対照が破れることを Quint で
確かめてから入れる。

**ロックの port（C2）**：ConsistencySpec はわざとコア数より多いスレッドを使う（`scaledPoolSize(1, 1.5, 2000)`）。
既定の dispatcher も `parallelism-min = 8` である（`reference.conf:478`）。スレッドがコアより多いと、ロックを持った
スレッドが OS に止められ、待つ側はスピンし続ける。`spin` のロックは公平でないので、送り手が多いと取り出しが飢える。
1 コアの組み込みでは、スレッド側がロックを持ったまま割り込みに入り、割り込みの中の実行器（embassy の InterruptExecutor）が
同じロックを取りに行くと、回り続けて止まる。そのため、ロックは adaptor が選ぶ。

| adaptor | ロックの工場 |
|:---|:---|
| std のスレッドプール | std の `Mutex`、または `parking_lot`（待つときに休む） |
| tokio | std と同じ。`.await` をまたいでロックを持たないことは、下の I16 が保証する |
| embassy | 割り込みからも触るものは `CriticalSectionRawMutex`、スレッドのモードだけで触るものは `ThreadModeRawMutex`。どちらも同じスレッドからの再入を許すので、再入を断る印を足して `RawLock` にする（§11.10） |
| kernel の既定（`ActorSystem::new` の手で回す dispatcher） | `spin`（`portable_atomic` の機能つき）。単一スレッドなので取り合わない |

`RawLock` の実装は、closure が panic で巻き戻っても、ロックを外す（再レビュー 3 の L4）。std の `Mutex` を使う実装は、毒
（poison）を無視して中身を取り出す。今の `ChannelBoundary` の `unwrap_or_else(|poisoned| poisoned.into_inner())` と同じ扱いで
ある。closure の中では値を移すだけ（上の `Drop` の決まり）なので、巻き戻りで中身が半端になることは無い。

閉じた区間は dyn 越しに走るので、closure が捕まえた値と返す値は、取るたびにメモリを通る。そこで `RawLock` に
`try_acquire` と `release` も置いた（#2379）。ロックがこの 2 つを書いていれば、`LockCell::with` は空いているロックを
`try_acquire` で取り、closure を呼んだ側の関数の中でそのまま走らせ、巻き戻るときも含めてガードから放す。塞がっている
ロックは、今までどおり `lock` で待つ。2 つとも既定の実装がある。既定の `try_acquire` は何も取らず、既定の `release` は、放す
ものが無いので panic する。`critical_section::with` の上のロックのように閉じた区間しか走らせないものは、既定のままにする。
`lock` は呼んだ側を眠らせることがあるので、kernel は、塞がっていると分かったロックにだけ `lock` を呼ぶ。そのために
`try_acquire` は、取らなかった理由を返す。`Held`（塞がっている）なら、kernel はすぐに `lock` で待つ。既定の答えである
`SectionsOnly`（閉じた区間しか走らせない）なら、この 2 つを置く前と同じように、先に `try_lock` で取ってみる。このロックの
1 回の費用は、`try_acquire` を呼ぶ分だけ、置く前より少し増える。割り込みを止めるロックがこの 2 つを書くときに守ることは、
`RawLock` の説明に書いた。kernel の側の手順は `crates/actor/kernel/specs/impl/lock_take_release_impl.qnt` で仕様にした。

**ロックの中で利用者のコードを走らせない（§4.1 の I16）**：`LockCell::with` の closure は、受け取った `&mut T` のほかに
触れない。closure の中で、`receive`、`pre_start` などのライフサイクルのフック、function ref の handler、`tell` を呼ばない。
`LockCell` は `pub(crate)` で、closure の型は `FnOnce(&mut T) -> R` に限り、`ActorContext` や `ActorRef` を渡す口を作らない。

`Drop` も利用者のコードである（再レビュー 3 の M3）。`with` の中で値を捨てると、利用者の型の `Drop` がロックの中で走る。
例えば、キューの `drain` や `clear` で `Envelope` を捨て、その `Message` の中身が最後の参照だった場合や、停止のときに
`Option<ActorCell>` を `None` にして `Box<dyn Actor>` を捨てる場合である。`Drop` の中で `tell` すれば、同じロックに
戻ってくる（spin なら回り続け、std の `Mutex` なら止まる）。そこで、`with` の中では値を外へ移すだけにし、捨てるのは
`with` を出たあとにする（例：`let drained = cell.with(|q| core::mem::take(q)); drop(drained);`）。

`ActorCell` もこの決まりに従う。1 回の実行の初めに、`with` の中で `Option::take` してセルを取り出し、ロックの外で
`receive` を回す。終わったら、`with` の中で戻す。取り出せなかったら（`None`）、ほかのスレッドが同じアクターを実行して
いることになるので、I1 の破れとして panic する（前の版の `try_lock` の検査の代わり）。ロックを取るのは 1 回の実行ごとに
2 回で、メッセージごとではない。今の実行器も、配送のたびにセルを表から外して戻している（`Executor::deliver`）。

セルの出し入れには、次の 2 つの決まりも付ける（再レビュー 3 の M3）。

- **セルを戻すのは、`set_as_idle` より前にする。**順が逆だと、bit を下ろした直後に別のスレッドが予約に勝って実行に入り、
  セルが `None` のまま見つかる。何も壊れていないのに、I1 の panic になる。前の実行と次の実行の間の見え方（I10）も、
  戻すときのロックの解放と、次に取り出すときのロックの取得がつなぐ（§3.5 の実行の順の 4 と 5）
- **`receive` が panic で巻き戻るときも、セルを戻す。**取り出しは drop guard で包み、巻き戻りでも `Drop` の中でセルを
  戻す。catcher の無い `ActorSystem::new` は、今も panic をそのまま外に出す。セルを取り出したまま巻き戻ると、次の実行が
  `None` を見つけ、誤った I1 の panic になるからである。guard がセルを戻すときも、上の `Drop` の決まりに従い、ロックの
  中では戻すだけにする
- CallingThread（段 7b）は、同じスレッドの再入を、セルを取り出す前に thread-local の「処理中」の印で見分け、後回しにする。
  （#259 で改めた：再入は、実行中の run が持つメールボックスの scheduled の bit で後回しになり、別の印は要らない。§11.15）
  取り出したあとで見分けると、取り出せないことが I1 の panic と区別できない

**ロックの順序**：

| 順 | ロック | 持ってよい間 |
|:---|:---|:---|
| 1 | `ActorCell` を入れる場所 | 取り出すときと戻すときだけ。`receive` の間は持たない |
| 2 | システム全体で共有する表（function ref、終了の通知、dispatcher の登録表など） | 読み書きの間だけ |
| 3 | メールボックスの閉じる門とキュー | 出し入れの間だけ |
| 4 | event bus の購読者の集合（§2.4） | 読み書きの間だけ |

- 1〜4 は、同時に 2 つ以上持たない。例外は、2 の表どうしの 1 つだけである。すべてのアクターの表の区間の中で、名前の木
  （`ActorTree`）のロックを取ってよい。アクターが両方に同時に現れるようにするためである。木の区間は、ほかのロックを取らない。
- Balancing（再レビュー L7）：門は一員ごと、通常のキューは team で共有するので、ロックが 2 つに分かれる。送るときは、
  門を見ずに共有のキューに積む（原典 `BalancingDispatcher.scala:106-109` は、止まった一員宛ても共有のキューに積む）。
  門は、閉じたかどうかと、#2439 まではその一員の system message のキューを守るだけに使う。したがって、Balancing でも門と
  共有のキューのロックを同時に持つことはない
- ロックを外してから送る。今の `EventStreamBus::publish_through`（`event_stream_bus.rs`。`state.lock().recipients_of(class)`
  で写してから送る）がこの形である。段 4 で共有の表を足すときも、これを守る。
- 待ち（スレッドの休止、bounded の push の待ち、testkit の待ち）は、どれも adaptor が行う（std は `Condvar`、tokio と
  embassy は `.await`）。

### 3.3 Send と Sync の境界

| 種類 | 型 |
|:---|:---|
| `Send + Sync` | `ActorSystem`、`WeakActorSystem`、`EventStream`（段 1 から）。`ActorRef`、`Props`、`Message`（今も）。`Mailbox`、`MessageDispatcher`、`Dispatchers`、システム全体で共有する表 |
| `Send` だけ | `Box<dyn Actor>`、`ActorCell`、`become` の枠、`Envelope`。一度に 1 つのスレッドだけが触る |
| Send にしない | `ActorContext<'a>`（1 回の実行の間だけ借りる）、testkit の期限の `Rc` |
| Send にならないまま | `ActorEventBus`。段 1 で購読表を `Arc` にしても、`classify: Box<dyn Fn(&E) -> ActorRef>` を持つので !Send のままである。システムが持つ値ではないので、害は無い（設計レビュー L8） |

`Actor: Send` は、公開 API を狭める変更である。`Rc` や `RefCell` を持つアクターは作れなくなる。試作 3 では、
リポジトリの中でコンパイルが通らなくなったのは単体テスト 2 ファイルの 5 か所だけで、どれも `borrow` から `lock` への
書き換えで済んだ。ほかの既存のテストは、書き換えなしでそのまま通った（§10 の 3）。Pekko のアクターも、
どのスレッドで動くかを選ばない。

### 3.4 ActorRef とメールボックス（D2：承認、オーナー 2026-11-26）

段 3 から、`ActorRef` が持つ `boundary: Arc<dyn ShardBoundary>` を、送り先を表す値に替える案である。

```rust
// 案。名前は段 3 で決める。
enum Endpoint {
  Mailbox(Arc<Mailbox>),             // セルのアクター
  Boundary(Arc<dyn ShardBoundary>),  // function ref、no-op、ほかのシステム
}
```

`tell` は、`Mailbox` なら門の中で `enqueue` してから `register_for_execution` を呼ぶ。等しさとハッシュは、今と同じく
id と世代だけで決める。宛先を探す線形の検索（§2.2 の 1）は無くなる。

**これは、承認済みの所有権モデルを改める変更である。オーナーが承認した（2026-11-26、オーナー承認）。**
オーナーの言葉は「つまり Pekko と似たようなスレッドモデルになるってことね。承認」だった。決定文書
（`docs/guides/porting-rules.md`）は、この PR で改めた（末尾の「改訂（2026-11-26）」の節）。改める前の
決定は、次のとおりだった。

- 「Arc / Rc は … ホットパス（cell / mailbox / ref / 配送）には置かない」（「原則として言語化」の節）
- スレッド境界を越える送信端の Arc は認めるが、「『境界』に閉じ込められ、シャード内のホットパスには入らない」（「それでも Arc / Rc が残る場所」の節）
- 移植の規約の要約（`docs/guides/porting-rules.md` の「所有権モデル（accepted）」）も、
  「ActorRef は id＋世代番号の値」「親子・DeathWatch・購読は … 所有テーブル／登録表」としている。矛盾したら決定文書が優先する

Arc を置いてよいのは、メールボックスの入れ物（`Arc<Mailbox>`）だけで、予算はアクター 1 つに Arc 1 つである。対象は、
セルのアクターすべてのメールボックス（手で回す dispatcher を含む。複数スレッドで動かすために要る形）である。

この形では、アクターごとに `Arc<Mailbox>` があり、その中に `ActorCell` を入れ、`ActorRef` がそれを指す。メールボックスと
ref と配送の経路に Arc が入る。所有権モデルのスパイクで「実装 1 Arc 全面型」として測られ、単一スレッドで 7〜15 倍
遅かった形に近い（同じ文書の「スパイク結果」の節）。そこで、改訂は Arc を置く場所をメールボックスの入れ物だけに絞り、
次の条件を付けた。条件は決定文書の改訂の節と同じである。

| 条件 | 中身 | 確かめ方 |
|:---|:---|:---|
| 1 | 1. メールボックスの Arc は、1件さばくごとには複製しない。複製するのは、予約（idle から scheduled）のたびに1つだけ。送り手のハンドルを Envelope に入れるときの複製は、今の ActorRef の複製と同じ数にとどめる。 2. 1件あたりの原子操作の数は、今（宛先と送り手のハンドルで Arc を4つ複製）を超えない。段3 の複製の回数を数えるテストで、この数を確かめる。 | 段 3 の完了条件：`cfg(test)` の数え上げで、N 件の送受信での Arc の複製の回数を数える。今の `tell` は、宛先のハンドル（path と boundary）と送り手のハンドル（path と boundary）で Arc を 4 つ複製する。段 3 では、送り手のハンドル（path と mailbox）の 2 つと予約の 1 つで、計 3 つになる（再レビュー 2 の M2 の数え方。文言はオーナーが決めた、2026-11-26） |
| 2 | `Mailbox` から dispatcher、システム、dead letters へ戻る辺は、`Weak` か id にする。強い循環を作らない。**例外（オーナー承認、2026-12-26、#101）**：プールへ最初に渡してから閉じるまで、メールボックスは自分の実行器とシステムを `ExecutorLink` で強く持つ（[#105](issue-105-direct-hand-over.md#who-holds-whom)）。閉じると、この循環は切れる | 段 3 の設計の型と、`a_closed_mailbox_keeps_neither_its_executor_nor_its_system` で見る |
| 3 | 閉じるとき（I6）に、自分専用のキューを必ず dead letters へ流す。Envelope の送り手（`ActorRef` → `Arc<Mailbox>`）による循環を断つため。今の `Executor::stop_all` の doc が、境界について同じ理由を書いている | 段 3 の完了条件 |
| 4 | 終了したあとにメールボックスが解放されることを、テストで確かめる（`Arc::strong_count` か、`Weak::upgrade` の失敗） | 段 3 の完了条件 |
| 5 | 単一スレッドの速さを計り、報告する。速さでは作業を止めない（`docs/guides/porting-rules.md`） | §7.5 の測り方と報告の仕方。段 1、3、4、5 で報告する |

選ばなかった案 (B) は、`ActorRef` を id＋世代のままにし、配送のたびに並行の表（id → メールボックス）を引く形だった。
決定文書は変えずに済むが、`tell` のたびに表のロックと検索が要る。止まったアクター宛てを見分けるのにも、表の世代の検査が要る。

### 3.5 Dispatcher の種類とスケジューリング

| 種類 | 作り | 原典 |
|:---|:---|:---|
| Dispatcher（既定） | `MessageDispatcher` と `ThreadPoolExecutor`。throughput（既定 5）と期限（既定 0ms、つまりなし。`reference.conf:622-625`）。1 回の実行で最大 throughput 件を処理し、期限を過ぎたら次のメッセージを取らずに手放す | `Dispatcher.scala`、`Mailbox.scala:277` の `processMailbox` |
| fork-join 相当 | 上と同じ実行器で、スレッドの数を `scaled_pool_size` で決める。work stealing はしない（§1.3）。[#118](issue-118-std-fork-join.md) で置き換えた | `ForkJoinExecutorConfigurator.scala` |
| Pinned | アクターごとに dispatcher を 1 つ作る。throughput は `u32::MAX`、期限なし、スレッドは 1 本 | `PinnedDispatcher.scala` |
| Balancing | team の全員が 1 本の `MessageQueue` を共有する。`dispatch` は共有のキューに積み、宛先のメールボックスを予約し、だめなら team のほかの 1 人を予約する（teamWork） | `BalancingDispatcher.scala:106-125` |
| CallingThread | 送った側のスレッドで、そのまま処理する。そのスレッドがすでにそのアクターを処理中なら、終わってから処理する。配送は段 6 より先に #259 で入れる（§11.15） | testkit の `CallingThreadDispatcher.scala` |
| Manual（fraktor 独自） | `ManualExecutor`。テストのスレッドが `run_one`／`run_until_idle` で回す。`ActorSystem::new` の既定 | なし（今の G0b の回し方の後継） |

1 回の実行（Pekko `Mailbox.run`、`Mailbox.scala:262`）は次の順に進む。

1. セルを取り出す（§3.2。取り出せなければ I1 の破れとして panic。巻き戻りでも戻す drop guard で包む）
2. 閉じていなければ、system message をすべて処理する
3. 通常のメッセージを 1 件取り、`receive` に渡す。そのあと、また system message をすべて処理する。
   suspended でなく、throughput と期限が残っていれば、3 を繰り返す
4. セルを戻す（`set_as_idle` より前。再レビュー 3 の M3）
5. scheduled の bit を下ろす（`set_as_idle`）
6. もう一度予約を読み直す。5 と 6 の間に届いたメッセージを、ここで拾う（§5 の LostWakeup）。勝てば `RunOutcome::Again`、
   負ければ `RunOutcome::Idle` を返す（§3.2 の `MailboxRun`）

期限は、3 の繰り返しのたびに `Clock` で測る。期限を過ぎても、取り出した 1 件は最後まで処理する。

**実行器に断られたとき（設計レビュー M2）**：`register_for_execution` が compare-and-set に勝ったあと、
`TaskExecutor::execute` が `Rejected` を返すことがある（T7 で止めた直後や、T11 で作り直す前）。原典
`Dispatcher.scala:146-172` と同じく、1 回だけ試し直す。それも断られたら、scheduled の bit を下ろし（`set_as_idle`）、
event stream に `Error` を出して、呼び出し元にエラーを返す。bit を立てたままにすると、そのメールボックスは
二度と予約されない（I2 と I3 が破れる。§4.1 の I15）。

### 3.6 既存のテストと testkit

- `ActorSystem::new(name, boundary)` の既定の dispatcher は Manual にする。今と同じく、テストのスレッドが回す。
  `run_one`、`run_until_idle`、`await_envelope` の名前と意味は変えない
- 未登録の dispatcher の id：今は `Props::with_dispatcher` の名前を記録するだけで、使わない
  （`tests/supervisor_misc_spec.rs` の `counting_worker_props` が `pinned-dispatcher` などを未登録のまま使う）。`ActorSystem::new` で
  作ったシステムでは、未登録の id は既定の dispatcher に回す（今の振る舞いを保つ）。dispatcher を登録して作った
  システムでは、Pekko と同じく、未登録の id で `actor_of` を断る
- testkit の待ち方：今の `TestKitBase::receive_one` は、`run_one` で 1 件回し、無ければ `await_envelope` で境界を
  待つ（`test_kit_base.rs` の `await_one` と `receive_one`）。段 3 で、cell のアクター宛ての `tell` は境界を通らなくなる。そのままだと
  `await_envelope` は何も受け取らず、待ちは `POLL_INTERVAL` の眠りになる。複数スレッドのアクターは、テストの
  スレッドが回さなくても進む。そこで段 3 で、`await_one` を kernel の port `WakeSignal` を待つ形に替える。手で回す実行器に仕事が積まれたときと、
  test actor にメッセージが届いたときに、どちらも同じ合図を鳴らす。手で回すアクターだけのテストでは、今と同じ
  順序で回る
- `ask` の待ち（`adaptor/ask_driver.rs`）は変えない。手で回すシステムは登録した driver が回し、複数スレッドの
  アクターへの `ask` は、今の条件変数の待ちで返りを待つ（登録の無い宛先の経路で、すでにある）

### 3.7 tokio と embassy の adaptor の作り方

kernel と adaptor の境目は、次の 2 つだけである（§3.8 の工夫 1）。

- kernel から adaptor へ：「このメールボックスを動かしてほしい」（`TaskExecutor::execute(Task)`）
- adaptor から kernel へ：「メールボックスを決まった件数（throughput）だけ動かし、まだ残っているかを返す」（`MailboxRun::run`）

アクター 1 つにメールボックス 1 つ、という形は、どの adaptor でも変えない。adaptor が替えるのは、メールボックスを回す
場所（スレッド、タスク）、ロックの工場、通常のメッセージの列、時計、後で動かす仕組みだけである。

| 部品 | std のスレッドプール（段 5） | tokio | embassy |
|:---|:---|:---|:---|
| `TaskExecutor` | `ThreadPoolExecutor`。共有の列と `Condvar` で N 本までのスレッドが回す | `TokioTaskExecutor`。予約のたびに `handle.spawn(async move { run.run() })`。割り当てを減らすなら、常駐の N 本のタスクが共有の列と `tokio::sync::Notify` で回す | `EmbassyTaskExecutor`。`static CH: Channel<CriticalSectionRawMutex, Task, N>` を置き、`#[embassy_executor::task(pool_size = W)]` の worker のタスク W 本が `loop { CH.receive().await.run() }` で回す。`execute` は `try_send` で、満杯なら `Rejected` を返す（§3.5 のとおり、bit を下ろしてエラーにする） |
| `RunOutcome::Again` の扱い | 列の後ろへ積み直す | 同じ（`spawn` し直す） | 同じ（`try_send` し直す） |
| Pinned | 専用のスレッド 1 本 | 専用の常駐のタスク 1 本（止まって待つアクターなら `spawn_blocking` の上のスレッド） | 専用の静的なタスク 1 本 |
| 止まって待つアクター | Pinned か、別の dispatcher に置く | `spawn_blocking` で回す dispatcher に置く（Pekko の blocking 用の dispatcher と同じ考え） | 置かない（待つときは `.await` を使うアクターにする話で、この設計の範囲の外） |
| `LockFactory` | std の `Mutex` か `parking_lot` | std と同じ | `CriticalSectionRawMutex`、`ThreadModeRawMutex` に、再入を断る印を足したもの（§11.10 の `RawLock`） |
| 原子操作、Arc | core（`portable-atomic` はそのまま core の命令になる） | 同じ | 段 0 の thumbv7em では、`portable-atomic` の 64 ビット更新用スピンロックに割り込みから再入すると止まる問題があった（[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)）。64 ビットの原子操作がない target では、C1 の 3 用途のカウンターを critical section 内で更新する。アプリケーションは HAL や `cortex-m` などの排他実装を最終バイナリに組み込む。単一コア Cortex-M では、区間に入るときに採番を呼びうる通常割り込みをマスクし、区間を出るときに元のマスク状態に戻す。割り込み入力は [#263 の設計](issue-263-id-allocation.ja.md) §4 の順序で検証する。Cortex-M 実機での進行と割り込みの保留時間は未確認。CAS の無い target（thumbv6m、RP2040）は段 0b（#243）のあとで、`portable-atomic` の critical-section と `portable_atomic_util::Arc` |
| `MessageQueueFactory` | kernel の既定の列。段 5 でロックを使わない列に替えられる（§3.8 の工夫 3） | 同じ | 固定長の列（`heapless` の類。満杯は push の待ち時間 0 の bounded と同じく dead letters） |
| `Clock` | `SystemClock`（今のもの） | `tokio::time::Instant` | `embassy_time::Instant` |
| `Scheduler` | タイマーのスレッド | `tokio::time::sleep` を待つタスク | タイマーの列を持つ静的なタスクが `embassy_time::Timer` で待つ |
| testkit の待ち（`WakeSignal`） | `CondvarSignal` | 使わない（テストは `#[tokio::test]` の中で `.await` で待つ） | 使わない |

`MailboxRun::run` は同期のコードで、中で `.await` しない。アクターの `receive` も同期で、Pekko と同じく、止まって待たないことを
利用者に求める。

embassy で前提になるもの：

- アクターの数は動的なので、`alloc` が要る。global allocator（`embedded-alloc` など）を、アプリケーションが用意する
- critical-section の実装は、HAL か `cortex-m` の crate が渡す
- worker のタスクの本数 W と、列の長さ N は、コンパイル時に決める。N は「同時に生きているメールボックスの数と、
  実行を待つクロージャの数の和の最大」以上にする。I2 により、各メールボックスは列に高々 1 回しか入らないので、こうすれば
  混んでいるだけで満杯になることは無い。満杯で `Rejected` になるのは、止めたあとだけにする（原典と同じ。再レビュー 3 の L3）。
  §3.5 の扱い（bit を下ろしてエラー）は、仕事のあるメールボックスを予約されないまま残すので、混雑で起こしてはいけない

embassy の adaptor を作る段の完了条件に、[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263) を閉じる（割り込みから送っても止まらないこと）を含める。embassy では割り込みから送るのがふつうの使い方なので、この条件を満たさない限り embassy 対応とは言わない（オーナー）。

どの adaptor を作るかは、この設計の範囲の外である（§1.3）。この節は、kernel の port が、どの adaptor でも作れる形に
なっていることを示すためのものである。段 0 の CI（thumbv7em の `cargo check`）と段 0b の CI（thumbv6m）で、kernel が std なしで
build できることを守る。

### 3.8 Rust のアクター実装から取り入れる工夫

オーナーの調べ（2026-11-26）から、次の 6 つを、どの段で入れるかを決めた。どれも 1 アクター 1 メールボックスを保つ。
意味論（Pekko のテストと文書が利用者に約束している振る舞い）を変えるものは入れない
（`docs/guides/porting-rules.md`）。

根拠にした実装（オーナーの調べ役が clone した写し）：

| 実装 | commit | 見たところ |
|:---|:---|:---|
| embassy | `2436d8e` | `embassy-executor/src/raw/state_atomics.rs` の `run_enqueue`（`fetch_or(STATE_RUN_QUEUED)` で印を立て、もとが 0 だった呼び出し元だけが列に積む） |
| riker | `ccd4e5f` | `src/kernel/mailbox.rs`。`set_scheduled(false)` のあと、`is_scheduled()` を読んでから予約する 2 手で、予約の印の読みと書きが分かれている（Quint の `CheckThenAct` と同じ形の誤り） |
| ractor | `064c9fa` | `docs/message-scheduling.md`。アクターは約 1,000 万件／秒（約 100 ns／件）、素の tokio のチャネルは速い場合で約 8,000 万件／秒（約 12 ns／件） |
| tokio | `854013a` | `tokio/src/runtime/scheduler/multi_thread/worker.rs`。同じ worker が起こしたタスクを次に動かす枠（LIFO の枠）。続けて使うのは 3 回まで（`MAX_LIFO_POLLS_PER_TICK = 3`） |
| heph、ector | `3183f48`、`5196572` | メッセージを列の枠に直接入れ、1 件ごとの割り当てを避ける |

| 番号 | 工夫 | 入れるか | 段 | 中身と条件 |
|:---|:---|:---|:---|:---|
| 1 | kernel と adaptor の境目を「決まった件数だけ動かし、まだ残っているかを返す」と「このメールボックスを動かしてほしい」の 2 つにする | 入れる | 段 2（型）、段 3（配線） | `MailboxRun::run(self) -> RunOutcome` と `TaskExecutor::execute`（§3.2）。Pekko の `Mailbox.run` が最後に自分で `registerForExecution` を呼ぶところを、「まだ残っている」を返して adaptor に積み直させる形にする。予約の数の勘定は同じなので、Quint の `finishRegister` の意味は変わらない。tokio と embassy でも同じ形で作れる（§3.7） |
| 2 | 予約の印は `fetch_or` の 1 手で立て、0 から 1 にした送り手だけがプールに頼む | 入れる | 段 2 | `set_as_scheduled` を、`prev = fetch_or(SCHEDULED)` で、`prev` に scheduled も closed も無いときだけ予約する形にする。CAS の繰り返しより短く、CAS の無い target でも `portable-atomic` で書ける。suspend の数は見ない（Pekko の `setAsScheduled` も closed と scheduled の bit しか見ない）。そのため、送り手が「予約してよいか」を読んでから `fetch_or` するまでに、そのアクターが suspend されると、仕事の無い予約が 1 回起きうる（Pekko でも同じ）。その実行は何もせずに終わるので、利用者の見る振る舞いは変わらない。根拠は Pekko 2.0.0 の `Mailbox.scala` である。`setAsScheduled`（`:216`）が見るのは `shouldScheduleMask = 3`（Closed と Scheduled の 2 ビット）だけで、suspend の数（4 以上のビット）は見ない。suspend の確かめは `canBeScheduledForExecution`（`:255`）の別の読みなので、仕事の無い予約は Pekko でも起きる。今の仕様の I13 は、読みと書きを 1 手にまとめているので、この予約を禁じる。I13 を弱めるのは、意味論のずれを直すためではない（どちらの I13 も、Pekko が許す範囲の中で、利用者の見る振る舞いは同じ）。`fetch_or` の 1 手で予約するためである。弱めた I13 で Quint の検査を通したことと、強い I13 でしか捉えられない筋書きが無いことは、§3.10 にある。段 2 で、その形を仕様に入れてから実装する |
| 3 | キューのロックをやめ、adaptor ごとに列を差し替えられるようにする（std と tokio はロックを使わない列、embassy は固定長の列）。取り出す側はまとめて取る | 入れる。ただし kernel の既定の列はロックつきのまま。#95 からは、kernel の `UnboundedQueue` の送り手は、どの adaptor でもロックを取らない（[設計](./issue-95-lock-free-default-queue.ja.md)） | 段 2（`MessageQueueFactory` の port）、段 5（std のロックを使わない列）、embassy の adaptor（固定長の列） | 列は `MessageQueueFactory` で差し替える。ロックを使わない列では、門の作り（閉じたかを見ることと積むことを分けない。I6）を別の手で得る必要がある。その形は段 5 の設計で決め、Quint で `LateEnqueue` の負の対照が破れることを確かめてから入れる。取り出す側は、1 回の実行で throughput 件までをまとめて取る |
| 4 | メッセージを列の枠に直接入れ、1 件ごとの割り当て（`Box`）を避ける | 今は入れない | —（typed の層のゴールで考え直す） | 今の層は Pekko の classic（untyped）で、メッセージは何の型でもよい（`Message` は `Arc<dyn Any + Send + Sync>`）。型を消すために、1 件ごとの割り当ては残る。heph や ector は、アクターごとにメッセージの型が 1 つに決まる（typed）ので、列の枠に直接入れられる。typed の層を作るゴールで考え直す。`Envelope` そのものは今も `VecDeque` の枠に直接入っている |
| 5 | 「system message がある」の印を状態の語に同居させ、1 件ごとに system message の列を見に行かない | 入れる | 段 2 | `MailboxStatus` の bit 2 を印にし、suspend の数を bit 3 から上へ移す。送り手は、system message を積んでから印を立てる。実行する側は、印を下ろしてから列を空にする。この順を逆にすると、下ろす直前に積まれたものが取り残される。段 2 で、仕様にこの印と、順を逆にした負の対照を足してから実装する。#2439 で印をなくした。Pekko と同じく、system message の列の先頭が答える。bit 2 は使わない |
| 6 | 決まった件数（throughput）をさばいたら手放す。同じスレッドで送った相手は、次に動かす | 1 つ目はすでに入っている。2 つ目は入れる | 1 つ目は §3.5 と I7。2 つ目は段 5 | 1 回の実行で throughput 件まで処理して手放す（`throughputRespected`）。2 つ目は std のスレッドプールの最適化で、worker が `receive` の中で予約したメールボックスを、次に自分で動かす枠に置く。飢えを防ぐため、tokio と同じく続けて使うのは 3 回までにする。アクターの間の処理の順は、Pekko も約束していない（同じ送り手から同じ宛先への順だけを約束する）ので、意味論は変わらない |

### 3.9 1 回の実行で処理する件数（オーナーの訂正）と `run_one`

アクターは 1 回動かすと、throughput の N 件まで処理する（1 件だけではない）。この設計の §3.5、I7、Quint の
`throughputRespected`、§3.8 の工夫 1 と 6 は、どれもこの意味で書いている。

例外は、手で回す dispatcher の `ActorSystem::run_one` である。今の公開 API は「1 件だけ配る」（今の
`Executor::run_one` の doc）で、testkit は 1 件ごとに期限を確かめている（`TestKitBase::receive_one`）。そこで、
`run_one` は今と同じく 1 件だけ配る（手で回す dispatcher は、`run_one` から呼ばれたときだけ throughput を 1 として回す）。
`run_until_idle` は、件数に関係なく、仕事が無くなるまで回す。

`run_one` は、testkit が 1 件ずつ進めるための公開 API で、メールボックスの 1 回の実行（throughput の N 件）とは別のもの
である（オーナー、2026-11-26）。段 3 で、`ActorSystem::run_one` と `WeakActorSystem::run_one` の rustdoc を、次の案で書き直す。

```text
Delivers at most one message of the manually driven dispatcher and returns whether it delivered one.

This is a stepping aid for tests that check a deadline between messages; it is not one run of a
mailbox. A run of a mailbox handles up to `throughput` messages; `run_one` hands a single message to
a single actor and then returns, whatever the throughput of its dispatcher is. Use `run_until_idle`
to drive the system the way a dispatcher does.

It keeps running ready mailboxes that only have system messages to handle until it delivers one
message or nothing is ready, so `false` means there was nothing left to drive.
```

`run_one` が `false` を返すのは、実行待ちのメールボックスが無くなったときだけにする。実行待ちの先頭のメールボックスが
system message だけを処理して終わったときは、`false` を返さず、次のメールボックスを続けて回し、通常のメッセージを 1 件
配るか、実行待ちが空になるまで続ける。`TestKitBase::receive_one` は `false` を見ると待ちに入るので、ほかのメールボックスに
通常のメッセージが残ったまま待つことを防ぐためである（段 3。Devin の指摘、PR #236）。

throughput の件数や、1 回の実行の中の振る舞いを確かめるテスト（DispatcherActorSpec の「respect the throughput setting」
と「respect throughput deadline」、ConsistencySpec、§7.3 の P4、§7.5 の測り）は、`run_one` を通さない形で回す。複数スレッドの
dispatcher で回すか、手で回す dispatcher なら `run_until_idle` で回す。`run_one` で回すと throughput が 1 になり、確かめたい
ものが消える。

### 3.10 I13 を Pekko に合わせて弱める（§3.8 の工夫 2 の裏付け）

オーナー承認条件（2026-11-26）：弱めた I13 で Quint の検査を通し、今の強い I13 でしか通らない筋書き（反例）が無いことを示す。
scratchpad の写しの仕様で確かめた（§10 の 16）。この PR の `mailbox_scheduling.qnt` は変えていない。段 2 で、この形を
仕様に入れてから実装する。

**写しで変えたこと**：

- 送り手の予約を 2 手にした。1 手目の `register` は、予約してよいか（`canBeScheduled`）を読む。2 手目の `fetchOr` は、
  closed と scheduled の 2 ビットだけを見て、どちらも無ければ予約する（Pekko の `shouldScheduleMask = 3`）
- 弱めた I13 を `submittedWithWorkOrStaleRead` とした。「プールに入ったメールボックスに仕事が無いのは、送り手が 1 手目で読んだ
  ときには仕事があり、2 手目までの間に古くなったときだけ」である。幽霊の変数を 2 つ使う。`sawWork` は 1 手目で仕事を見た送り手、
  `staleSubmission` は、その送り手の 2 手目の予約が、仕事の無い状態で起きたことである
- I13 を外しただけの形も試した

**結果**：

| 確かめたこと | 強い I13（今の仕様） | I13 を外しただけ | 弱めた I13 |
|:---|:---|:---|:---|
| 2 手の予約の正しい形（30 手・3 万本、60 手・10 万本） | 違反（仕事の無い予約を捉える。これは Pekko でも起きる正しい振る舞い） | 違反なし | 違反なし |
| I13 以外の 11 の不変条件を 1 つずつ（30 手・2 万本） | — | すべて違反なし | — |
| 誤りの 6 つのモード | — | 6 つとも違反 | 6 つとも違反 |
| R4：suspend 中も通常のメッセージで予約する（空回りで CPU を使い続ける） | 違反 | **見逃す** | 違反 |
| R5：Resume で数が減らない／R6：失敗を親に伝えない／R12：外からの Suspend のあとの外からの Resume を捨てる | 違反 | 違反 | 違反 |
| R13：`fetch_or` が scheduled の bit を見ない（2 重に予約する） | — | 違反 | — |

**結論**：

- I13 を外しただけでは、R4 を見逃す。R4 は、強い I13 でしか捉えられない筋書きだった。
- 弱めた I13（`submittedWithWorkOrStaleRead`）は、R4 を捉え、正しい形（Pekko と同じ、仕事の無い予約を含む）を通す。
- 強い I13 でしか捉えられない筋書きは、この形では残っていない。段 2 では、この形で仕様を直す。

**段 2 で仕様を直して流し直した結果**（[Issue #250](https://github.com/fraktor-io/fraktor-rs/issues/250)、§11.6 の L2）：

`mailbox_scheduling.qnt` そのものを直した。写しとの違いは次のとおりである。

- 予約の経路のすべてを「読む → `fetch_or`」の 2 手にした。送り手（`register` → `fetchOr`）、system message の送り手と親の判断
  （`control`／`decide` → `regRead` → `regFetchOr`）、実行の終わり（`finishRegister` → `finishFetchOr`）である
- `sawWork` は、1 手目の読みのときの `hasWork` で書いた（`canBeScheduled` ではない）。`staleSubmission` は、`sawWork` の呼び出し元の
  `fetch_or` が、仕事の無い状態で予約したことである。プールから取られたときに下ろす
- §3.8 の工夫 5 の印 `sysFlag` を足した。system message の送り手は、門の中で積んで印を立てる（1 手）。実行は印を下ろしてから列を
  空にする。予約の 1 手目は、印ではなくキューを読む（印は、そのメッセージを処理したあとも立ったままのことがあり、印を読むと
  仕事の無い予約が増えて I13 が破れるため）
- 負の対照 `ClearFlagAfterDrain`（列を空にしてから印を下ろす）と、不変条件 `noHiddenSystemMessage` を足した
- #2439 で、印と、その 2 つの負の対照と、`noHiddenSystemMessage` を外した。それからは、system message はロックの無い列に
  並ぶ。その手順は `system_message_list.qnt` に書いてある

流したのは scratchpad の写しで、`init<モード>` と比べるための `invariantStrongI13`（`invariant` と強い I13）、`invariantNoI13`
（I13 を外した形）を足しただけである。backend は rust（60 手でも落ちなかった）。正しい形は typescript の backend でも流した。

| 確かめたこと | 強い I13 | I13 を外しただけ | 弱めた I13（`invariant`） |
|:---|:---|:---|:---|
| 正しい形（30 手・3 万本、60 手・10 万本） | 違反（30 手、60 手とも） | 違反なし（`max=31`、`max=61`） | 違反なし（`max=31`、`max=61`）。typescript の backend で 30 手・3,000 本、60 手・2,000 本も違反なし |
| I13 以外の 13 の不変条件を 1 つずつ（30 手・2 万本） | — | すべて違反なし | — |
| 誤りの 8 つのモード（30 手・2 万本） | — | 8 つとも違反 | 8 つとも違反（`ClearFlagAfterDrain` は typescript でも違反） |
| R4：suspend 中も通常のメッセージで予約する | 違反 | **見逃す** | 違反 |
| R5、R6、R12 | 違反 | 違反 | 違反 |
| R13：`fetch_or` が scheduled の bit を見ない | 違反 | 違反 | 違反 |

結論は写しのときと変わらない。強い I13 は正しい形を誤って断り、I13 を外すと R4 を見逃し、弱めた I13 は正しい形を通して、
R4 を含むすべての変異とモードを捉える。

## 4. 不変条件

### 4.1 メールボックスとスケジューリング

| 番号 | 不変条件 | 何が守るか | Quint の名前 |
|:---|:---|:---|:---|
| I1 | 1 つのアクターのメッセージを、同時に 2 つのスレッドが処理しない | scheduled の bit の compare-and-set に勝った 1 人だけが、プールにメールボックスを出す。実行の初めに `ActorCell` を取り出せなければ panic（§3.2） | `atMostOneRunner` |
| I2 | メールボックスはプールに高々 1 回だけ入る。閉じていない間、scheduled の bit は「プールにある、または実行中」とちょうど一致する | 同上 | `scheduledMatchesTheRun` |
| I3 | 仕事のある開いたメールボックスは、予約されているか、予約しに行く誰かがいる（起こし忘れが無い） | §3.5 の 6 | `noStrandedMessage` |
| I4 | suspended の間は `receive` を呼ばない。suspend の数を変えるのは、そのアクターを実行中のスレッドだけ（外からの suspend は Suspend の system message にする） | `should_process_message` を取り出しの直前に読む。system message は `receive` の外で処理する | `noInvokeWhileSuspended` |
| I5 | 閉じたあとは `receive` を呼ばない。closed は抜けられない | 閉じるのは `finishTerminate` → `detach` の中（子のいないアクターなら Terminate を処理した実行、子がいれば最後の ChildTerminated を処理した実行。T1〜T3）。以後 `set_as_scheduled` は失敗する | `noInvokeAfterClose` |
| I6 | 閉じたメールボックスは何も持たない。閉じたあとの通常のメッセージは dead letters へ行く | 閉じる門（§3.2）の中で見てから積む。閉じるときに、自分専用のキューの残りを dead letters へ移す（Balancing の共有のキューは流さない） | `closedHoldsNothing` |
| I7 | 1 回の実行で処理するのは throughput 件まで。期限を過ぎたら次を取らない | 実行のループの数え方 | `throughputRespected`。仕様が見るのは throughput だけで、期限は段 2 と段 5 の単体テストで見る（時間を仕様に入れない） |
| I8 | 受け付けたメッセージは、処理済み、キューの中、処理中、dead letters のどれかにある | I6 と、閉じるときに dead letters へ流すこと | `messagesConserved` |
| I9 | 同じ送り手から同じ宛先への順序は保つ（FIFO のキューで）。priority のキューは優先度の順、stable なら同じ優先度の中で FIFO | キューの実装 | Quint には無い。PBT（§7.3） |
| I10 | あるメッセージの処理で書いた値は、次のメッセージの処理から見える。次の処理が別のスレッドでも見える | scheduled の bit の操作を AcqRel、キューのロックと `ActorCell` のロックで acquire と release がつながる | Quint は逐次一貫なので扱えない。ConsistencySpec と stress テスト（§7.3） |
| I11 | system message は、実行の始めと、通常のメッセージ 1 件ごとのあとに、届いている分をすべて処理する。system message を追い越す通常のメッセージは、多くても 1 件（直前の処理し切りのあとで system message が届き、その直後に取り出したもの） | §3.5 の 1 と 2 | `systemBeforeNormal`（`drainDone` のあとでしか `startInvoke` できない。負の対照は `MessagesBeforeSystem`）と `noSystemSinceDrain`（空を確かめたあとで system message の処理を始めたら、列が空になるのを確かめ直すまで通常のメッセージを取れない。負の対照は `PartialDrain`。Devin の指摘、PR #236）。段 2 から `noHiddenSystemMessage`（開いたメールボックスの system message は、印が立っているか、印を下ろした実行が列を空にしている途中にある。負の対照は `ClearFlagAfterDrain`。§3.8 の工夫 5）も見ていた。#2439 で印と一緒に外した |
| I12 | system message も失われない。処理済み、キューの中、dead letters のどれかにある。閉じるときの残りと、閉じたあとに来たものは dead letters へ行く（DeathWatch のため。dead letters は Watch に DeathWatchNotification を返す） | 原典 `Mailbox.scala:318-338`、`:503-505` と同じ | `systemMessagesConserved` |
| I13 | プールに入ったメールボックスには、その実行でできる仕事が必ずある。ただし、予約した呼び出し元が 1 手目で仕事を読み、2 手目の `fetch_or` までに仕事が無くなった場合を除く（Pekko でも起きる空の実行。§3.10）。suspend 中を通常のメッセージで予約しない | `can_be_scheduled`（キューを読む。印は読まない） | `submittedWithWorkOrStaleRead`（段 2 から。強い形の `submittedOnlyWithWork` は `invariant` の外に残し、`staleReadSubmitsARunTest` で破れることを示す） |
| I14 | 何も進行中でない（送り手が途中にいない、実行も予約も無い、親の判断も待っていない、fatal のあとのシステムの終了も負っていない）とき、開いたメールボックスは、できる仕事をやり終えている。suspend されているのは、外からの Suspend がまだ Resume で打ち消されていないときだけ | I3 と、失敗のたびに親が Resume を返すこと | `settledMeansIdle`（幽霊の変数 `externalSuspendsPending` は、外からの Suspend で 1 増え、外からの Resume で 1 減る。再レビュー L5）。段 3 から、「何も進行中でない」に「catcher の無い panic（原典の fatal）のあとの、システムの終了が済んでいる」を含める（§11.11.7。fatal のあとに原典が約束するのはシステムの終了だけである）。catcher が捕まえた失敗は、親の判断が済むまで進行中なので、例外は無い |
| I15 | 実行器に断られたメールボックスに、scheduled の bit は残らない | §3.5 の「実行器に断られたとき」 | 段 5 で、実装より先に `mailbox_scheduling.qnt` に `reject` の動作と負の対照を足す（再レビュー L4）。止めた実行器の作り直しと合わせた形は `dispatcher_lifecycle.qnt`（段 6） |
| I16 | ロックの中で利用者のコードを走らせない。`LockCell::with` の closure の中で、`receive`、ライフサイクルのフック、function ref の handler、`tell` を呼ばない。利用者の型の `Drop` も走らせない（中では値を外へ移すだけにし、捨てるのは出たあと）。`ActorCell` は、実行の初めに取り出し、ロックの外で `receive` を回し、`set_as_idle` より前に戻す。`receive` が panic で巻き戻るときも、drop guard で戻す | §3.2 の「ロックの中で利用者のコードを走らせない」。`LockCell` は `pub(crate)` で、closure に `&mut T` のほかを渡さない | Quint には無い（ロックの区間は仕様の 1 手の中に入る）。段 2 の設計で、型と、セルを取り出せなかったときの panic のテストで確かめる |

### 4.2 状態の名前と、bit との対応

| 状態 | bit | 抜け方 |
|:---|:---|:---|
| idle | closed なし、scheduled なし、suspend 0 | 送り手か system message の予約で scheduled へ |
| scheduled | scheduled あり、プールのキューにある | スレッドが取り出して running へ |
| running | scheduled あり、スレッドが `run` の中にいる | 終わりに idle へ戻り、仕事があれば scheduled へ。Terminate を処理すれば closed へ |
| suspended | suspend の数が 1 以上（scheduled とは独立） | system message だけのために scheduled にはなれる。Resume の数が揃えば idle へ |
| closed | closed あり（ほかの bit は意味を持たない） | 抜けない |

Pekko の bit は scheduled と running を区別しない。running は「scheduled の bit を持ち、スレッドが `run` の中にいる」
ことで、Quint では作業者の段階（`Running`、`Invoking`、`Finishing`）で区別する。

### 4.3 停止と終了の順序

アクター 1 つが止まるとき（Pekko `FaultHandling.scala:247` の `finishTerminate`）：

| 番号 | 順序 |
|:---|:---|
| T1 | Terminate を受けたアクターは、まず自分が watch している相手をすべて unwatch する（原典 `FaultHandling.scala:185`。dead letters に Terminated が溜まらないように）。次に子のすべてに Terminate を送り、子の ChildTerminated がすべて揃うまで待つ。待つ間、通常のメッセージは処理しない |
| T2 | 子が揃ったら `post_stop` を呼ぶ。そのあと function ref を閉じる |
| T3 | dispatcher から外す（住人の数を 1 減らす）。メールボックスを閉じ、残りの通常のメッセージ、stash、system message を dead letters へ移す（I6、I12。Balancing の共有のキューは流さない） |
| T4 | 親へ ChildTerminated を、watcher へ Terminated（DeathWatchNotification）を送る。親が watcher でもあるときは、この順 |
| T5 | 終了の通知（`on_termination`）を呼ぶ |

したがって、watcher が Terminated を受けたとき、`post_stop` は終わっていて、そのアクターのメールボックスは閉じている。

システムの終了：

| 番号 | 順序 |
|:---|:---|
| T6 | `/user` の下を止め（T1 で深い方から）、次に `/system` の下を止める |
| T7 | 終わったら、登録した dispatcher のすべてを止める。新しい仕事を受け付けず、走っている仕事は最後まで走らせ、スレッドを終わらせる |
| T8 | `is_terminated` が true になるのは、T6 が終わったときである。スレッドを join で待ち切るのは `terminate` の呼び出し元ではない（アクターのスレッドから `terminate` を呼ぶと、自分を join して止まるため）。DispatcherShutdownSpec のように「いずれスレッドが 0 本になる」ことは、プールが作ったスレッドの join がすべて終わったことで確かめる。プールが自分で数える「生きている数」では、プールの勘定の外に漏れたスレッドを見逃すからである（設計レビュー L7） |

dispatcher の住人と自動停止（Pekko `AbstractDispatcher.scala:196-262`）：

| 番号 | 順序 |
|:---|:---|
| T9 | 住人は、付いているアクターの数と、走っているクロージャの数の和である。0 になったら、停止までの猶予（`shutdown-timeout`）を数え始める |
| T10 | 猶予の間に住人が増えたら、止めない（UNSCHEDULED、SCHEDULED、RESCHEDULED の 3 状態） |
| T11 | 止めた dispatcher に、あとで仕事や住人が来たら、実行器を作り直す（Pekko は `executorServiceDelegate.copy()` で作り直す）。止めた回数は観測口の `shut_down` で数える |

T9〜T11 は状態遷移なので、実装する段（§6 の段 6）で `dispatcher_lifecycle.qnt` を書く。案は §5.4。

## 5. Quint

### 5.1 仕様のファイル

`crates/actor/bundle/specs/mailbox_scheduling.qnt`（この PR に入れる）。1 つのアクターのメールボックスを、
送り手 2 人、プールのスレッド 2 本、外からの操作（Suspend、Resume、Terminate）、親の監督の判断で動かす。

仕様の `Terminate` は、**子のいないアクターの停止のすべて**を表す。それを処理した実行が `finishTerminate` まで進み、
dispatcher から外して、メールボックスを閉じる。子のいるアクターは、子が全員いなくなるまで「開いていて、
suspend されている」状態で待つ（T1）。この状態はこの仕様には無く、`actor_termination.qnt`（段 4a、§5.4）で扱う。

| 仕様の動作 | 実装で当たるところ |
|:---|:---|
| `send`、`register` | `ActorRef::tell` → 門の中で `Mailbox::enqueue` → `MessageDispatcher::register_for_execution` |
| `control`、`decide` | system message を積んで予約する（外からの suspend、親の Resume）。閉じていれば dead letters へ回す |
| `take` | プールのスレッドがキューから 1 つ取る |
| `processSystem` | `Mailbox::process_all_system_messages`。`Terminate` は、子のいない場合の `finishTerminate` → `detach` → 閉じる。残りの通常のメッセージも system message も dead letters へ移す |
| `startInvoke`、`endInvoke`、`failInvoke` | 1 件の `receive`。失敗したら自分を suspend し、親に Failed を送る |
| `decideFinish`、`finishIdle`、`finishRegister` | `run` の終わり。`set_as_idle` とその後の予約 |
| `closeOutside`（段 3 から。段 4a からはシステムの終了だけ。§11.12.11） | 実行器の同期の停止と、システムの終了（`stop_all`）。実行の外で閉じ、待っている `Run` を取り除く。外からの操作の 1 つとして `control` と同じ枝（`outside`）から選ぶ（§11.11.7） |
| `yieldRun`（段 3） | `invoke` が `Yield` を返して、実行が早く終わる（§11.11.2） |
| `failSystem`（段 3 から） | catcher が捕まえた system message の失敗。効果を残し、suspend して親に Failed を送り、残りの列を処理し続ける（§11.11.2） |
| `panicInvoke`、`panicSystem`（段 3 から） | catcher の無い panic（原典の fatal）での巻き戻り。guard がセルを戻し、印を立て直し、bit を下ろして予約し直す。そのメッセージは失われ、システムは終了を負う（§11.11.2） |

### 5.2 CI の決まりへの合わせ方

- 不変条件は `invariant`。§4.1 の I1〜I8、I11〜I14 の論理積である（段 2 から、I13 は `submittedWithWorkOrStaleRead`、I11 に `noHiddenSystemMessage` を足した）
- `run` は 38 本（段 3 から。段 2 は 25 本）で、名前はどれも `Test` で終わる。`Test` で終わる名前は `run` にしか使っていない
- 定数は `pure val`（`SENDERS`、`WORKERS`、`SENDS_PER_SENDER`、`THROUGHPUT`、`CONTROL_BUDGET`）。`const` は使わない
- 負の対照は、別のファイルや `--main` に分けず、同じモジュールの `mode` で切り替える。`init` は
  `initWith(Fixed)` だけなので、CI の `quint run --invariant=invariant` は正しい形だけを探す。誤りの形は、
  `initWith(<誤り>)` から始めて `.expect(not(<不変条件>))` で終わる `run` で、`quint test` が毎回確かめる

### 5.3 負の対照（直す前の誤り）

どれも、設計で避ける誤りである。誤りの形では不変条件が破れること、正しい形では破れないことを、両方確かめる。

| モード | 誤り | 破れる不変条件 | 確かめる `run` |
|:---|:---|:---|:---|
| `LostWakeup` | 実行の終わりに bit を下ろしたあと、もう一度予約しない | `noStrandedMessage` | `lostWakeupStrandsAMessageTest`（正しい形は `lateMessageIsRescheduledTest`） |
| `CheckThenAct` | bit を読んでから立てるまでが 2 手（compare-and-set でない） | `atMostOneRunner`、`scheduledMatchesTheRun` | `checkThenActRunsTheActorTwiceTest`（正しい形は `racingSendersSubmitOnceTest`、`secondWorkerFindsNothingToTakeTest`） |
| `ExternalSuspend` | 外からの suspend が数を直接変える | `noInvokeWhileSuspended` | `externalSuspendInterruptsReceiveTest`（正しい形は `suspendWaitsForTheRunnerTest`） |
| `LateEnqueue` | closed を見るのと積むのが 2 手 | `closedHoldsNothing` | `lateEnqueueLeavesAMessageInAClosedMailboxTest`（正しい形は `sendAfterCloseIsADeadLetterTest`） |
| `MessagesBeforeSystem` | 待っている system message を処理し切らずに、次の通常のメッセージを取る | `systemBeforeNormal` | `messagesBeforeSystemOvertakesTest`（正しい形は `systemMessageGoesBeforeTheNextMessageTest`） |
| `PartialDrain` | 空を確かめたあとに届いた system message を処理し始めたのに、処理し切る前に通常のメッセージを取る（前の版の仕様の Fixed がこの形を許していた。Devin の指摘、PR #236） | `noSystemSinceDrain` | `partialDrainLetsAMessageOvertakeTest`（正しい形は `startedDrainIsFinishedBeforeTheNextMessageTest`） |
| `ClearFlagAfterDrain` | 実行が system message の列を空にしてから印を下ろす（§3.8 の工夫 5 の順を逆にした形。段 2 で足し、#2439 で印と一緒に外した） | `noHiddenSystemMessage`、`systemBeforeNormal` | `clearFlagAfterDrainHidesASystemMessageTest`（正しい形は `systemMessageDuringTheDrainIsHandledTest`） |
| `DropSystemOnClose` | 閉じるときに残りの system message を捨て、閉じたあとの system message も捨てる。この仕様の最初の版（`e702bbe`）の誤りである（設計レビュー H2） | `systemMessagesConserved` | `dropSystemOnCloseLosesAWatchTest`（正しい形は `remainingSystemMessagesAreDeadLettersTest`、`systemMessageAfterCloseIsADeadLetterTest`） |
| `CloseDuringRun`、`KeepQueuedRun`、`PanicKeepsScheduled`、`PanicDropsSysFlag`、`PanicAsRecoverable`、`SilentSystemFailure` | 段 3 で足した 6 つ（§11.11.7 の表） | `noInvokeAfterClose`、`submittedWithWorkOrStaleRead`、`scheduledMatchesTheRun`、`noHiddenSystemMessage`、`settledMeansIdle`、`lossOnlyWhenFatal` | §11.11.7 の表 |

`LateEnqueue` は、Pekko でも起きうる取りこぼし（閉じた直後に積まれたメッセージが、dead letters にならずに消える）
である。この設計では、閉じる門の中で見てから積むので、起きない（I6）。これは、Pekko のテストと文書が許している振る舞いの
範囲の中で、選べる振る舞いを狭めることで、意味論のずれではない（`docs/guides/porting-rules.md` の例）。
I6 は、利用者への約束として、公開 API の文書には書かない（オーナーの M1、2026-11-26）。

`DropSystemOnClose` を避ける理由は DeathWatch である。原典の `Mailbox.scala:318-338`（`processAllSystemMessages`）は、
「if we closed the mailbox, we must dump the remaining system messages to deadLetters (this is essential for
DeathWatch)」としている。閉じたあとの `systemEnqueue`（`:503-505`）も dead letters のメールボックスへ回す。
dead letters が Watch を受けると、DeathWatchNotification を返す。捨ててしまうと、Terminate と同じ実行の中で後ろに
入った Watch が消え、watcher には Terminated が永遠に届かない（`expect_terminated` が時間切れになる）。

手で並べた `run` だけでなく、ランダムな探索でも違反が見つかることを確かめた（§10 の 6、10、14）。ただし、誤りのモードの
乱数の探索は CI の対象外で、手で流す確認である（CI の `quint run` は `init`、つまり正しい形だけを探す。誤りのモードを
毎回確かめるのは、`quint test` の決まった筋書きの `run` である）。手で流すには、`action init = initWith(<モード>)` に
書き換えた写しを `quint run --invariant=invariant` で流す。段 3 の時点（§11.11.10）では、20 手・1 万本で 12 のモードが
3 回とも違反を見つけ、`LostWakeup` と `SilentSystemFailure` は種に左右された（30 手・5 万本では 3 回とも見つけた）。段 3 の最初の版では、足した停止の遷移が trace を早く終わらせ、`LostWakeup` と
`PartialDrain` が 20 手・1 万本では見つからなくなっていた（再レビューで、`PartialDrain` は種によって見つかったり
見つからなかったりした）。停止を外からの操作の 1 つにまとめ直して、`PartialDrain` は 20 手・1 万本で安定して見つかるようになった（§11.11.10）。以下は段 2 までの記録である。
誤りの 6 つのモードから始めた `quint run`（20 手、1 万本）は、6 つとも違反を見つけた。再レビューで見逃していた変異 R12（外からの Suspend の
あとの Resume が効かない）も、幽霊の変数を数に替えた版では探索が見つけた。設計レビューで探索が見逃した変異 3 つ（suspend 中の
予約、Resume を失う、親に Failed を伝えない）も、I13 と I14 を足した版では探索が見つけた。正しい形は、CI と同じ
条件（20 手、1 万本）でも、60 手・10 万本でも違反が無かった。最初の版は、Apalache による 12 手までの有界の検証でも
違反が無かった（§10 の 8。直した版では流していない）。

### 5.4 この仕様で扱わないもの（後の段で書く仕様）

| 仕様（案） | 段 | 状態と不変条件 | 負の対照 |
|:---|:---|:---|:---|
| `actor_termination.qnt` | 段 4a、4b | T1〜T5。子の集合、「停止中で、開いていて、suspend されている」状態、post_stop、閉じたか、通知の順。段 4b から、失敗と監督（`Failed`、`Suspend`、`Resume`、`Recreate`、取り置き、all-for-one。§11.13.11） | `post_stop` の前に Terminated を送る。子が残っているのに閉じる（子の ChildTerminated が閉じたメールボックスに届く）。段 4b の負の対照は §11.13.11 |
| `dispatcher_lifecycle.qnt` | 段 6（I15 の部分は段 5 で `mailbox_scheduling.qnt` に先に足す） | 住人の数、停止の予定（UNSCHEDULED／SCHEDULED／RESCHEDULED）、実行器の生死、止めた回数。不変条件：住人がいる間は止めない、止めたあとの仕事は断らずに実行器を作り直す、断られたメールボックスの scheduled の bit は残らない | 作り直さない実行器（止めたあとの仕事が断られる）。断られたあとで bit を下ろさない（設計レビュー M2） |
| `balancing_team.qnt` | 段 7a | 共有のキュー、team の各メールボックス。不変条件：1 件のメッセージを処理するのは 1 人だけ、同じアクターが 2 スレッドで動かない、共有のキューに仕事があれば誰かが予約されているか予約しに行く、一員が止まっても共有のキューは流さない | 仲間が抜けるとき（`unregister`）に teamWork をしない。抜けた仲間が予約していた分が共有のキューに残り、誰も予約されない（原典 `BalancingDispatcher.scala:100-104` が teamWork を呼ぶ理由）。一員が止まるときに共有のキューを dead letters へ流す（M4） |

priority の順序、メモリの見え方（I10）、throughput の期限（I7 の後半）、CallingThread の再入は、Quint ではなく
単体テスト、PBT、stress テストで確かめる（§7）。

## 6. 段に分けた実装の計画

大きさは相対の見積もりである。基準は [PR #217](https://github.com/fraktor-io/fraktor-rs/pull/217)（#207：kernel の
API 3 つと単体テスト、8 ファイル）を 2 とする。どの段も、設計の差分があれば先に設計の独立レビューを通す。
どの段も「既存のテストがすべて通る」を完了の条件に含む。

始める前に要るもの：D2 は承認された（§9.2）。段 0 と段 1 は、この PR の承認とマージのあとに、別の issue と PR で始める。
速さの測り方と報告の仕方は §7.5 で決めた。段 1、3、4、5 では速さを測って報告するが、速さでは作業を止めない
（`docs/guides/porting-rules.md`）。止めるのは、各段の完了条件のうち、正しさの条件だけである。

| 段 | issue にする単位 | 中身 | 完了の条件 | 大きさ |
|:---|:---|:---|:---|:---|
| 0 | kernel を no_std で build できるようにする（オーナーの C4、2026-11-26） | crate は割らない。lib.rs を `#![cfg_attr(not(feature = "std"), no_std)]` にし、adaptor を `std` の機能（既定で有効）の後ろに置く（lib.rs は kernel ではないので、`cfg-std-forbid` には触れない）。kernel の各ファイルで `alloc` を明示して import する。`AtomicU64` の 3 か所（`NEXT_ID`、`NEXT_SPAWN`、`NEXT_LIST`）と、kernel のほかの原子操作を `portable-atomic` にする（C1。各ファイルが `portable_atomic` を直接 import し、`kernel::sync` からは再公開しない。switch の `AtomicBool` は core のままにし、CAS の無い target 向けの置き換えは段 0b（#243）に回す。段 0 のあとの直し。§11.9）。`AtomicU64::try_update`（`double_linked_list_value.rs`）は portable-atomic に無いので `fetch_update` にする（再レビュー 3 の L5）。kernel の `Arc` を `kernel::sync::Arc` にする（C3。CAS のある target では `alloc::sync::Arc` のまま）。`spin` に `portable_atomic` の機能を足す。`getrandom` を adaptor の側の依存にする。前提：`portable-atomic` と `portable-atomic-util` のライセンスの記録を、段 0 の PR より前に #206 の側へ入れる（§7.4 の追記の案。オーナー、2026-11-26） | 既存のテストのすべてが通る。CI に `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を足し、通る（CI の実装は段 0 の PR で行う。再レビュー 3 の試作では、この段の直しでエラーが 0 になった）。no_std の check には警告が 2 件残る（`executor::next_actor_ref` の使われない import と、`ActorRef::boundary_key` の使われないメソッド。どちらも adaptor だけが使う kernel の `pub(crate)` の口で、std なしでは使う側が無くなる。kernel には `cfg(feature = "std")` を置けず、抑制は人間が決めるため段 0 では残した。片づける先は段 1（[Issue #249](https://github.com/fraktor-io/fraktor-rs/issues/249) のコメント）で、段 1 で無理なら段 0b（#243）で片づけ、その理由を #249 に書く。段 0 のあとの直し。§11.9）。根拠は `docs/guides/porting-and-design.md` の 2026-11-26 の節 | 3 |
| 0b | CAS の無い target（thumbv6m、RP2040）で build できるようにする（C3 の作り方。[Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)。オーナーの M2、2026-11-26） | `Arc<dyn …>` を作る所を、どの target でも通る形にそろえる（`Arc::from(Box::new(x) as Box<dyn …>)` か、同じことをする小さなマクロ。CAS の無い target では割り当てと複写が 1 回増える）。場所は、`Props::new`、`FunctionBoundary`、`NoOpBoundary`、`SupervisorStrategy` の decider と hook、`ActorSystemSetup`、`Logging/error.rs` など。`self: Arc<Self>` を受け手にする公開 trait（`EventSink::into_any`）の受け手を替える。この 2 つの作り方は #243 の設計で決める | CI に `cargo check -p fraktor-actor --no-default-features --target thumbv6m-none-eabi` を足し、エラーが 0。公開 API の変更点の一覧（`EventSink` の受け手のほか、変わる型とメソッド）を #243 の設計と PR に載せる。既存のテストのすべてが通る | #243 で見積もる |
| 1 | Send にする（挙動は変えない）。この PR のマージのあと | §2.3 の置き換え。Arc が増える場所は §2.4 の 4 か所だけ。`ActorEventBus` は、§2.4 の形に作りを替え、`publish` の経路にロックを入れない。`spin::Mutex` は `try_lock` で取り、取れなければ「再入または同時の利用」で panic する（今の `RefCell` の二重借用の panic と同じ振る舞いを保つ）。`ActorSystem`、`WeakActorSystem`、`EventStream` が `Send + Sync` であることのコンパイル時の検査を `tests/` に足す。`ActorSystem` と `WeakActorSystem` の rustdoc に「段 5 より前は、別のスレッドから同時に使うと panic する」と書く | 検査を先に足して E0277（9 件）で落ちることを確かめる（red）。置き換えのあと、検査と既存のテストのすべてが通る。`receive` の中から `WeakActorSystem` を呼ぶ再入のテストが、止まらずに panic で返る（設計レビュー M3。base でも段 1 でも通ることを、レビューが試作で確かめた）。§7.5 の S1〜S4 を測って報告する。§7.5 の計測のテストを入れる。`tests/event_bus_spec.rs` と `tests/g0f_review_f_terminated_subscription.rs` が書き換えなしで通る（購読者が止まったときの debug のイベントの時点と、止まった購読者の片づけ） | 2 |
| 2 | kernel のメールボックス（配線しない） | `MailboxStatus`、`MessageQueue` と 4 種類のキュー、`SystemMessage` とそのキュー、閉じる門、ロックの port（`RawLock`、`LockCell`、`LockFactory`）、`MessageQueueFactory`、`MailboxRun`（§3.2）。§3.8 の工夫 1、2、3（port まで）、5 を入れる。工夫 2 と 5 は、実装の前に `mailbox_scheduling.qnt` を直す（予約を「読む」と「`fetch_or`」の 2 手に分け、I13 を直す。system message の印と、印を下ろす順を逆にした負の対照を足す）。どこからも使わない。D1 の条件 2 により、型の形は Balancing の共有のキューと std のロックを先に入れて決める | §7.3 の P1〜P3 の PBT。状態の操作が Quint の状態の部分と一致する。共有のキューを持つ 2 つのメールボックスで、片方を閉じても共有のキューが残ることの単体テスト | 3 |
| 3 の前 | 順序の洗い出し（D1 の条件 1） | 段 3（全体の FIFO から、アクターごとの順へ）と段 4a（子の `pre_start` が非同期になる）で変わる順序に、頼っている既存のテストを洗い出す。試作の写しで段 3 と段 4a の振る舞いを入れて既存のテストを流し、落ちたものを一覧にする。一覧の各行に、原典ではどう振る舞うか（同期か非同期か、順序を保証するか）を書く。今の 1 スレッドの実行器の同期や全体の順は、作りが Pekko と違うことで生まれた強さで、`docs/guides/porting-rules.md` により、作りのずれとして直す側に置く | 一覧が issue に載っている。各行について「実装で原典どおりに直す」「テストが原典より強い前提に頼っているので直す」のどちらかが決まっている。テストを直すものは、移植の規約（実装ステップはテストファイルを編集しない、移植したテストを弱めない）に従い、triage への差し戻しとして扱う。原典より弱めることになるものは、人間の判断にかける | 2 |
| 3 | アクターごとのメールボックスと Manual dispatcher | `ShardQueue` の 1 本のキューを、アクターごとの `Mailbox` と `ManualExecutor` の実行待ちの列に替える。`ActorRef` の送り先を §3.4 の形にする。testkit の待ち方を `WakeSignal` に替える（cell のアクター宛ての `tell` が境界を通らなくなり、`await_envelope` が何も受け取らなくなるため。設計レビュー L3）。実行器の大きなロックと `&mut Executor` の文脈は、まだ残す | 既存のテストのすべてが通る（洗い出しの一覧で決めた直しを含む）。§3.4 の条件 1（Arc の複製の回数。満たさないときは数と理由をレビュー担当経由でオーナーへ報告する）と条件 4（終了後にメールボックスが解放されるテスト）。§7.5 の S1〜S7 を測って報告する。testkit の待ちが `POLL_INTERVAL` の眠りに落ちていないこと（待ちの時間を測る） | 5 |
| 4 | アクターの間の操作を system message に（3 つに分ける） | 4a：生成と停止（Create、Terminate、子の名前、T1〜T5、閉じるときの dead letters）。4b：失敗と監督（Failed、Suspend、Resume、Recreate、all-for-one）。4c：DeathWatch と終了の通知、stop-and-reply、stash。文脈から `&mut Executor` を外し、自分のセルとシステム全体の共有の表を借りる形にする。共有の表は §3.2 のロックの決まりに従う | 各段で既存のテストのすべてが通る（洗い出しの一覧で決めた直しを含む）。4a で `actor_termination.qnt` を足す。§7.5 の S1〜S4 を測って報告する | 5、5、3 |
| 5 | std のスレッドプール | `ThreadPoolExecutor`、fork-join 相当の並列度、Pinned、`Dispatchers` の登録表、スレッドの名前、std のロック、`BlockingBoundedQueue`、dispatcher ごとのメールボックスの種類、プールが数える「同時に実行中のメールボックスの最大数」（ConsistencySpec の記録に使う。§8）。`execute` が断られたときの扱い（§3.5）。実装の前に、`mailbox_scheduling.qnt` に `reject` と I15 を足す（再レビュー L4） | §7.3 の P4（stress）。§7.5 の S1〜S7 と P1〜P3 を測って報告する（スレッドをまたぐ `tell`、アクターの数を増やした場合。設計レビュー L1）。ConsistencySpec（#235）、DispatcherActorsSpec、PinnedActorSpec、DispatcherActorSpec が移植できる状態 | 5 |
| 6 | dispatcher の寿命 | 住人の数、自動停止と作り直し、システムの終了で全部を止める（T6〜T11）、観測口、dispatcher でクロージャを実行する口、外からの suspend／resume、kernel の `Scheduler` の port（停止の猶予を数える。設計レビュー L4） | `dispatcher_lifecycle.qnt`（断られたあとで bit を下ろさない誤りを負の対照に含む）。DispatcherShutdownSpec、DispatcherModelSpec が移植できる状態 | 3 |
| 7 | Balancing と CallingThread | 7a：Balancing（共有のキュー、teamWork）と `balancing_team.qnt`。7b：testkit の `CallingThreadDispatcher`（配送は段 6 より先に #259 で入れる。§11.15） | BalancingDispatcherSpec、BalancingDispatcherModelSpec、CallingThreadDispatcherModelSpec が移植できる状態 | 3、3 |
| 8 | 後始末 | 使われなくなった `ShardQueue` と、`ShardBoundary` の役目の整理。文書の更新 | 既存のテストのすべてが通る | 2 |

最初の段（段 1）だけで、既存の挙動を変えずに Send にするところまで進む。試作で、その形の変更が既存のテストを書き換えなしで
通すことを確かめた（§10 の 3、9。再レビューは `7ecb3f5` の写しで、検査 2 件を足した 1150 件が通ることを確かめた）。
件数は、段 1 の issue で、その時点の main で数え直す。

Spec の移植そのもの（#179 の 38〜46 と #235）は、上の段のあとに、今までどおりノードごとの issue で行う。§8 に、
どの段のあとでどのケースが移せるかを書いた。

## 7. 壊しうる入力、性能、PBT

### 7.1 壊しうる入力

| 区分 | 入力 | 期待 |
|:---|:---|:---|
| 境界 | throughput が 1、5、`u32::MAX`（Pinned）、0（Pekko は `max(throughput, 1)`） | 0 は 1 として扱う |
| 境界 | 期限が無い、0、1 件の処理より短い | 1ms 未満は「無い」と同じ（`AbstractDispatcher.scala:372` の `toMillis > 0`）。短い期限でも、1 件は必ず処理する |
| 境界 | bounded の容量 0、1、満杯ちょうど、push の待ち時間 0 と負 | 満杯で待ち時間が 0 以上なら、その時間だけ待って dead letters（`DeadLetter`）。負なら空くまで待つ（原典 `Mailbox.scala:583-591`） |
| 境界 | コア数 1 での `scaled_pool_size(1, 1.5, 2000)` | 2（`ceil(1.5)`）。0 本にはならない |
| 並行 | 最後の取り出しと bit を下ろす間に届いたメッセージ | 実行の終わりの再予約で拾う（I3、`lateMessageIsRescheduledTest`） |
| 並行 | 2 人の送り手が同時に予約する | 1 回だけプールに入る（I2） |
| 並行 | 閉じている最中の送信 | dead letters（I6） |
| 並行 | `receive` の最中の外からの suspend | `receive` の後で効く（I4） |
| 並行 | Resume が Suspend より多い、Suspend の入れ子 | 数は 0 で止まる。入れ子は同じ数の Resume で戻る（Pekko `Mailbox.scala:160-196`） |
| 再入 | `receive` の中で自分に送る、`pre_start` で自分に送る、CallingThread での再入 | 自分が実行中なので、後で処理する |
| 失敗 | プールのスレッドでの panic（`receive`、`post_stop`、`pre_start`） | スレッドは死なない。複数スレッドの dispatcher を持つシステムは、catcher（既定 `UnwindCatcher`）を必ず持つ |
| 停止 | 2 回の `context.stop(self)`（ActorModelSpec「not double-deregister」） | 登録の解除は 1 回 |
| 停止 | Create を処理する前の停止、子が作られている途中の親の停止 | T1 の待ち合わせで、子の終わりを待つ |
| 停止 | アクターのスレッドからの `terminate`、`Drop` がプールのスレッドで起きる | 自分を join しない（T8） |
| 停止 | 永遠に待つアクターがいるときの終了 | `terminate` は返る。スレッドはそのアクターが返るまで残る（原典と同じ） |
| 再利用 | 止まった dispatcher への新しいアクターやクロージャ | 実行器を作り直す（T11） |
| 量 | 1 万のアクターの生成と停止を 3 回（ActorModelSpec「handle waves of actors」） | 段 5 で時間とメモリを測る |
| 誤用 | 2 つのアクターに同じ Pinned を使う | 2 つ目の登録を断る（原典の `IllegalArgumentException`） |
| 誤用 | 未登録の dispatcher の id | §3.6 |
| 名前 | システム名が Unicode、dispatcher の id に `.` や `-` を含む | スレッドの名前に、そのまま入れる |
| 並行 | Terminate と同じ実行の中で、system message のキューの後ろに Watch が入る。閉じたあとに Watch が来る | どちらも dead letters へ行き、watcher に Terminated が返る（I12） |
| 停止 | 子のいるアクターへの Terminate | 開いたまま suspend して、最後の ChildTerminated で閉じる（I5、T1） |
| 並行 | 止めた直後の dispatcher、作り直す前の dispatcher への予約 | 1 回試し直し、だめなら bit を下ろしてエラー（I15） |
| Balancing | team の 1 人が止まる | 共有のキューは流さない。止まった一員宛てのメッセージは team の残りが処理する |
| 並行 | コア数より多いスレッドが同じキューを取り合う | std のロックで待つ（§3.2）。spin で回り続けない |

### 7.2 性能への影響

- 段 1：`Rc` から `Arc` への置き換えは、システムのハンドルの複製と `WeakActorSystem` の `upgrade` に効く（§2.4）。
  `RefCell` の借用が `spin::Mutex` の `try_lock` に替わり、`ActorSystem` の呼び出しごとに競合の無い CAS が 1 回増える。
  ロックを取るのは呼び出しごとで、メッセージごとではない。外からの `tell` は executor のロックを通らない。そのため、
  最初の計測（§10 の 5）の ±3% は「差が出ない構造」を確かめただけである（設計レビュー L1）。メッセージごとに
  増えるのは、testkit が `WeakActorSystem::run_one` で回すとき（と、`attach_wait_driver` で登録した ask の待ち。§2.4）の
  `upgrade`（原子操作の増減 1 組）とロックの CAS で、
  この経路を `try_lock` の形で測り足した（§10 の 11）。中央値は、元が 80.2〜81.0 ns、段 1 が 81.5〜82.2 ns で、
  1 メッセージあたり 1〜2 ns（1〜2%）増える。1 回目だけは段 1 が 92.6 ns だったが、同じ回はロックを通らない経路も
  含めて段 1 の側がすべて約 13% 遅く、機械の揺れと見て外した。段 3 と段 5 では、メッセージの経路（スレッドを
  またぐ `tell`、アクターの数を増やした場合）を完了の条件として測る（§6）
- 段 3：宛先の線形の検索（アクターの数に比例）が無くなり、送り先に直接積む。アクターが多いほど速くなる見込みで、
  今の値は 100 で約 340 ns、1000 で約 4 µs、1 万で約 39 µs である（§7.5 の S5〜S7）。
  代わりに、送るたびにキューのロックを 1 回取り、メールボックスが idle なら状態の CAS を 1 回行う
- 段 5：スレッドをまたぐと、起こすのに `Condvar` の通知が要る（マイクロ秒の単位）。throughput で、1 回の起床あたりの
  処理の件数を増やして薄める。キューのロックは段 2 から port で、複数スレッドの dispatcher では `spin` を使わず、
  std の adaptor が渡す休むロックを使う（§3.2。再レビュー L3）。段 5 では、その形で §7.5 の P1〜P3 を記録する
- メモリ：アクターごとに `Arc<Mailbox>` 1 つ（状態、キュー 2 本、セルのロック）。段 5 の 1 万のアクターの計測で確かめる

### 7.3 PBT は要る

| 性質 | 段 | 入力の領域 | 除外 |
|:---|:---|:---|:---|
| P1 `MailboxStatus` の操作列が、参照の模型（Quint の `st` の状態の部分を Rust で書いたもの）と同じ結果と状態になる | 2 | `set_as_scheduled`、`set_as_idle`、`suspend`、`resume`、`become_closed`、`should_process_message`、`can_be_scheduled` の長さ 0〜64 の列。suspend の数は 0〜5 を網羅 | なし |
| P2 キューの出す順：FIFO は `VecDeque` の模型と一致。priority は優先度の順（stable は同じ優先度の中で積んだ順）。control-aware は control を先に FIFO、残りを FIFO。bounded は容量を超えない | 2 | 長さ 0〜容量＋2、優先度の重複を含む、積むと出すの交互 | なし |
| P3 閉じたあとの送信は閉じる門で断られて dead letters へ行く。それと、閉じるときに流した件数と、処理した件数を合わせると、送った件数と一致する。共有のキューは、一員が閉じても流れない | 2 | 積む、出す、閉じるの列。キューが自分専用の場合と共有の場合 | なし |
| P4 stress：N 人の送り手が K のアクターに M 件ずつ送る。各アクターで送り手ごとの順が保たれ、件数が一致し、同じアクターの実行が重ならない（Pekko の `DispatcherActor` の `busy` と同じ見張り） | 5 | スレッド 1、2、4、8。throughput 1、5、`u32::MAX`。seed を記録 | なし。乱数の stress で、縮小はしない |

P4 は、縮小のできる PBT ではなく、seed を記録する stress テストである。I10（メモリの見え方）は、P4 と
ConsistencySpec で確かめる。段 2 では、`MailboxStatus` に限って loom での検査も選べる（kernel の atomics を
`cfg(loom)` で差し替える）。要るかは段 2 の設計で決める。

### 7.4 上流・保存済みデータ・公開 API・守りの仕組みへの影響

- 公開 API：`ActorSystem`、`WeakActorSystem`、`EventStream` が `Send + Sync` になる（足すだけ）。`Actor: Send`、
  `change_behavior`／`push_behavior` の関数に `Send`、`on_termination` の関数に `Send`、`Fsm<S, D>` に
  `S: Send, D: Send` が要る（狭める変更。リポジトリの中での影響は §3.3）。`ActorSystem` の既存のメソッドの名前と
  意味は変えない。ロックの port（`RawLock`、`LockFactory`）は dyn で呼ぶ形で、型引数は公開 API に出さない（§3.2）。
  dispatcher を登録して作るシステムには、`LockFactory` と `MessageQueueFactory` を渡す口が増える（足すだけ）。
  段 0b（#243）では、`self: Arc<Self>` を受け手にする公開 trait（`EventSink::into_any`）の受け手が変わる（狭める変更。
  一覧は #243 で作る）
- 依存：段 0 で `portable-atomic`（`fallback`、`critical-section` の機能）を足し、`portable-atomic-util` は target の cfg（`not(target_has_atomic = "ptr")`）の依存（`[target.'cfg(not(target_has_atomic = "ptr"))'.dependencies]`）に置き、`spin` に
  `portable_atomic` の機能を足す。`getrandom` は adaptor の側の依存にする。前の版で足すとしていた `lock_api` は足さない
  （C2）。std の側の休むロックに `parking_lot` を使うなら、それも足す（段 2 で決める）
- #206 のライセンスの記録への追記の案：#206 の記録（`docs/design/issue-206-license-policy.md`）には、依存の crate の
  ライセンスを並べる節がまだ無い。次の行を足す案を出す。追記は #206 の担当に頼み、段 0 の PR の前に入れる

  | crate | 使う段 | ライセンス | 使い方 |
  |:---|:---|:---|:---|
  | `portable-atomic` | 段 0 | Apache-2.0 OR MIT | kernel の原子操作（C1） |
  | `portable-atomic-util` | 段 0 | Apache-2.0 OR MIT | CAS の無い target での `Arc`（C3） |

  ライセンスは、どちらも crate の `Cargo.toml` の `license` の欄で、段 0 の PR で `cargo metadata` を見て確かめ直す
- 決定文書：所有権モデルの決定文書を改めた（D2、条件 5）。速さより Pekko の意味論を優先する決定を足した。crate の作りの
  決定に、fraktor-actor の kernel の no_std の要求が確定した節を足した
- 保存済みのデータ：無し
- 上流：無し（このリポジトリの中だけ）
- 守りの仕組み：CI の `quint` ジョブの対象が 1 本増える。ほかの仕様が 3 本のときに手元で測ると、スクリプト全体が 4.3 秒から 8.6〜10.4 秒になった（レビューのあとの版。2 回測った）。syn-check の規約
  （`type-per-file`、`cfg-std-forbid`、`port-adaptor-boundary`）に合わせて、§3.2 の型は 1 ファイル 1 型、
  std を使うものは adaptor に置く

### 7.5 速さの測り方と報告の仕方（実装の前に決める）

オーナーの指針（2026-11-26、オーナー承認。`docs/guides/porting-rules.md`）により、速さでは作業を止めない。
遅くなっても、今は意味論を重視して、Pekko と同じスレッドモデルにする。速さは毎段で測り、数字と、何が効いているかを
報告する。作業を止めるのは、正しさの条件だけである（下の「止めるもの」）。段ごとに測り方を変えると、後から都合のよい
数字を選べてしまうので、測り方はここで固定する。

**何を測るか**：手で回す dispatcher（`ActorSystem::new` の既定。単一スレッド）で、次の 7 つの場面を測る。値は 1 メッセージ
あたりの時間である。今の値は `7ecb3f5` で測った（§10 の 13）。

| 場面 | 中身 | 今の値（中央値、3 回の幅） |
|:---|:---|:---|
| S1 外からの `tell` | 外から 1 つのアクターへ 20 万件を `tell` し、`run_until_idle` で回す | 97.0〜101.7 ns |
| S2 自分への `tell` | `receive` の中で自分に送り返して、20 万件を回す | 80.2〜82.0 ns |
| S3 testkit の回し方 | S2 を `WeakActorSystem::run_one` の繰り返しで回す（testkit と同じ経路） | 81.1〜87.8 ns |
| S4 2 つのアクターの往復 | 2 つのアクターが `sender` へ送り返して、20 万件を回す | 80.1〜95.5 ns（再レビュー 2 の測りでは、同じ機械で 8 回が 80.1〜82.7 ns に収まった） |
| S5 アクター 100 | 100 のアクターへ順に 20 万件 | 335.8〜358.5 ns |
| S6 アクター 1000 | 1000 のアクターへ順に 20 万件 | 3960.6〜4119.5 ns |
| S7 アクター 1 万 | 1 万のアクターへ順に 10 万件 | 38636.1〜39016.5 ns |

S5〜S7 が大きいのは、今の実行器が宛先を線形に探すためである（アクター 1 つあたり約 3.9 ns）。段 3 ではこの探索が
無くなるので、速くなるはずである。比べる目安として、ractor のアクターは約 100 ns／件、素の tokio のチャネルは速い場合で
約 12 ns／件である（§3.8）。

**どの機械で測るか**：オーナーの手元の機械で測る（Apple M4 Pro、14 コア、64 GB）。CI の機械は共有で揺れるので使わない。
この機械も、ほかの bot やワーカーと共有している。`7ecb3f5` を測ったときの 1 分の load average は 21〜28 で、揺れの大きい
場面では、同じ版の中でも S3 で 8%、S4 で 19% の幅があった。そのため、絶対値ではなく、次の「交互に測る」形の比で報告する。
測った時刻と load average は、毎回記録する。

**何回測るか**：

1. 比べる 2 つの版（基準 A と変更 B）を、同じ `--release` で作る。基準 A は、段に入る直前の main の commit である。
   段をまたいだ積み重なりも見えるように、`7ecb3f5` も毎回一緒に測る（A0）
2. 1 回の実行では、場面ごとに 7 回測り、中央値を取る
3. A、B、B、A、A、B、B、A の順で 8 回実行する（交互に 4 組）。組ごとに比 B／A を出し、場面ごとに 4 つの比の中央値（真ん中の 2 つの平均）を取る
4. 同じ組の中で、実行器を通らない対照（純粋な計算のループ）の値が 5% 以上ずれたら、その組は機械の揺れとして捨て、
   測り直す（`7ecb3f5` の測り直しで、1 回だけ全場面が 13% ずれた回があった。§7.2）。測り直しは同じ段で 2 回まで
   とする。それを超えたら、その時点では測れないこととして報告する（再レビュー 2 の L2）

再レビュー 2 は、同じバイナリを A と B に置いた A/A の 8 回で、S2 と S4 の比の中央値がどちらも 0.994、組ごとには
±2.5% の中だった。段 1 で道具を入れるときに、A/A の比を 1 回記録して、揺れの幅を報告に添える（再レビュー 2 の L3）。

**報告すること**：毎段で、次の 3 つを段の PR に載せ、オーナーへ報告する。

- S1〜S7 の A との比と A0 との比（段 5 は、スレッドプールの P1 1 本の送り手から 1 つのアクター、P2 8 本の送り手から 64 の
  アクター、P3 ConsistencySpec の所要時間も）
- 比が揺れの幅（A/A の比）を超えて動いた場面について、何が効いているか（説明のつかない数字のまま出さない）
- 測れなかった組と、その理由

**止めるもの**：作業を止めるのは、正しさの条件だけである。

- 所有権モデルの改訂の条件 2〜4（戻りの辺、閉じるときに dead letters へ流す、メールボックスが解放される）
- Quint の不変条件（`mailbox_scheduling.qnt` と、段ごとに足す仕様）
- 移植した Spec（ConsistencySpec など）と、既存のテスト

改訂の条件 1（Arc の複製の数）は残す。段 3 のテストで数を確かめ、満たさないときは、数と理由をレビュー担当経由でオーナーへ報告する
（条件 1 はオーナーが承認した範囲の一部だから。再レビュー 3 の L1）。

**段とのつながり**：

| 段 | 測るもの | 完了の条件 |
|:---|:---|:---|
| 1 | S1〜S4 | 測って報告する（§7.2 の試作では 1〜2% 増） |
| 3 | S1〜S7。改訂の条件 1（Arc の複製の数）と条件 4（解放のテスト） | S1〜S7 は測って報告する。条件 4 は止めるもの。条件 1 は数を確かめて報告する |
| 4a〜4c | S1〜S4 | 測って報告する |
| 5 | S1〜S7（手で回す dispatcher のまま）と P1〜P3 | 測って報告する |

測る道具：`7ecb3f5` を測った計測は scratchpad の写しにある。段 1 の issue で、`crates/actor/bundle/tests/` に
`#[ignore]` を付けた計測のテストとして入れる（`cargo test --release -- --ignored` で流す）。交互に流す手順は、
`scripts/` の小さなスクリプトにする。

## 8. 原典の Spec のうち、何が確かめられるようになるか

「段」は、そのケースを移植できるようになる §6 の段である。「人間の判断」は除外や `not_built` の候補で、決めるのは
人間である。この設計は提案までで、台帳には書かない。

| Spec（ケースの数） | ケース | 段 | 備考 |
|:---|:---|:---|:---|
| ConsistencySpec（1） | provide memory consistency | 5 | アクターの数は原典の式（`scaled_pool_size(1, 1.5, 2000) + 1`）。throughput = 1。オーナー承認条件（同時に 2 つ以上のスレッドで動いたこと）は、プールが数える「同時に実行中だったメールボックスの最大数」が 2 以上であることで記録する。数えるのは Relaxed の原子操作で、アクターのメッセージごとには触らない（#230 の再レビューの指摘：測る道具が見え方の誤りを隠さないように） |
| DispatcherActorsSpec（1） | not block fast actors by slow actors | 5 | |
| PinnedActorSpec（2） | support tell、support ask/reply | 5 | |
| DispatcherActorSpec（4） | support tell、support ask/reply、respect the throughput setting、respect throughput deadline | 5 | スレッド 1 本の固定プール |
| ControlAwareDispatcherSpec（2） | unbounded、bounded | 5 | キューは段 2 |
| PriorityDispatcherSpec（2） | unbounded、bounded | 5 | 同上 |
| StablePriorityDispatcherSpec（2） | unbounded、bounded | 5 | 同上 |
| MailboxConfigSpec（複数クラス） | MailboxSpec の 8 ケース × Default、Priority、StablePriority、ControlAware、SingleConsumerOnly。CustomMailboxSpec の 1、SingleConsumerOnlyMailboxVerificationSpec の 2 | 2、5 | キューの単体のケースは段 2。bounded の push の待ち、溢れたときの DeadLetter、複数の消費者は段 5。SingleConsumerOnly は Pekko の `AbstractNodeQueue` を前提にする。同じ種類のキューを作るか、`do_not_port` かケースの除外の候補にするかは人間の判断（Pekko の内部のデータ構造なので `not_built` には当たらない。設計レビュー L2） |
| DispatcherShutdownSpec（1） | eventually shutdown when used after system terminate | 6 | 原典は JVM の ThreadMXBean でスレッドの名前を数える。Rust には同じものが無いので、プールが作ったスレッドの join がすべて終わることで確かめる。これは前提の違いで、人間の判断。出すときは「プール自身が数える生きている数では、勘定の外に漏れたスレッドを見逃す」ことも添える（設計レビュー L7） |
| ActorModelSpec の共通のケース（9 定義） | dynamically handle its own life cycle | 6 | 観測口の `shut_down` の回数 |
| | process messages one at a time、handle queueing from multiple threads | 6 | 観測口 |
| | not process messages for a suspended actor | 6 | 外からの suspend は内部 API。移植の規約どおり単体テストに置き、台帳の `rust.cases_outside_test_file` に書く |
| | handle waves of actors | 6 | boss は Pinned |
| | continue to process messages when exception is thrown | 6 | 段 4b の再起動 |
| | not double-deregister | 6 | |
| | continue to process messages when a thread gets interrupted and throws an exception | — | JVM の Thread の interrupt。人間の判断（除外か `not_built` の候補） |
| | continue to process messages without failure when a thread gets interrupted and doesn't throw an exception | — | 同上 |
| DispatcherModelSpec（共通 9 ＋ 1） | process messages in parallel | 6 | |
| BalancingDispatcherModelSpec（共通 9 ＋ 1） | process messages in parallel | 7a | 共通のケースも 7a |
| BalancingDispatcherSpec（1） | have fast actor stealing work from slow actor | 7a | 原典はアクターの中身（`invocationCount`）を読む。共有のカウンタで写す |
| CallingThreadDispatcherModelSpec（共通 9） | ActorModelSpec の共通のケース | 7b | interrupt の 2 ケースは上と同じ |
| DispatchersSpec（22） | use specific id、have only one default dispatcher、provide lookup of dispatchers by id、provide lookup of aliased dispatchers、complain about missing aliased dispatchers、complain about missing config、get the correct types of dispatchers、use defined properties | 5 | 設定はコードで与える |
| | include system name and dispatcher id in thread names（fork-join、thread-pool、default、pinned、balancing の 5） | 5、7a | balancing は 7a |
| | throw ConfigurationException if type does not exist | — | コードで組む設定では、無い種類を書けない（enum で選ぶ）。人間の判断（`not_built` の候補） |
| | get config for dispatcher、aliased、return empty config ×2（4） | 後回し | 設定の層を作るまで（§1.3） |
| | use dispatcher in deployment config ×2、pool-dispatcher router、balancing-pool router（4） | 後回し | deployment と router のあと |
| ExecutionContextSpec（14） | SerializedSuspendableExecutionContext の 4 ケース | 6 のあと | その型を作れば移せる。作るかは移植の issue で決める |
| | be able to use Batching、continue the outer batch after reentrant batch execution、be able to avoid starvation when Batching is used and Await/blocking is called（3） | 6 のあと | Pekko 自身の `BatchingExecutor`（`dispatch/BatchingExecutor.scala`。`MessageDispatcher` が継承する。`AbstractDispatcher.scala:139-142`）を検査する。その型を作れば移せる（設計レビュー M6） |
| | run parasitic future callbacks on the dispatcher thread completing the promise（1） | 6 | `system.dispatcher.execute` が呼んだスレッドの外で走ることを見る。段 6 の「クロージャを実行する口」で移せる |
| | work with same-thread dispatcher plus blocking、work with same-thread dispatcher as executor with blocking（2） | 7b | 中身は CallingThread の再入と、CallingThreadDispatcher をまとめる実行器として使うこと |
| | be instantiable、work with tasks that use blocking{} multiple times、work with tasks that block inside blocking、work with same-thread executor plus blocking（4） | — | Scala の `ExecutionContext.fromExecutor`、`blocking {}`、`ExecutionContext.parasitic`。人間の判断（`do_not_port` の候補） |
| SystemMessageListSpec（6） | 6 ケース | — | 原典の `LatestFirstSystemMessageList` と `EarliestFirstSystemMessageList`（侵入型の連結リスト）を対象にする。この設計の system message のキューはロックつきの `VecDeque` で、同じ型を作らなかった（§9.3 の D4）。#2439 で両方の型を作り（`sync/atomic_list/`）、6 ケースを写した（`sync/system_message_list_spec_test.rs`） |

## 9. 決めること

### 9.1 決まったこと

**D1：実行器の移し方は (A)。今の実行器の中身を段ごとに入れ替える（§3.1）。**オーナーが決めた（2026-11-26）。
設計の独立レビューの推奨どおり、条件が 2 つ付いている。

| 条件 | 中身 | どこに書いたか |
|:---|:---|:---|
| 1 | 段 3 の設計の前に、順序に頼っている既存のテストの一覧と、その直し方を作る | §6 の段 3 の前の「順序の洗い出し」 |
| 2 | 段 2 の型の形を、Balancing の共有のキューと、std のロックも使える形に合わせる | §3.2 の「閉じる門」と「ロックの port」、§6 の段 2 |

選ばなかった (B) は、新しい実行器を横に作り、最後に既存のテストを移して古い方を消す形である。新しい側を既存の
テストで確かめられない期間が長くなるので、採らなかった。

### 9.2 D2：承認（オーナー、2026-11-26）

**D2：所有権モデルの決定文書を改め、セルのアクターすべてのメールボックス（手で回す dispatcher を含む。複数スレッドで動かすために要る形）を、ホットパスに置く Arc の例外として
認める。**オーナーが承認した（2026-11-26、オーナー承認）。オーナーの言葉は「つまり Pekko と似たようなスレッド
モデルになるってことね。承認」だった。決定文書の改訂はこの PR に入れた（`docs/guides/porting-rules.md`
の「改訂（2026-11-26）」の節）。範囲と条件は §3.4 にある。

| 案 | 中身 | 結果 |
|:---|:---|:---|
| (A) | 決定文書を改める。`ActorRef` が `Arc<Mailbox>` を指す。§3.4 の条件 1〜5 を付ける | 採った（設計の独立レビューの推奨と同じ） |
| (B) | 決定文書を変えない。`ActorRef` は id＋世代のままにし、配送のたびに並行の表を引く | 採らなかった。`tell` のたびに表のロックと検索が要り、止まったアクター宛ての扱いにも表の世代の検査が要るため |

段 1 の実装は、この PR が承認されてマージされたあとに、別の issue と PR で行う（オーナー、2026-11-26）。段 1 で Arc が
増える 4 か所（§2.4）は、決定文書の「制御プレーンの共有」に当たると、改訂の節に書いた。

### 9.3 推奨のまま進めてよいもの

どれも、あとで戻せる。

| 番号 | 問い | 推奨 | 付けた条件 |
|:---|:---|:---|:---|
| D3 | dispatcher の Spec で人間の判断が要るケース（§8 の「—」）を、いつ上げるか | 各 Spec の移植の issue で、その場で提案として上げる | 提案の前提になる事実を今のうちに直しておく。ExecutionContextSpec の分け方（M6）、区分の取り違え（L2）、DispatcherShutdownSpec の測り方（L7）。どれも §8 に入れた |
| D4 | SystemMessageListSpec の扱い | system message のキューは `VecDeque` にする。この Spec は、`do_not_port` かケースの除外の候補として人間に出す | `not_built` ではない（L2）。台帳の定義（`ledger-schema-draft.md` の「作らない区分」）は「原典の言語（Java、Scala）のための補助そのもの」で、SystemMessageList は Pekko の内部のデータ構造だからである。性能で要ると分かったら、原典と同じ侵入型の連結リストに替える。#2439 で、Pekko の実行モデルに合わせるために替え、この Spec を写した |
| D5 | 段 1 で、ロックを取れなかったときの振る舞い | panic する（今の `RefCell` の二重借用と同じ） | 段 1 の完了条件に、再入が止まらずに panic することのテストを足す。`ActorSystem` と `WeakActorSystem` の rustdoc に、「複数スレッドで使える形になる段 5 より前は、別のスレッドから同時に使うと panic する」と書く（M3） |

## 10. 動かしたコマンドと結果

試作はすべて scratchpad の写しで行った。1〜8 はレビューの前、9〜12 はレビューのあとに流した。3 は main の `d842842` の写しで行った。1、2、5 は 1 つ前の `d435d7b` の写しで行った。その間の差分は kernel に `glob`、`pretty_duration`、`switch` を足しただけで、`executor`、`actor_system`、`event`、`actor` には触れていない。作業ツリーで変えたのは、この PR の 2 ファイルだけである。

| 番号 | コマンド | 結果 |
|:---|:---|:---|
| 1 | 写しの `tests/` に `assert_send::<ActorSystem>()`、`WeakActorSystem`、`EventStream`、`assert_sync::<ActorSystem>()`、`ActorRef`、`Props` を置き、`cargo check -p fraktor-actor --test zz_send_probe` | E0277 が 9 件。原因は `Rc<RefCell<Executor>>`、`rc::Weak<RefCell<Executor>>`、`Rc<RefCell<StreamSetup>>` の 3 つ。`ActorRef` と `Props` は通る |
| 2 | 写しの `executor_value.rs` に `assert_send::<Executor>()` などを置いて `cargo check -p fraktor-actor --lib` | E0277 が 8 件。`dyn Actor`、`become` の枠、終了の通知、`EventStream` の中身 |
| 3 | 写しに §2.3 の置き換え（`Arc<spin::Mutex<_>>`、`Send` の境界）を入れて `cargo test --workspace` | main の d842842 の写しで、92 個のテストのバイナリの 1078 件が通り、失敗は 0。元のコードは 91 個で 1077 件。差の 1 件は 1 の検査で、置き換えのあとは通る。書き換えたテストは単体テストの 2 ファイル（5 か所の `borrow` を `lock` に）だけ |
| 4 | `bash scripts/quint-check-specs.sh`（リポジトリの写しに quint 0.32.0 を `npm ci` で入れて） | exit 0。`mailbox_scheduling.qnt` は 14 passing、`[ok] No violation found`、`Trace length statistics: max=21`。既存の 3 本も通る |
| 5 | 元のコードと、3 と同じ置き換えを入れた写し（どちらも `d435d7b`）で、`cargo test --release --test zz_stage1_bench`（20 万件 × 7 回の中央値） | 外からの `tell`：97.9 → 99.5 ns。自分への `tell` を `run_until_idle`：83.6 → 84.3 ns。`run_one` の繰り返し：88.1 → 85.0 ns |
| 6 | 仕様の写しに `initLostWakeup` などを足し、`quint run --init=init<モード> --invariant=invariant --max-steps=30 --max-samples=20000` | 4 つのモードとも `[violation] Found an issue`（seed は LostWakeup `0x1b40dfc978df975a`、CheckThenAct `0xf34588dfe384ca9a`、ExternalSuspend `0xcf8dec869c26a400`、LateEnqueue `0x92d5e3a0950a5673`） |
| 7 | 正しい形を `quint run --invariant=invariant --max-steps=60 --max-samples=100000` | `[ok] No violation found`、`max=45` |
| 8 | （最初の版 `e702bbe` の仕様で）`timeout 1500 quint verify --invariant=invariant --max-steps=12`（Apalache 0.56.1、正しい形） | `The outcome is: NoError`（12 手までのすべての状態で 8 つの不変条件が成り立つ）。約 25 分かかった。結果を出した直後に `timeout` の打ち切りに当たり、終了コードは 124。CI には入れない（`quint-in-ci.md` の方針） |


レビューのあとに流したもの（9〜12）：

| 番号 | コマンド | 結果 |
|:---|:---|:---|
| 9 | main `d842842` の写しに、段 1 の置き換えを `try_lock` の形（取れなければ `already borrowed: re-entrant or concurrent use` で panic）で入れて `cargo test --workspace` | 92 個のバイナリの 1078 件が通り、失敗は 0（レビューの試作の 2 と同じ結果） |
| 10 | 直した仕様で `quint test`、`bash scripts/quint-check-specs.sh`。誤りの 5 つのモードから `quint run --init=init<モード> --invariant=invariant --max-steps=20 --max-samples=10000`。レビューの変異 M4（suspend 中も予約する）、M5（Resume で数が減らない）、M6（失敗を親に伝えない）を入れた写しで `quint run`（20 手、1 万本）。正しい形を 60 手・10 万本 | `quint test` は 17 passing。スクリプトは exit 0（`No violation found`、`max=21`。ほかの 3 本も通る）。5 つのモードはどれも `[violation]`。M4〜M6 はどれも `[violation]`（レビューの版では M4〜M6 とも `[ok]` で見逃していた）。M4 は、I13 を `canBeScheduled` で書いた途中の版では `[ok]` で、`hasWork` で書き直して見つかった。正しい形は `[ok]`、`max=53` |
| 11 | 元のコードと 9 の写し（どちらも `d842842`）で、`cargo test --release --test zz_stage1_bench`（20 万件 × 7 回の中央値）を、順番を入れ替えて 4 回ずつ。`WeakActorSystem::run_one` で回す経路を足した | `WeakActorSystem::run_one`：元 80.3、80.2、81.0、80.6 ns、段 1 は 92.6、81.8、82.2、81.5 ns。1 回目は、段 1 の側だけ全経路が約 13% 遅かった（ロックを通らない `run_until_idle` も 79 → 90 ns）。ほかの経路の差は、向きがそろわない揺れの中（外からの `tell` は、元が 95.7〜104.6 ns、段 1 が 96.0〜109.8 ns） |
| 12 | 直した仕様で `quint verify` | 流していない（最初の版で 25 分かかった。CI にも入れない方針） |


再レビューのあとに流したもの（13〜15）：

| 番号 | コマンド | 結果 |
|:---|:---|:---|
| 13 | `git archive 7ecb3f5` の写しで、§7.5 の S1〜S7 を `cargo test --release --test zz_bench` で 3 回（場面ごとに 7 回の中央値）。機械は Apple M4 Pro、14 コア、64 GB | §7.5 の表の値。測ったときの 1 分の load average は 21〜28（ほかの bot やワーカーと共有） |
| 14 | 直した仕様で `bash scripts/quint-check-specs.sh`（main の 6 本の仕様すべて）。誤りの 6 つのモードから `quint run`（20 手、1 万本）。変異 R4〜R6 と R12（外からの Suspend のあとの外からの Resume を捨てる）を入れた写しで `quint run`（20 手、1 万本）と `quint test`。正しい形を 60 手・10 万本 | スクリプトは exit 0（`mailbox_scheduling.qnt` は 20 passing、`No violation found`、`max=21`。ほかの 5 本も通る）。6 つのモードはどれも `[violation]`。R4〜R6、R12 はどれも `[violation]`（`quint test` は 18〜19/20）。正しい形は `[ok]`、`max=53` |
| 15 | `7ecb3f5` で `cargo test --workspace` | 101 個のバイナリの 1148 件が通り、失敗は 0 |
| 16 | `mailbox_scheduling.qnt` の写しで、送り手の予約を `register`（読む）と `fetchOr`（closed と scheduled の 2 ビットだけを見る）の 2 手にし、強い I13、I13 を外した形、弱めた I13（`submittedWithWorkOrStaleRead`）のそれぞれで `quint run --invariant=…`（30 手・3 万本、60 手・10 万本）。I13 以外の不変条件を 1 つずつ（30 手・2 万本）。誤りの 6 つのモードと、変異 R4、R5、R6、R12、R13（30 手・2 万本） | §3.10 の表のとおり。強い I13 だけが正しい形で破れる。I13 を外すと R4 を見逃す。弱めた I13 は正しい形を通し、R4 も含めてすべての変異と 6 つのモードを捉える |
| 17 | Devin の指摘の筋書きを、前の版の仕様（`cc4b4d4`）と直した仕様の写しで `quint test --match=devinRepro`。直した仕様で `bash scripts/quint-check-specs.sh`（main の 7 本の仕様すべて）。誤りの 7 つのモードから `quint run`（30 手・2 万本）。正しい形を 60 手・5 万本 | 前の版：筋書きが通る（Suspend が残ったまま `startInvoke` でき、`invariant` も成り立つ）。直した版：`startInvoke` が止まる（`Tests failed`）。スクリプトは exit 0（`mailbox_scheduling.qnt` は 22 passing、`No violation found`）。7 つのモードはどれも `[violation]`。正しい形は `[ok]`、`max=53`（既定の rust の backend で流した。再レビュー 5 では、同じ版の正しい形を rust の backend で 25 手を超えて流すと `Error: invalid type: null, expected usize` で落ちることがあり、`--backend=typescript` では 30 手・3 万本と 60 手・2 万本で `[ok]` だった。道具の問題で、CI の 20 手には当たらない） |

| 18 | 段 2（#250）で直した仕様で `bash scripts/quint-check-specs.sh`。§3.10 の「段 2 で流し直した結果」の表（写しに `init<モード>` と比べる不変条件を足して `quint run --backend=rust`、`--backend=typescript`） | スクリプトは exit 0（`mailbox_scheduling.qnt` は 25 passing、`No violation found`）。表は §3.10 のとおり |

429、rate limit、overloaded は出なかった。

## 11. 設計の独立レビューの指摘の処理

### 11.1 最初のレビューの指摘の処理

レビュー：固定 `e702bbe`、Claude Opus（設計にも実装にも関わっていない）、2026-11-26。判定は要修正（高 2・中 8・低 8）。
レポートは bot の記録 `pr236-design-review.md` にある。どの指摘も、一次情報（原典、決定文書、コード）で確かめてから
処理した。

| 指摘 | 処理 | 変わった箇所 |
|:---|:---|:---|
| H1 D2 は確認ではなく、承認済みの所有権モデルを覆す判断である | 直す | §3.4 を書き直した（決定文書の該当箇所、スパイクとの関係、案 (A) の 4 つの条件、案 (B)）。§9.2 の D2 を「決定文書を改めるか」の判断にし、オーナーの判断待ちと書いた（その後、オーナーが承認した。§11.2）。§2.4 に、段 1 で Arc が増える場所を足した |
| H2 閉じるときに残りの system message を捨てている（DeathWatch を壊す） | 直す | 仕様：`Terminate` で残りの system message を `sysDeadLettered` へ、閉じたあとの `control` も dead letters へ。不変条件 `systemMessagesConserved`（I12）、負の対照 `DropSystemOnClose`、`run` を 3 本足した。設計：§3.2 の閉じる門の表、§4.1 の I6 と I12、§5.1、§5.3 |
| M1 「Terminate を処理した実行の中で閉じる」は T1 と原典に反する | 直す | 仕様の冒頭と §5.1 に、`Terminate` は子のいないアクターの `finishTerminate` に当たると書いた。§4.1 の I5 を「`finishTerminate` で閉じる」に直した。§5.4 の `actor_termination.qnt` に、停止中で開いていて suspend された状態と、その負の対照を書いた |
| M2 `execute` が断られたとき、scheduled の bit が立ったまま残る | 直す | §3.5 に、1 回だけ試し直し、だめなら bit を下ろしてエラーを出すと書いた。§4.1 に I15、§5.4 の `dispatcher_lifecycle.qnt` の不変条件と負の対照、§7.1 に入力を足した。実装は段 5 |
| M3 段 1 は、コンパイルで止まっていた同時の利用を、実行時の panic に変える | 直す | §6 の段 1 の完了条件に再入のテストを、中身に rustdoc の注意書きを足した。§9.3 の D5 の条件にした。§7.2 の計測は `try_lock` の形で測り直した |
| M4 閉じたかどうかをキューに持たせると、Balancing の共有のキューと両立しない | 直す | §3.2：`MessageQueue` から「閉じた」を外し、`Mailbox` の閉じる門にした。キューが自分専用か共有かで、閉じるときの扱いを分けた。§6 の段 2 に単体テストを足した |
| M5 kernel のキューに `spin` を焼き込んでいる。ロックの順序も無い | 直す | §3.2：ロックを `lock_api::RawMutex` の型引数にし、std の adaptor が休むロックを渡す形にした。ロックの順序の表と、持ったまま `tell` しない決まりを書いた（その後、§11.4 の C2 で、閉じた区間を渡す形の kernel の port に替えた） |
| M6 ExecutionContextSpec の 10 ケースを一括で「Scala の機能」とした | 直す | §8 を、BatchingExecutor を作れば移せる 3、段 6／7b で移せる 3、Scala の機能 4、SerializedSuspendable 4 に分けた |
| M7 順序に頼るテストの扱いが、移植の規約と結びついていない | 直す | §6 に「3 の前：順序の洗い出し」の段を足した。一覧を作ること、直す道（triage への差し戻し、弱めるものは人間の判断）を書いた。D1 の条件 1 でもある |
| M8 Quint の不変条件の穴（予約したのに仕事が無い、進まないこと） | 直す | 仕様に `submittedOnlyWithWork`（I13）と `settledMeansIdle`（I14、幽霊の変数 `externalSuspendIssued` を使う。再レビュー L5 で数に替えた）を足した。I13 は `canBeScheduled` を使わずに書いた（同じ定義を使うと、予約の規則の誤りが検査そのものも弱める。最初はそう書いて、変異 M4 を見逃した）。レビューの変異 M4〜M6 は、探索で見つかるようになった（§10 の 10） |
| L1 計測が、変えた経路を測っていない | 直す | §7.2 に明記した。testkit が回す経路（`WeakActorSystem::run_one`。段 1 でメッセージごとに `upgrade` が走る）を測り足した。段 3 と段 5 の完了条件に、メッセージの経路の計測を入れた |
| L2 D4 の `not_built` は台帳の定義に当たらない | 直す | §9.3 の D4 と §8 を、`do_not_port` かケースの除外の候補に直した。MailboxConfigSpec の SingleConsumerOnly も同じ理由で直した |
| L3 段 3 で `await_envelope` が何も受け取らなくなり、testkit の待ちが眠りになる | 直す | `WakeSignal` を段 3 へ前倒しした（§3.2、§3.6、§6 の段 3） |
| L4 自動停止に Scheduler の port が要る | 直す | §3.2 に kernel の `Scheduler` の port を、§6 の段 6 に依存を書いた |
| L5 I7 は期限も不変条件にしているが、仕様は throughput だけ | 直す | §4.1 の I7 に、仕様が見るのは throughput だけで、期限は単体テストで見ると書いた |
| L6 T1 に、最初の `unwatchWatchedActors` が無い | 直す | §4.3 の T1 に足した（原典 `FaultHandling.scala:185`） |
| L7 DispatcherShutdownSpec を、プール自身の数え方で確かめると漏れを見逃す | 直す | §4.3 の T8 と §8 を、スレッドの join の完了で確かめる形に直し、人間に出すときに添える点として書いた |
| L8 `ActorEventBus` は段 1 のあとも !Send のまま | 直す | §3.3 に書いた |

D1 は、オーナーが (A) に決めた（条件 2 つ。§9.1）。D2 は、オーナーが承認した（§9.2）。

### 11.2 再レビューの指摘の処理

再レビュー：固定 `7ecb3f5`、Claude Opus（設計にも実装にも関わっていない）、2026-11-26。判定は承認（D2 を除く）で、
新しい指摘は低の 7 件だった。レポートは bot の記録 `pr236-design-rereview.md` にある。7 件とも「直す」にした。

| 指摘 | 処理 | 変わった箇所 |
|:---|:---|:---|
| L1 main の取り込みで、引いている行の番号がずれた | 直す | リポジトリのコードは、行の番号ではなく関数名、型名、フィールド名で指す形にした（ライセンスの見出しがまた入っても、ずれない）。§2.1、§2.2、§2.3、§2.4、§3.2、§3.4、§3.6。原典（固定の commit）は行の番号のまま |
| L2 テストの件数が古い | 直す | §3.1 を `7ecb3f5` の 1148 件（101 個のバイナリ）にした（§10 の 15）。§6 に、段 1 の issue でその時点の main で数え直すと書いた |
| L3 §7.2 の段 5 の spin の文言が §3.2 と矛盾する | 直す | §7.2 の段 5 を、「キューのロックは段 2 から port で、複数スレッドでは spin を使わない」に直した |
| L4 I15 の実装は段 5、仕様は段 6 | 直す | 段 5 で、実装より先に `mailbox_scheduling.qnt` に `reject` と I15 を足す、と §4.1、§5.4、§6 に書いた |
| L5 I14 の幽霊の変数が R12 を見逃す | 直す | 仕様の幽霊の変数を、真偽値 `externalSuspendIssued` から数 `externalSuspendsPending`（外からの Suspend で 1 増え、外からの Resume で 1 減る）に替えた。`run` を 1 本足した（`externalSuspendThenResumeHandlesTheMessageTest`）。R12 の変異が探索で見つかることを確かめた（§10 の 14） |
| L6 ロックの型引数 `R` をどこで選ぶか、依存の追加 | 直す | §3.2 に、`R` はキューにだけ付けて `dyn MessageQueue` の後ろで消し、dispatcher の設定の工場で選ぶと書いた。システム全体の表は `spin` のまま。足す依存と #206 の記録を §3.2 と §7.4 に書いた（その後、§11.4 の C2 で、表も port を使う形に替えた） |
| L7 Balancing でのロックの重なり | 直す | §3.2 のロックの決まりに、Balancing では送るときに門を見ず、門と共有のキューのロックを同時に持たない、と書いた |

あわせて、指示（オーナー、2026-11-26）に従い、次の 3 つを入れた。

- D2 の承認を、§3.4、§9.2、冒頭に書いた。所有権モデルの決定文書に「改訂（2026-11-26）」の節を足した
- 速さの測り方と止める基準を、§7.5 に実装の前に決めて書いた。段 1、3、4、5 の完了条件とつないだ（その後、§11.4 で、
  オーナーの指針により「測って報告する。止めるのは正しさの条件だけ」に替えた）
- 仕様に、system message が通常のメッセージより先にさばかれることの不変条件 `systemBeforeNormal`（I11）と、
  その負の対照 `MessagesBeforeSystem` を足した。前の版の I11 は「一部だけ」で、CI では確かめていなかった

### 11.3 再レビュー 2 の指摘の処理

再レビュー 2：固定 `29908ed`、Claude Opus（設計にも実装にも関わっていない）、2026-11-26。判定は要修正（小さい。文書の直しだけ）。
レポートは bot の記録 `pr236-design-rereview2.md` にある。8 件とも「直す」にした。

| 指摘 | 処理 | 変わった箇所 |
|:---|:---|:---|
| (a)／M1 `ActorEventBus::publish` がイベントごとに購読表のロックを取る | 直す | 段 1 で、publish の経路からロックを外す作りにした（§2.3、§2.4、決定文書の「範囲の外」）。レビューの案は、片づけと debug のイベントを次の操作まで遅らせる形だった。しかし、`event_bus_spec.rs` の「unsubscribe subscriber when it terminates」は、止まった直後に debug のイベントを待つ。そこで、watch している集合だけを終了の通知と共有し、debug のイベントは今と同じ時点で出す形にした |
| (b)／M5 メッセージごとの `upgrade` の経路に ask の待ちが抜けている | 直す | `attach_wait_driver` で登録した ask の待ちを、決定文書の「範囲の外」、設計の §2.4 と §7.2 に書き足した。範囲の外のまま |
| M2 条件 1 の文言が、送り手のハンドルの複製で破れる | 直す | オーナーが決めた 2 文（2026-11-26）を、決定文書の条件 1 と設計の §3.4 の条件 1 に、同じ文字列で入れた。§3.4 の確かめ方に、今の 4 つと段 3 の 3 つの数え方を書いた |
| M3 例外の範囲の書き方が食い違っている | 直す | 「セルのアクターすべてのメールボックス（手で回す dispatcher を含む。複数スレッドで動かすために要る形）」にそろえた（決定文書の冒頭、残る場所の一覧、改訂の節の見出しと範囲、設計の §3.4 と §9.2） |
| M4 S5〜S7 の「1.00 以下」が揺れだけで止まる | 直す | §7.5 を、段 3 は A（＝A0）との比が 1.00 以下、段 4 以降は A との比が 1.05 以下かつ A0 との比が 1.00 以下、にした（その後、§11.4 で、速さの止める基準そのものを外した） |
| L1 4 つの比の中央値 | 直す | §7.5 に「真ん中の 2 つの平均」と書いた |
| L2 測り直しの上限 | 直す | §7.5 に「同じ段で 2 回まで。超えたら測れないこととしてオーナーへ上げる」と書いた |
| L3 S4 の今の値の幅 | 直す | §7.5 の S4 に再レビュー 2 の値を添え、段 1 で A/A の比を 1 回記録すると書いた |

### 11.4 オーナー決定と設計指針の反映（2026-11-26）

| 項目 | 決めた人 | 変わった箇所 |
|:---|:---|:---|
| C1 原子操作は `portable-atomic` 越し | オーナー | §3.2 の C1 と `MailboxStatus` の行、§6 の段 0、§7.4 の依存 |
| C2 ロックは閉じた区間を渡す形の kernel の port。システム全体の表もこの port。`with` の中で利用者のコードを走らせない | オーナー | §3.2 の C2、「ロックの port」「ロックの中で利用者のコードを走らせない」「ロックの順序」、§4.1 の I16。セルは取り出してから `receive` を回す形にした（前の版の `try_lock` の検査の代わり） |
| C3 Arc は `kernel::sync::Arc` の別名。CAS の無い target も対象 | オーナー | §3.2 の C3、§2.3 の注、所有権モデルの決定文書の「例外の範囲」 |
| C4 段 0（kernel を no_std で build できるようにする）。crate は割らない | オーナー | §3.2 の冒頭、§6 の段 0、crate の作りの決定の 2026-11-26 の追記 |
| §3.7 tokio と embassy の adaptor の作り方 | — | §3.7 を足した |
| Rust のアクター実装から取り入れる工夫 6 つ | オーナー（承認済みの範囲の中） | §3.8。入れるもの：1（段 2〜3）、2（段 2。仕様を先に直す）、3（段 2 の port、段 5、embassy の adaptor）、5（段 2。仕様を先に直す）、6（1 つ目は済み、2 つ目は段 5）。入れないもの：4（今の層は untyped のため。typed の層で考え直す） |
| 1 回の実行で throughput の N 件を処理する（オーナーの訂正） | オーナー | §3.9。`run_one` だけは今の公開 API どおり 1 件 |
| 速さより Pekko の意味論を優先する | オーナー | 新しい決定 `docs/guides/porting-rules.md`。§7.5 を「測って報告する。止めるのは正しさの条件だけ」に書き直した。§3.4 と所有権モデルの決定文書の条件 5 も同じ。§6 の完了条件を「測って報告する」に替えた |
| #206 のライセンスの記録 | オーナー | §7.4 に、`portable-atomic` と `portable-atomic-util` を足す追記の案を書いた。#206 の文書そのものは書き換えていない |

`docs/guides/porting-rules.md` への 1 行は、別の PR #239 で入れるので、この PR では触らない。

### 11.5 再レビュー 3 の指摘とオーナー承認条件の処理

再レビュー 3：固定 `0415893`、Claude Opus（設計にも実装にも関わっていない）、2026-11-26。判定は要修正（小さい）。レポートは
bot の記録 `pr236-design-rereview3.md` にある。M1 と M2 はオーナーが決めた（2026-11-26）。

| 指摘 | 処理 | 変わった箇所 |
|:---|:---|:---|
| M1 `pekko-semantics-first.md` の「Pekko より強い保証も直す」が I6 と矛盾する | 直す（オーナー決定） | 決定の文を、オーナーの文に絞った（許している範囲の中で狭めるのはずれにしない。約束を足すことはずれ。作りのずれは直す）。補いの出どころ（オーナー、オーナーに報告済み）を書いた。I6 は公開 API の文書に書かない。設計の §5.3、§3.8 の工夫 2、§6 の「3 の前」を合わせた |
| M2 段 0 の thumbv6m は、書かれた直しだけでは通らない | 直す（オーナー決定） | 段 0 の完了条件を thumbv7em だけにした。段 0b（#243）を足した。中身は `Arc<dyn …>` の作り方と `EventSink::into_any` の受け手。完了条件は、thumbv6m の `cargo check` のエラーが 0 であることと、公開 API の変更点の一覧。§3.2、§3.7、§7.4、crate の作りの決定、所有権モデルの決定文書を合わせた。C3 の方針は変えていない |
| M3 I16 とセルの出し入れ | 直す | §3.2：ロックの中の `Drop`、セルを `set_as_idle` より前に戻す、巻き戻りでも drop guard で戻す、CallingThread の再入の見分け方。§3.5 の実行の順に「セルを取り出す」「セルを戻す」を入れた。§4.1 の I16 |
| L1 条件 1 の報告先 | 直す | 「レビュー担当経由でオーナーへ」にした（§7.5、§6 の段 3、所有権モデルの決定文書） |
| L2 `RunOutcome::Idle` を返してよい時点 | 直す | §3.2 の `MailboxRun`、§3.5 の 6 |
| L3 embassy のチャネルの長さ | 直す | §3.7：N を「生きたメールボックスと、待っているクロージャの数の和の最大」以上にする |
| L4 `RawLock` の巻き戻りと毒 | 直す | §3.2 の「ロックの port」 |
| L5 `try_update` | 直す | §6 の段 0 に `fetch_update` にすることを足した |
| オーナー承認条件：I13 を Pekko に合わせる | 直す | §3.10（新しい節）。弱めた I13 で検査を通し、強い I13 でしか捉えられない筋書き（R4）を、弱めた I13 の定義で捉えることを確かめた。§3.8 の工夫 2 に、Pekko 2.0.0 の `Mailbox.scala` の根拠を書いた |
| オーナー承認条件：`run_one` | 直す | §3.9：`run_one` は testkit が 1 件ずつ進めるための公開 API で、メールボックスの 1 回の実行とは別のもの、と書いた。rustdoc の案も書いた。N 件の振る舞いを確かめるテストは `run_one` を通さない |
| オーナー承認条件：portable-atomic の記録 | 直す | §6 の段 0 の前提に、段 0 の PR より前に #206 の側へ入れると書いた |

### 11.6 再レビュー 4 の低の指摘（段の issue を切るときに直す）

再レビュー 4：固定 `17be79b`、2026-11-26。レポートは bot の記録 `pr236-design-rereview4.md` にある。字句の 1 か所（M1 の文をオーナーの文と一字一句そろえる）と低 L4（§3.5 の「2 の繰り返し」→「3 の繰り返し」）は、この PR で直した。残りの低の 4 件は、次のとおり段の issue を切るときに直す。

- L1：作りのずれと狭めの見分け方（作りから偶然生まれ、利用者が気づかずに頼りうる強さはずれ。意図して選んだ狭めはずれではない）を、決定か段の設計に 1 行足す。段 3 の前の「順序の洗い出し」の issue を切るときに直す
- L2：段 2 で、すべての予約の経路（送り手、実行の終わり、system message のあと）を「読む → `fetch_or`」の 2 手にし、`sawWork` を `canBeScheduled` ではなく `hasWork` で書いて、§3.10 の表を流し直す。段 2 の issue を切るときに直す
- L3：Terminate を処理して閉じた実行は、§3.5 の 4 でセルを戻さず、`with` を出てからロックの外で捨てる。段 4a の issue を切るときに直す
- L5：巻き戻りの drop guard はセルを戻すが、scheduled の bit は立ったまま残る。guard の中で bit も下ろすか、「catcher の無いシステムで panic が外に出たら、そのシステムは使い続けない」と書く。段 3 の issue を切るときに直す

### 11.7 Devin のレビュー（PR #236、ドラフトから外したあと）

| スレッド | 処理 | 変わった箇所 |
|:---|:---|:---|
| `mailbox_scheduling.qnt:304`（BUG）：空を確かめたあとに届いた system message を処理し始めても、前の確認が有効なまま通常のメッセージを取れる | 直す。指摘の筋書き（`drainDone`、`control(Resume)`、`control(Suspend)`、`processSystem`、`startInvoke`）は、前の版で通り、Suspend が残ったまま `receive` に入れた。原典の `processAllSystemMessages` は列が空になるまで処理するので、仕様の誤りである | 仕様：`processSystem` で `drained` を下ろす。幽霊の `drainMark` と不変条件 `noSystemSinceDrain` を足した。負の対照 `PartialDrain` と、正しい形の `startedDrainIsFinishedBeforeTheNextMessageTest` を足した（run は 22 本）。設計：§4.1 の I11、§5.2、§5.3。I11 の中身（追い越すのは多くても 1 件）は変えていない |
| §3.2 の閉じる門（240 行）：満杯で待つ送信が門を持ったままだと、閉じる側も取り出しも止まる | 直す | §3.2：満杯で待つときは門を外して待ち、起きたら門の中で閉じたかを見直してから積む（段 5） |
| §3.2 の `MailboxRun`（212 行）：`Again` のあとに adaptor が予約を取り直すと、立っている bit に阻まれる | 直す | §3.2：`Again` は予約に勝った状態で返す。adaptor は bit に触らず、列に積み直すだけ |
| §3.9 の `run_one`（494 行）：system message だけの実行で `false` を返すと、testkit が待ちに入る | 直す | §3.9：`false` は実行待ちが空のときだけ。system message だけの実行のあとは、次のメールボックスを続けて回す。rustdoc の案に 1 文足した（1 件だけ配ることは変えていない） |

### 11.8 再レビュー 5 の低の指摘（段の issue を切るときに直す）

再レビュー 5：固定 `b6d15d9`、2026-11-26、判定は承認。レポートは bot の記録 `pr236-design-rereview5.md` にある。低の 3 件は、次のとおり段の issue を切るときに直す（L1 の backend は、§10 の 17 にも書き添えた）。

- L1：仕様を深く流す手順に、`--backend=typescript` を書く（既定の rust の backend は、この仕様で 25 手を超えると quint の実行時エラーで落ちることがある。CI の 20 手には当たらない）。段 2 の issue を切るときに直す
- L2：満杯の待ちから起きた送り手は、門の中で「閉じたか」に加えて「まだ空きがあるか」も見直し、空きが無ければ残りの待ち時間でもう一度待つ。閉じる側は、閉じたときに待っている送り手を起こす。段 5 の issue を切るときに直す。段 5b（#1223）の形は [`issue-1223-blocking-bounded-queue.ja.md`](issue-1223-blocking-bounded-queue.ja.md)
- L3：`Again` の積み直しで `execute` が `Rejected` を返したときも、§3.5 の扱い（1 回だけ試し直し、だめなら bit を下ろしてエラー）にそろえると、`MailboxRun` の行に書く。段 2 の issue を切るときに直す

### 11.9 段 0 のあとの直し

段 0（[PR #262](https://github.com/fraktor-io/fraktor-rs/pull/262)、main にマージ済み）の実装と、この設計のあいだにできたずれ 4 点を、オーナー判断で設計の文書を実装に合わせて直した。変わった点の設計レビューは行わない。[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263) の分も、あわせて直した。

| 項目 | 直した内容 | 変わった箇所 |
|:---|:---|:---|
| ずれ 1：原子操作の型を `kernel::sync` から再公開しない | `pub(crate) use portable_atomic::…` は syn-check の module-wiring（直属の子モジュール以外からの再エクスポート）に当たるため、段 0 では各ファイルが `portable_atomic` を直接 import した。`kernel/sync.rs` は `Arc` と `Weak` の別名だけを持ち、`kernel.rs` では可視性なしの `mod sync;` で宣言する | §3.2 の C1、§3.2 の `sync.rs` の行、§6 の段 0 |
| ずれ 2：switch の `AtomicBool` は core のまま | 単体テストが core の `AtomicBool` を作って渡すため、portable-atomic に替えると「既存のテストは書き換えなし」に反する。thumbv7em には 32 ビットの CAS があるので段 0 はこれで通る。CAS の無い target 向けの置き換えは段 0b（[Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)）に回す | §3.2 の C1、§6 の段 0 |
| ずれ 3：no_std の check に警告が 2 件残る | `executor::next_actor_ref` の使われない import と、`ActorRef::boundary_key` の使われないメソッドである。どちらも adaptor だけが使う kernel の `pub(crate)` の口で、std なしでは使う側が無くなる。kernel には `cfg(feature = "std")` を置けず（cfg-std-forbid）、抑制は人間が決めるため段 0 では残した。片づける先は段 1（[Issue #249](https://github.com/fraktor-io/fraktor-rs/issues/249) のコメント）で、段 1 で無理なら段 0b（#243）で片づけ、その理由を #249 に書く | §6 の段 0 の完了の条件 |
| ずれ 4：`portable-atomic-util` は target の cfg の依存に置く | `[target.'cfg(not(target_has_atomic = "ptr"))'.dependencies]` に置いた。thumbv7em とホストでは使わないので、ふつうの依存にすると cargo の `unused_dependencies` の警告が出るためである | §7.4 の依存 |
| #263：§3.7 の表の「core と同じ」は誤り | thumbv7em の 64 ビットは、portable-atomic の中でスピンロックになり、割り込みから再入すると止まる（[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)）と直した | §3.7 の「原子操作、Arc」の行の embassy の欄 |
| #263：embassy の adaptor を作る段の完了条件 | embassy の adaptor を作る段の完了条件に「#263 を閉じる（割り込みから送っても止まらないこと）」を入れた。embassy では割り込みから送るのがふつうの使い方なので、この条件を満たさない限り embassy 対応とは言わない（オーナー） | §3.7（embassy で前提になるもののあと） |

### 11.10 段 2 の実装で決めたこと

段 2（[Issue #250](https://github.com/fraktor-io/fraktor-rs/issues/250)）で、この設計に書いていなかった形を、次のとおり決めた。
どれも承認済みの不変条件の意味は変えていない（I13 は §3.10 の形にした）。I16 も例外なしで保つ（下の「priority と control-aware の関数」）。独立レビュー（固定 `b5e68e9`、判定は要修正、高 0・中 3・低 3）の指摘は、この表の各行に入れた。低 1（`ThroughputDeadline` の加算のあふれ）は、足すときに `Duration::MAX` で止める形に直した。

| 項目 | 決めた形 | 理由 |
|:---|:---|:---|
| 予約の 1 手目が読むもの | 印ではなく、通常のキューと system message のキューを読む（Pekko の `canBeScheduledForExecution` の hint は使わない） | 印や hint を読むと、仕事の無い予約が、古い読み（§3.10）より広く起きる。仕様の `register` はキューを読み、弱めた I13 はそれを前提にする。状態の語は 1 回だけ読み、閉じていればキューを読まず、suspend 中なら system message のキューだけを読む（独立レビューの低 3。scheduled の bit で読みを省くことはしない。省くと LostWakeup になる） |
| system message の印を立てる時点（#2439 で印をなくすまで） | 門のロックの中で、積んだ直後に立てる | キューを見る者は、印より先にメッセージを見ない。仕様の `control` の 1 手に当たる |
| `RawLock` | `unsafe trait` にした。安全の条件は、1 回の呼び出しで区間を 1 度だけ走らせること、同じロックの区間を同時に走らせないこと（別のスレッドや割り込みだけでなく、同じスレッドの再入も入れない。再入した `lock` は panic してもよいし止まってもよいが、区間に入ってはいけない）、前の区間の書き込みを次の区間に見せること（ロックを取るのが acquire、外すのが release）、巻き戻りでロックを外すこと。毒を無視して次の区間を走らせるのは、安全の条件ではなく kernel が求める振る舞い | `LockCell` は区間の中で `&mut T` を渡すので、排他を守らない実装があると安全なコードから未定義の振る舞いになる。`lock_api` の `RawMutex` も unsafe trait である。embassy-sync の `CriticalSectionRawMutex` と `ThreadModeRawMutex`、`critical_section::with` は、同じスレッドからの再入を許す（embassy-sync の `Mutex` が健全なのは、`&T` しか渡さず、借用の検査を中の `RefCell` に任せるため）。そのため embassy の adaptor は、これらにそのまま任せず、ロックごとの「区間の中」の印などで再入を断ってから区間を走らせる（独立レビューの中 2、PR #273） |
| `kernel::sync` の可視性 | `pub mod sync;` にした（§3.2 の「可視性なしの `mod sync;`」から変えた） | adaptor が実装する port（`RawLock`、`LockFactory`）を公開するため。原子操作の型は今までどおり再公開しない |
| `Mailbox` が持つアクター | `Mailbox<C: MailboxCell>` の型引数にした。`MailboxCell` は `invoke` と `system_invoke`（Pekko の `ActorCell` の 2 つの入口） | 段 2 は配線しないので、`ActorCell` をまだ入れられない。段 3 で `C` を `ActorCell` にする |
| 門とキューのロック | 自分専用のキューでは、門のロックの中でキューのロックを取る（逆の順では取らない）。`enqueue` と、閉じるときの `drain` がこの形である。共有のキューでは門を取らない | キューは `Arc<dyn MessageQueue>` で差し替えられるので、門と同じロックにはできない。§3.2 のロックの順序の 3 の中の順として決めた。閉じるときの `drain` を門の中で行うのは、閉じたのに自分専用のキューにメッセージが残っている状態を誰にも見せず、2 度目の `close` が 1 度目より先に空で返らないようにするため（独立レビューの低 2） |
| priority と control-aware の関数 | どのロックの外でも呼ぶ。`MessageQueue` の積む手を 2 つに分けた。`classify`（ロックの外。利用者の関数を呼んでよい）が `ClassifiedEnvelope`（Envelope と優先度）を作り、`enqueue_classified`（キューのロックの中で、自分専用のキューでは門のロックの中でもある）は値を移すだけにする。関数が panic したときの Envelope の `Drop` も、どのロックの外で走る。公開の文書には、Pekko の `PriorityGenerator` と同じく「メッセージだけで決まる純粋な関数」とだけ書き、その中から送ってよいとは書かない | I16 を例外なしで保つため（独立レビューの中 1。前の版は門のロックの中で呼んでいた）。原典の `PriorityBlockingQueue` は比較の関数をキューのロックの中で呼ぶが、Pekko はこの関数の中で何をしてよいかを約束していない。ロックの外で呼ぶのは原典が許す範囲の中の選び方で、約束は足さない（`docs/guides/porting-rules.md`） |
| std のロック | `std::sync::Mutex`（`StdLockFactory`） | 依存を足さないため（`parking_lot` は足さない。§7.4） |
| throughput、期限、優先度 | 専用の型 `Throughput`（0 は 1）、`ThroughputDeadline`（1ms 未満は無し）、`MessagePriority`（小さい数が先。型の順序は先に出るものが大きい） | 移植の規約の domain-primitive（特別な扱いを持つ値を基本型のまま渡さない）。Devin の指摘、PR #273 |
| bounded の priority と control-aware | 段 2 では入れない | 満杯の待ちと一緒に段 5 で入れる（dispatcher ごとのメールボックスの種類） |
| dispatch の型の公開 | `Mailbox`、`MailboxCell`、`MailboxRun`、`RunOutcome`、`SystemMessage` などを、段 2 では `pub` にした。公開の rustdoc には、原典が約束しない保証（I6 など）を書かず、門の作りは内部のコメントに書いた | 段 2 は配線しないので、`pub(crate)` だと使う所が無く `dead_code` の警告になる（抑制は人間が決める）。段 3 で `ActorCell` を入れるときに、`Mailbox`、`MailboxCell`、`SystemMessage` は `pub(crate)` に戻し、adaptor へ渡す `MailboxRun` は型引数の無い形にする（[#252 のコメント](https://github.com/fraktor-io/fraktor-rs/issues/252#issuecomment-7193760572)の 4）。`Mailbox::suspend`、`resume`、`close` は、それまで実行中のスレッドだけが呼ぶ前提である（独立レビューの中 3） |

### 11.11 段 3 で決めること（[Issue #252](https://github.com/fraktor-io/fraktor-rs/issues/252)）

段 3 の設計の差分である。実装の前に、設計の独立レビューを通す（§6 の冒頭）。扱うのは、段 2 のレビューから持ち越した
5 点（[#252 のコメント](https://github.com/fraktor-io/fraktor-rs/issues/252#issuecomment-7193760572)）、§11.6 の L5、
オーナーの点検で足した「Executor のアクターごとの状態を 1 か所にまとめる」、それと段 3 の中身（§6 の段 3 の行）である。

**変えないこと**：実行器の大きなロック（`ActorSystem` の `spin::Mutex<Executor>` と `try_lock`）、`ActorContext` が持つ
`&mut Executor`、生成と停止と監督と DeathWatch を実行器が同期で行うこと（段 4a〜4c で system message にする）、
`ShardBoundary` の trait の既存のメソッドと `Envelope::new` の形（テストが実装し、呼んでいる）、`run_one`・`run_until_idle`・
`await_envelope` の名前。複数スレッドの dispatcher は段 5 で、この段では入れない。

#### 11.11.1 形の全体

| 項目 | 今（main `7eb9d30`） | 段 3 |
|:---|:---|:---|
| メッセージの置き場所 | 実行器の `ShardQueue`（全体で 1 本の列）と、システムの境界 | アクターごとの `Mailbox<ActorCell>` の通常のキュー（kernel の `UnboundedQueue`）。境界は、セルの無い宛先（ガーディアン、function ref、ほかの境界、解決できなかったパス）と外からの選択（`ActorSelection`）だけに残る |
| 実行待ち | 無い（列の先頭から配る） | `ManualExecutor<C>`（kernel `dispatch/manual_executor.rs`）。`LockCell<VecDeque<ManualTask<C>>>` の FIFO。`ManualTask<C>` は `Run(MailboxRun<C>)` と `Envelope(Envelope)`（境界から来たもの、閉じたメールボックスに断られたもの）の 2 つ。型引数はメールボックスの `Mailbox<C>` と揃えるためのもので（11.11.4 の戻りの辺）、段 3 で作るのは `ManualExecutor<ActorCell>` の 1 つだけである |
| `ActorRef` の送り先 | `boundary: Arc<dyn ShardBoundary>` | `endpoint: Endpoint`。`enum Endpoint { Mailbox(Arc<Mailbox<ActorCell>>), Boundary(Arc<dyn ShardBoundary>) }`（§3.4 の案の名前のまま。`pub(crate)`）。等しさとハッシュは今と同じく id と世代だけ |
| `tell` | 境界へ `post`、実行器の中からは `ShardQueue` へ | `Mailbox` なら `Mailbox::send`：門の中で積み、`register_for_execution`（予約に勝ったら `ManualExecutor` に `Run` を積む）。`Envelope::new` は通らない。メールボックスに積むのはメッセージと送り手だけで、宛先のハンドルは複製しない（条件 1。今の `tell` は `Envelope::new(self.clone(), …)` で宛先を複製するので、段 3 の `tell` はメールボックスの宛先でこの呼び出しを分ける）。断られたら（閉じている、bounded が満杯）、そのときだけ宛先のハンドルを複製して付け、`ManualExecutor` に `Envelope` として積む。実行器がそれを今と同じ dead letters の規則で流す（下の「届けられなかった封筒」。この経路の数は 11.11.7）。`Boundary` なら今と同じく `Envelope::new` を通る |
| `Envelope` | 宛先、メッセージ、送り手 | 宛先は `Option<ActorRef>`。境界を通るとき（`Envelope::new`）と、断られて実行器へ回るときだけ持つ。メールボックスの中では持たない（メールボックスが宛先である。Pekko の `Envelope` も message と sender だけ）。条件 1 のため（下の 11.11.5） |
| 実行器の表 | `cells: Vec<ActorCell>` と、アクターごとの並行の表 | `actors: BTreeMap<(u64, u32), ActorEntry>`（id と世代で引く）。`ActorCell` そのものは `ActorEntry` ではなくメールボックスの中にある（下の 11.11.3） |
| 使わなくなるもの | — | `ShardQueue` を消す（§6 の段 8 から前倒し。段 3 で使う所が無くなり、残すと dead_code になる）。`ShardBoundary` の役目の整理は段 8 のまま |

**届けられなかった封筒**：今は、止まったアクター宛ての封筒も境界か `ShardQueue` に積まれ、実行器が配るときにセルが
見つからず dead letters へ流す（`Executor::deliver`）。段 3 でも、流す時点を同じにする。送り手のスレッドで dead letters へ
流すと、dead letters の購読者が `run_until_idle` の前に通知を受け取り、今と時点が変わるからである。メールボックスから
dead letters へ戻る辺は作らない（条件 2）。

**`run_one` と `run_until_idle`**（§3.9）：どちらも、まず境界から高々 1 件を取り、`ManualTask` の列の後ろへ回す（今の
「境界から 1 件取ってから配る」と同じ。境界が尽きなくても列が飢えない）。そのあと列の先頭から取る。

- `run_one`：`Run` は throughput を 1 にして回す。通常のメッセージを 1 件配ったら `true` を返す。system message だけの実行や、
  空の実行（§3.10 の古い読み）なら、列の次を続けて回す。`Envelope` は 1 件を配って（または dead letters へ流して）`true`。
  列が空になったら `false`
- `run_until_idle`：`Run` は設定の throughput（手で回す dispatcher の既定は Pekko と同じ 5。`reference.conf:622`）で回す。
  境界と列が両方空になるまで続ける
- rustdoc は §3.9 の案に書き直す（`ActorSystem::run_one` と `WeakActorSystem::run_one`）

**アクターの間の順**：今の全体の FIFO は、メールボックスごとの FIFO と、実行待ちの列の FIFO（throughput の件数ずつ）に
変わる。同じ送り手から同じ宛先への順（I9）は保つ。原典が約束するのはこの順だけである
（`message-delivery-reliability.md:109-130`）。#251 の一覧の段 3 の 2 行は、その一覧の直し方で red の工程のコミットに
分けて直す。一覧に無いテストが順の違いで落ちたときは、テストを書き換えずに原典の振る舞いを確かめ、運用担当へ上げる
（#251 の試作の順は、この段の順と同じではない。試作は「最後に積まれた宛先の、いちばん古い封筒」を選んだ）。

#### 11.11.2 1 回の実行と `&mut Executor` の文脈（持ち越しの 3 と 5、L5）

`MailboxCell` に、実行が貸す文脈の型を足し、`invoke` が「続けてよいか」を返す形にする。

```rust
pub(crate) trait MailboxCell: Send + Sized {
  /// What a run lends the cell: the executor in stage 3.
  type Env: ?Sized;
  fn invoke(&mut self, env: &mut Self::Env, mailbox: &Mailbox<Self>, envelope: Envelope) -> Next;
  fn system_invoke(&mut self, env: &mut Self::Env, mailbox: &Mailbox<Self>, message: SystemMessage);
}

pub(crate) enum Next { Continue, Yield }

impl<C: MailboxCell> MailboxRun<C> {
  /// `budget` overrides the throughput of the mailbox (`run_one` passes 1).
  pub(crate) fn run(self, env: &mut C::Env, budget: Option<Throughput>) -> RunReport<C>;
}

pub(crate) struct RunReport<C> { pub(crate) outcome: RunOutcome<C>, pub(crate) delivered: usize }
```

段 3 では `ActorCell` の `Env` は `Executor` である。`ManualExecutor` から取った `Run` を、実行器が自分を文脈にして回す
（`run.run(self, budget)`）。`ActorCell::invoke` は、今の `Executor::deliver` のうち `receive` を回すところ（特別なメッセージの
見分け、catcher、`ActorContext`、`become` の枠）を行う。

**`Yield`（11.6 L5 とは別の、段 3 の橋渡し）**：今の `deliver` は、`receive` のあとでセルを表に戻してから、同じアクターに
対する後の仕事をする。失敗の処理（再起動か停止）、`stop_and_reply` の停止、`Kill`、`PoisonPill`、`finish_boundary` の
停止と ChildTerminated の通知である。どれもセルが表にあることを前提にする（実行中のセルは表に無いので、
`stop_with_sender` は実行中の相手には何もしない）。段 3 ではセルは実行が持っているので、これらの仕事を `invoke` の中では
できない。そこで、`invoke` は、こうした仕事が残ったときに `Yield` を返し、実行器はその仕事を `ActorEntry` の
`after_run` に記録する。実行はそこで次のメッセージを取らずに終わり（throughput を使い切ったときと同じ終わり方。
§3.5 の 4〜6。待っている system message は処理し切ってから終わる。Quint の `yieldRun`）、`run` が返ったあと、セルが
メールボックスに戻った状態で、実行器が記録した仕事をする。仕事が残らないメッセージ（ふつうの配送）は `Continue` で、
throughput の件数まで続ける。段 4 でこれらが system message になり、実行の中で処理されるようになったら、`Yield` は消す。

`after_run` の値は次の 3 つである。

```rust
/// What a run left for the executor, to do once the run has returned (11.11.2).
enum AfterRun {
  /// `receive` failed under the catcher. `message` is the cause, `sender` the
  /// sender of the failed message, which `apply_failure` hands to the hooks as
  /// `sender()` (its `original_sender`).
  Failed { message: String, sender: ActorRef },
  /// `Kill`: the parent decides for a killed child (`handle_kill`).
  Kill,
  /// A stop: by `stop_and_reply`, or by `PoisonPill`. `sender` is the sender
  /// of the failed message when the message also failed, as today.
  Stop { sender: Option<ActorRef> },
}
```

`invoke` は、1 件のメッセージの結果から、次の表で `Next` と `after_run` を決める。上の行ほど優先する。今の `deliver` の
分岐をそのまま移したもので、時点も同じである。

| メッセージとその結果 | `Next` | `after_run` | 今の `deliver` |
|:---|:---|:---|:---|
| `Kill` | `Yield` | `Kill`（`receive` を呼ばない。下の「失敗の扱い」と同じく suspend する） | `handle_kill` |
| `PoisonPill` | `Yield` | `Stop { sender: None }`（`receive` を呼ばない） | `stop_at_boundary` |
| 失敗し、このアクターが `stop_and_reply` を登録している | `Yield` | `Stop { sender: Some(元の送り手) }`。停止を失敗より優先し、`apply_failure` は呼ばない | `Failed` の分岐の `deferred_stop` |
| 失敗した | `Yield` | `Failed { message, sender }` | `apply_failure` |
| 成功し、`stop_and_reply` を登録している | `Yield` | `Stop { sender: None }` | `Completed` の分岐の `self.stop` |
| 成功し、実行器の境界の仕事が残った | `Yield` | なし | 毎回の `finish_boundary` |
| 成功し、何も残らない | `Continue` | なし | `finish_boundary` は何もしない |

「境界の仕事が残った」は、`invoke` が自分の枠（`exit_frame`）を出たあとで、実行器の `pending_stops`、
`pending_decider_failures`、`pending_child_terminated` のどれかが空でないことである。今の `finish_boundary` は、この 3 つが
すべて空なら何もしない。したがって `Continue` を返すのは、今の `finish_boundary` が何もしない場合とちょうど同じで、
`receive` の中から頼んだ停止（`context.stop`）は、今と同じく次のメッセージの前に効く。throughput が 5 で、ほかの
アクターを止めるメッセージの後ろに 4 件が待っていても、2 件目は、その相手が止まったあとで処理される。

`invoke` が見分けるメッセージは、`Kill`、`PoisonPill` と、DeathWatch の通知（`Arc<PendingTermination>`）である。通知は、
今と同じく実行器の表で引き、表に無ければ（古い通知）配らずに `Continue` を返す。配らなくても、1 件取り出したことは
`delivered` に数える（今の `run_one` は、この場合も `true` を返す）。`ActorSelectionMessage` と `StopDeadLetterListener` は
境界を通るので、`ManualTask::Envelope` の側で今と同じに扱う。

`Kill` と `PoisonPill` の後ろのメッセージは、同じ実行では処理されない（`Yield` で終わるため）。`Kill` なら親の判断のあとに
回る（既定の decider は `Stop` なので、停止の `close` で dead letters へ行く）。`PoisonPill` なら停止の `close` で
dead letters へ行く。どちらも今と同じである。

`after_run` は、1 回の実行に高々 1 つしか生まれない。`Yield` を返したら、実行は次の通常のメッセージを取らないからである。
`Option` 1 つで足りるのはこのためで、失敗と停止の重なりは、上の表のとおり `invoke` が 1 件の中で決める。system message の
失敗（下）は、`after_run` が空のときだけ記録する（すでに `Failed` か `Kill` があれば、原典の `isFailed` と同じく後の失敗は
記録しない。`Stop` があれば停止が勝つ）。

**`run` が返ったあとの実行器の仕事**：実行器は、`ManualExecutor` から取った `Run` を回して返ったら、次の `ManualTask` を
取る前に、次の順に行う。

1. そのアクターの `after_run` を取り出す（`take`）
2. `Kill` なら `handle_kill`、`Failed` なら `apply_failure`、`Stop` なら `stop_with_sender`。セルは `try_take_cell` で
   取り出す（実行は返っているので、必ず取れる。取れなければ I1 と同じく panic する）
3. `Kill` と `Failed` で、判断を当て終えたあとにメールボックスがまだ開いていれば、Resume の system message を 1 つ送る
   （下の「失敗の扱い」）
4. `finish_boundary` をする（いつも。今の `deliver` の最後と同じ）

**失敗の扱い（catcher があるとき。原典の NonFatal）**：原典の `ActorCell.invoke`（`ActorCell.scala:568-581`）は、1 件ごとに
NonFatal な例外を捕まえて `handleInvokeFailure`（`FaultHandling.scala:215-234`）を呼ぶ。`handleInvokeFailure` は、そのアクター
を suspend し、親へ `Failed` を送る。親の判断（Resume、Recreate、Stop）が system message で届くまで、通常のメッセージは
処理されない。段 3 もこの形にする。

- `ActorCell::invoke` は、今の `deliver` と同じく `receive` を catcher で包む。失敗したら、自分のメールボックスを suspend
  する（実行の中なので I4 に合う。段 2 の Suspend の処理と同じ口）。そのあと上の表のとおり `Yield` を返す。suspend
  されているので、実行の終わりの予約は、通常のメッセージだけでは勝たない（Quint の `failInvoke`）
- 実行器は、`run` が返ったあと、今の `apply_failure` で親の判断（Restart、Stop、all-for-one、decider の panic なら
  親の失敗）を当てる。当て終えて、失敗したアクターのメールボックスがまだ開いていれば、Resume の system message を 1 つ
  送る（`Mailbox::system_enqueue` と予約。Quint の `decide`）。Restart なら再起動のあと、Stop で止まっていれば送らない。
  原典では、親の Resume、Recreate の終わり（`finishRecreate` の `resumeNonRecursive`）、escalate の先の判断（`faultResume`
  の `resumeChildren`）が、それぞれ失敗した子の suspend を解く。fraktor の `Directive` には Resume が無い（Restart と
  Stop だけ）ので、段 3 で Resume を送るのは、Restart のあとと、親の失敗（escalate）を当てたあとに子が残った場合である
- 段 3 では判断は `run` が返った直後に同期で済むので、suspend が実際に効くのは、同じ実行の残りと、判断の前の予約の分
  だけである。それでも Quint の `failInvoke` と `decide` と同じ形にしておき、段 4 で判断が system message になったときに
  書き換えずに済むようにする。失敗ごとに、Resume のための実行が 1 回増える（失敗はまれなので、速さの報告には含めない）
- system message も 1 件ごとに catcher で包む（原典の `systemInvoke` の `invokeAll`）。失敗したら、その 1 件の効果は残す
  （メールボックスの数の操作は、利用者のコードより前にある）。上と同じく suspend し、`after_run` が空なら `Failed` を
  記録して、残りの system message を処理し続ける（Quint の `failSystem`）。`Terminate`（段 4a）の `post_stop` の失敗は、
  今の `run_post_stop` と同じく publish するだけで、停止は最後まで進む（原典の `finishTerminate`）。段 3 で実行器が送る
  system message は上の Resume だけで、利用者のコードを走らせないので、この経路を使うのは段 4 からである
- 同じアクターが毎回失敗しても、1 回の実行で失敗するのは 1 件だけで（`Yield` で終わる）、そのあとは親の判断が決める。
  Restart の回数は今の `RestartLimit` で抑えられ、超えれば Stop になる。`run_until_idle` が返らなくなることはない

選ばなかった形：

- 段 3 の手で回す dispatcher の throughput を、いつも 1 にする。後の仕事の時点は保てるが、§3.9 のオーナーの訂正
  （1 回の実行で throughput の N 件）に、段 4 まで反する
- `invoke` の中で、実行器がセルを `&mut` で受け取って後の仕事もする。`apply_failure`、`stop`、`restart_cell`、all-for-one が
  セルを値で出し入れする形を、すべて書き換えることになる。段 4 で system message にするときに、もう一度書き換える
- 失敗しても suspend せず、判断が同期で済むことだけに頼る。段 3 では観測できる違いは無いが、Quint の `failInvoke` と
  形が合わず、段 4 で判断を system message にしたときに、判断の前に次のメッセージを処理する誤り（再レビューの高 2）が
  そのまま残る

**`RunReport::delivered`（持ち越しの 5）**：`run_one` が「通常のメッセージを配ったか」を知るためのもの。

**巻き戻り（catcher が無いとき。原典の fatal。§11.6 L5 と持ち越しの 2）**：catcher が無いシステムでは、`receive`、
system message、ライフサイクルのフック、function ref の handler の panic は捕まえられず、外へ巻き戻る。原典で `invoke` が
捕まえない致命的な例外（fatal）に当たる。原典では、`Mailbox.run` の `finally` が `setAsIdle` と予約をし、例外はスレッドの
uncaught exception handler へ行く。`ActorSystemImpl` の handler は、fatal ならシステムを終える（`jvm-exit-on-fatal-error`
が on なら JVM ごと終える）。回復は約束しない。段 3 もこれに合わせる。

1. メールボックスの guard（`MailboxRun::run`）は、原典の `finally` と同じことをする。セルを戻し（閉じていれば戻さず、
   ロックの外で捨てる。持ち越しの 1）、system message の列が空でなければ印を立て直し（`process_all_system_messages` の
   途中の panic で、印が下りたまま列に残るのを防ぐ）、scheduled の bit を下ろし（`set_as_idle`）、予約を読み直して、勝ったら
   `ManualExecutor` に `Run` を積む（戻りの辺の `Weak` を `upgrade` する。巻き戻りの経路だけ）。メールボックスは、この
   あと何が起きても I2、I3、I11 を保つ（Quint の `panicInvoke`、`panicSystem`）
2. 実行器は、その panic を致命的とみなす。`ActorSystem` と `WeakActorSystem` が実行器を借りる口を、closure を取る 1 つの
   関数にまとめ、closure が正常に返ったときだけ印を立てる。印が立たないままロックを外すとき（巻き戻ったとき）は、
   実行器を「致命的」の状態にし、実行中の枠（`running`）と `boundary_active` を空に戻す。このとき利用者のコードは
   走らせない（取り出した `ActorRef` などは捨てずに退避し、終了の処理で捨てる。巻き戻りの最中に利用者の型の `Drop` を
   走らせないため）。panic は、今と同じく呼び出し元（`run_until_idle` など）へ出る
3. 「致命的」の実行器に入る次の呼び出しは、何よりも先にシステムを終える（`stop_all`。原典の handler の `terminate()`）。
   そのあとは、今の終了したシステムへの呼び出しと同じに扱う（`run_until_idle` は何もしない、生成は断られる）。
   `ActorSystem` の drop は、今と同じく `stop_all` を呼ぶので、次の呼び出しが無くても解放される（条件 4）。
   原典の handler は fatal の時点で `terminate()` を呼ぶが、段 3 の終了は次の呼び出しまで遅れる。巻き戻りの最中には
   実行器を安全に呼べず、手で回す実行器には handler に当たる背景の担い手が無いためである。段 5 のプールでは、この終了を
   どのスレッドのどの呼び出しが担うかを、段 5 の設計に明記する

この形では、guard が予約し直したメールボックスは、もう回らない（次に回すときには、システムを終えている）。保留中の停止や
decider の失敗が止まったまま配送だけが進む状態（再レビューの高 2 の 1）は起きない。同じアクターの panic が繰り返されて
`run_until_idle` が返らないこと（高 2 の 2）も起きない（panic は 1 回で呼び出し元へ出て、そのあとシステムは終わる）。
panic で失われたメッセージと system message は、Quint では `lostToFatal` と `sysLostToFatal` に数え、処理済みには数えない
（I8、I12 で喪失が見える）。

段 5 のプールのスレッドも同じにする。スレッドを巻き戻った panic は、システムを終える（原典の handler と同じ）。前の版は、
「catcher の無いシステムで panic が外に出たら、そのシステムは使い続けない」案を、段 5 のプールでスレッドが 1 本死んでも
ほかのメールボックスは止めない、という理由で退けた。しかし原典も fatal のあとはシステムを終えるので、この理由は原典に無い
保証を足すものだった。取り下げる。

今との違い：今は、catcher の無い panic のあとも、そのアクターのセルを失ったまま、システムを使い続けられる。段 3 からは、
次の呼び出しでシステムが終わる。catcher の無いシステムで panic したあとにシステムを使い続けるテストは無い（`run_until_idle`
を `catch_unwind` で包むテストは、どれも catcher つきで、panic が外へ出ないことを確かめている。2026-11-27 に
`grep -rn catch_unwind crates/` で確かめた）。

**実行の始め（持ち越しの 1）**：`run` は、セルを取り出す前に `is_closed()` を見る。閉じていれば何も処理せず、
§3.5 の 5〜6 だけを行う（閉じたメールボックスの予約は必ず負けるので `Idle`）。

#### 11.11.3 アクターごとの状態を 1 か所にまとめる（オーナーの点検、#278 の 4）

今の `Executor` は、アクターごとの事実を、アクターをキーにした並行の表に持つ。段 3 で、アクター 1 つの事実を
`ActorEntry` 1 つにまとめる。

```rust
struct ActorEntry {
  mailbox: Arc<Mailbox<ActorCell>>,            // the actor's mailbox; the cell lives inside it
  stash: Vec<(u64, Envelope)>,                 // was Executor::stashes
  capacities: (CapacityLimit, CapacityLimit),  // was Executor::actor_capacities
  supervision: ParentEntry,                    // was Executor::parents (strategy, children, stopping)
  deferred_replies: Vec<DeferredReply>,        // was Executor::deferred_replies
  after_run: Option<AfterRun>,                 // what a Yield left (11.11.2)
}
```

- 表は `BTreeMap<(u64, u32), ActorEntry>` で、`ActorRef` の id と世代で引く。今の線形の検索（`cells.iter().position`）の
  ほとんどが無くなる（S5〜S7 で効く）。`ActorRef` からメールボックスへは、`Endpoint` が直接指す
- 「実行中のセルは表に無い」という今の意味は保つ。セルを取り出す口は `Mailbox::try_take_cell`（`Option`）で、実行中の
  アクター（セルが実行か外側の枠にある）は `None` になる。今の `cells.iter().position` が `None` を返す場合と同じである。
  エントリは、止まるまで表に残る（`is_live` が `running` を見る必要が無くなる）
- 子の一覧は、表の順（id の順＝生成の順）で引く。今の `Vec` は配送のたびにセルを末尾へ戻すので、順が配送で入れ替わる。
  この順に頼るテストが落ちたら、11.11.1 の「アクターの間の順」と同じく扱う
- まとめないもの：二者の間の関係の表（`watchers`、`watch_messages`、`pending_terminations`、`function_refs`、`function_parents`、
  `function_watching`、`user_children`）。片方が function ref や、ほかのシステムのハンドルで、エントリを持たないことがある。
  原典はこれをセルの DeathWatch（`watching`、`watchedBy`）に持つので、段 4c で DeathWatch を system message にするときに
  セルへ移す
- `ActorEntry` を `ActorCell` の中に置く形（原典の `ActorCell` に近い）は、段 3 では採らない。`stash` などは、そのアクターの
  `receive` の最中（セルが実行の手にあるとき）に実行器が読み書きするので、段 3 では実行器の側に置くしかない。段 4 で
  文脈が自分のセルを借りる形（§6 の段 4）になったら、セルへ移す

#### 11.11.4 型の公開と、メールボックスの戻りの辺（持ち越しの 4、条件 2）

- `Mailbox`、`MailboxCell`、`MailboxRun`、`RunOutcome`、`SystemMessage` を `pub(crate)` にする（段 2 で `pub` にしたのは、
  使う所が無いための dead_code を避けるためだった。§11.10）。`MessageQueue`、`MessageQueueFactory`、4 種類のキュー、
  `RunLimits`、`Throughput`、`ThroughputDeadline`、`MessagePriority`、`ClassifiedEnvelope` は、adaptor が実装・選ぶ port なので
  `pub` のまま
- adaptor へ渡す型引数の無い公開の `MailboxRun` は、段 3 では作らない。段 3 の `run` は `&mut Executor` を文脈に取るので、
  adaptor が呼べる `run` がまだ無いからである。`TaskExecutor` の port と一緒に段 5 で作る（中身は `Arc<Mailbox<ActorCell>>`。
  その時点の文脈は段 4 で決まる）。持ち越しの 4 の「非ジェネリック化」は、この理由で段 5 へ送る
- メールボックスから外への辺は、`Weak<ManualExecutor<C>>` の 1 本だけにする（条件 2。`Mailbox<C>` が持つので型引数は `C` で、段 3 で使うのは `C = ActorCell` だけ。11.11.1）。dispatcher へ `Run` を積むのにも、
  届けられなかった封筒を回すのにも、これを使う。`upgrade` に失敗したら（システムが無い）、積まずに捨てる。システムや
  dead letters への辺は作らない。#101 からは、プールで動くメールボックスが、閉じるまで `ExecutorLink` も持つ（2026-12-26 に
  オーナーが承認した、条件 2 の例外）
- 段 2 の `Mailbox::new` と `Mailbox::sharing` は、戻りの辺の無いメールボックスを作る形で残す（段 2 の単体テストが使う）。
  アクターのメールボックスは、戻りの辺を渡す別の口で作る
- `ask` の driver の鍵（今は宛先の境界のアドレス）は、`Mailbox` の宛先では `ManualExecutor` が持つシステムの鍵（今と同じ
  境界のアドレス）を、`upgrade` して読む。同じシステムかどうかの判定（今の `shares_boundary_with`）は、`Weak::as_ptr` を
  比べる（原子操作を使わない）
- `MessageQueue` に `enqueue_first`（既定は「できない」を返す）を足す。`unstash_all` が、今の `ShardQueue::prepend_locally` の
  代わりに使う（Pekko の `DequeBasedMessageQueue.enqueueFirst`）。kernel の `UnboundedQueue` が実装する

#### 11.11.5 停止と解放（持ち越しの 1、条件 3 と 4）

`Arc<Mailbox>` → セル → `self_ref`（`ActorRef`）→ `Arc<Mailbox>` の強い循環が、どのアクターにもできる。ほかに、
キューの中の封筒の送り手、振る舞いが持つ `ActorRef`、実行器の表と `ManualExecutor` の列も、`Arc<Mailbox>` を持つ。
次で断つ。

| 時点 | すること |
|:---|:---|
| アクターの停止（`stop_with_sender`、今の順を保つ） | セルを `try_take_cell` で取り出して `post_stop` を回す（今の `cells.remove` に当たる）。今の `queued_to_dead_letters` の時点で `Mailbox::close` を呼び、返った通常のメッセージを dead letters へ流す（条件 3。今と同じく `PendingTermination` は `Terminated` にする）。`ManualExecutor` から、そのメールボックスの待っている `Run` を取り除く（下の Quint の `closeOutside`）。エントリを表から外し、セルとエントリは、どのロックも持たない所で捨てる（I16） |
| 実行の終わり（guard） | 閉じていればセルを戻さず、ロックの外で捨てる（段 3 では停止は実行の外なので起きないが、段 4a の §11.6 L3 を前倒しして型で守る） |
| システムの終了（`stop_all`） | すべてのメールボックスを閉じ、セルを取り出して捨てる。`ManualExecutor` の列を空にする。境界の扱いは今と同じ。catcher の無い panic のあとの終了（11.11.2 の巻き戻りの 3）も、これを通る |

**セルを取り出せない停止（実行中のアクターへの停止）**：段 3 の停止は、どれも実行の外で行う。実行中（セルが実行の手に
ある間）に頼まれた停止は、今と同じく実行器の `pending_stops` に積まれ（`context.stop`、`stop_and_reply` の後の停止、
decider の失敗の停止も同じ）、`finish_boundary` が行う。`finish_boundary` は実行中の枠が空のときしか動かず、実行は必ず
枠の中にあるので、それが動くのは `run` が返ったあと、セルがメールボックスに戻ってからである（11.11.2 の「`run` が
返ったあとの実行器の仕事」の 4）。自分自身への停止は、`after_run` の `Stop` として同じ時点に行う。実行中の子を止める
`complete_child_stops_of` は、今と同じく実行中の相手を残して `finish_boundary` へ回す。

したがって、`stop_with_sender` が `try_take_cell` で `None` を受けるのは、上の決まりが破れたときだけである。そのときは、
I1 と同じく panic する（停止を捨てると、名前の解放と watcher への `Terminated` が失われ、待つと 1 スレッドでは終わらない
ため）。Quint の `closeOutside` が、作業者が全員 `Free` のときだけ閉じるのは、この決まりを表している（負の対照
`CloseDuringRun`）。段 4a で停止が `Terminate` の system message になったら、停止はそのアクターの実行の中で起き、
この決まりは要らなくなる。

`ActorRef` を外で持ち続ける利用者がいれば、メールボックスそのもの（閉じて、セルもキューも空の入れ物）は残る。中身は
解放されている。条件 4 のテストは、`cfg(test)` の口でメールボックスの `Weak` を取り、(a) アクターを止めてハンドルを捨て、
`run_until_idle` のあとに `upgrade` が失敗すること、(b) 互いのハンドルを持ち合うアクターと、キューに残ったメッセージが
あるままシステムを終えたあとに、すべての `upgrade` が失敗することを確かめる。

#### 11.11.6 testkit の待ち（`WakeSignal`）

- kernel `dispatch/wake_signal.rs` に port `WakeSignal: Send + Sync` を置く。`notify(&self)` と `wait(&self, max) -> bool`。
  `notify` は印を立てて起こし、`wait` は印が立つか時間が切れるまで待って印を下ろす（`wait` の前の `notify` を失わない）
- `ManualExecutor` は、列が空から空でなくなったときに `notify` する（毎回ではない）。function ref の境界
  （`FunctionBoundary`）は、handler を回したあとに `notify` する（test actor にメッセージが届いたとき。§3.6）
- 合図は、`ActorSystem::new(name, boundary)` に渡された境界から受け取る。`ShardBoundary` に既定つきのメソッド
  `wake_signal(&self) -> Option<Arc<dyn WakeSignal>>`（既定は `None`）を足す。adaptor の `ChannelBoundary` は `CondvarSignal`
  （adaptor の `WakeSignal` の実装）を作って返し、自分の `post` でも鳴らす。これで、境界に来たものと、実行待ちと、
  test actor への到着を、1 つの待ちで受ける。`ActorSystem::new` の引数を増やす形は採らない（今のテストと testkit は
  `ActorSystem::new(name, ChannelBoundary)` で作り、書き換えずに合図が付く必要がある）
- `await_envelope(max)`：境界か列に仕事があれば、すぐ `true`。合図があれば、期限（呼んだ時点に `max` を足した時刻）
  まで、`wait(残りの時間)` と見直しを繰り返す。見直して仕事があれば `true`、期限が来たら `false`。合図が別の仕事の
  もの（たとえば、もう片づいた仕事）で、見直しても仕事が無ければ、残りの時間で待ち直す（その時点では `false` を返さない。
  testkit の `expect_msg` が、期限より早く「来なかった」と判定しないため）。合図の無い境界（テストが自作した境界）では、
  今と同じく `poll_within(max)` で境界を待つ。testkit の `await_one` は呼び方を変えない
- 測り方：別のスレッドが 50ms 後にアクターへ送り、`await_envelope(5s)` がすぐ返ることを確かめる単体テスト（合図に落ちて
  いなければ 5 秒待つ）と、testkit の `expect_msg` の待ちの時間の分布（送ってから受け取るまで）を測って報告する

#### 11.11.7 不変条件と Quint

所有権モデルの改訂の条件（§3.4）：

| 条件 | 段 3 の形 | 確かめ方 |
|:---|:---|:---|
| 1 | 下の「条件 1 の数」。届く経路では満たす。断られる経路（閉じている、bounded が満杯）では満たさない | 下の「条件 1 の数え方」 |
| 2 | 11.11.4 の `Weak<ManualExecutor<C>>` の 1 本だけ | 型で見る |
| 3 | 11.11.5 の停止で、`close` が返したものを dead letters へ流す | 既存の stash と dead letters のテストと、11.11.5 の (b) |
| 4 | 11.11.5 | 11.11.5 の (a) と (b) |

**条件 1 の数**：決定文書の改訂の条件 1 は、2 つのことを求める。(1-1) メールボックスの Arc は 1 件さばくごとには複製
せず、複製は予約（idle から scheduled）のたびに 1 つだけ。送り手のハンドルを Envelope に入れるときの複製は、今の
`ActorRef` の複製と同じ数。(1-2) 1 件あたりの原子操作の数は、今（宛先と送り手のハンドルで Arc を 4 つ複製）を超えない。
§3.4 の確かめ方の欄は、段 3 を「送り手のハンドル（path と mailbox）の 2 つと予約の 1 つで、計 3 つ」と数えた（オーナーが
決めた文言）。この数え方は変えない。前の版は、戻りの辺の `Weak::upgrade` を足して「最悪 4」と書き直したが、それは
承認済みの数え方を段の設計が差し替えることになるので、取り下げる。ここでは、Arc の複製（1-1 と §3.4 の「計 3 つ」が
数えるもの）と、原子操作（1-2 が数えるもの。複製に `upgrade` の強い参照の数の増加を足したもの）を分けて書く。
数は 1 件あたりの増加だけを数える（捨てるときの減少は、今の 4 つにも同じ数だけあるので、比べる数に入れない）。

| 経路 | 送り手のハンドル | 宛先のハンドル | 予約の `MailboxRun` | 戻りの辺の `upgrade` | Arc の複製 | 原子操作 |
|:---|:---|:---|:---|:---|:---|:---|
| 今（main）、どの経路も | 2 | 2 | — | — | 4 | 4 |
| 届く。送り手は予約に勝たない（宛先が実行中か予約済み。S1 のまとめ送り、S2・S3 の自分への送信） | 2 | 0 | 0 | 0 | 2 | 2 |
| 届く。送り手が予約に勝つ（宛先が idle。S4 の往復、testkit の「外から 1 件送って `run_one`」） | 2 | 0 | 1 | 1 | 3 | 4 |
| プールを通って届く。送り手が予約に勝つ | 2 | 0 | 1（実行器へ移る） | 0（メールボックスが実行器を知っている） | 3 | 3 |
| 実行の終わりの予約し直し（`RunOutcome::Again`）。手で回すとき | — | — | 0（`MailboxRun` を動かす） | 0（回す側が `ManualExecutor` を持つ） | 0 | 0 |
| 実行の終わりの予約し直し（`MailboxRun::leave_idle`）。プールのとき | — | — | 0（`MailboxRun` を実行器へ移す） | 0（メールボックスが実行器を知っている） | 0 | 0 |
| 断られる（閉じている、bounded が満杯） | 2 | 2（実行器へ回す `Envelope` に宛先が要る） | 0 | 1 | 4 | 5 |

回し方による違い：数を決めるのは、送り手が予約に勝つかどうかで、`run_until_idle` か `run_one` かではない。手で回す
システムでは、この 2 つのどちらで回しても、実行の終わりの予約し直しは `MailboxRun` を動かすので、複製は起きない。
`run_one`（throughput 1）で自分へ送り続けるアクター（S3）は 1 件 2 つ、testkit のように外から 1 件送るたびに `run_one`
で回す形は、宛先が毎回 idle なので 1 件 4 つ（原子操作）になる。§3.4 の 1 項（メールボックスの Arc は 1 件さばくごとには
複製しない）は、予約に勝つ送り手の複製が「予約のたびに 1 つ」に当たるので、この形でも満たす。

プールでは、実行の終わりの予約し直しが、メールボックスのハンドルをもう一度実行器へ移す。断られると仕事が戻るので、そのための複製は
要らない（#2480）。多くの数をまとめて送るときの 1 件は、複製も原子操作も 2 つである。

プールの 2 行には、`ExecutorLink` のハンドルを数えていない。下の「#101 からの数」では数える。

判定：

- 届く経路は、条件 1 を満たす。Arc の複製は最悪 3 で、§3.4 の「計 3 つ」と同じ。原子操作は最悪 4
  で、今の 4 を超えない
- プールを通り、送り手が予約に勝つ送信も、条件 1 を満たす。Arc の複製は 3、原子操作は 3 である（下の「#101 からの数」）。
  複製するのは、送り手のハンドル、予約のためのメールボックスの Arc、渡すための `ExecutorLink` の 1 つずつである。メールボックスを
  回すスレッドは、メールボックスの `ExecutorLink` を置き場から取り出し、idle にする前に戻すので、何も数えない。
  #2480 は 2 段階でここまで減らした。複製が 4、原子操作が 5 だったものを、まず 4 と 4 に、次に 3 と 3 にした。
  `MailboxRun` のハンドルが、メールボックスそのものとして実行器へ移る。原典（`Dispatcher.scala:146-171`）と同じである。
  断られた仕事は、自分で実行を手放す
- 断られる経路は、条件 1 を満たさない。1 件あたり、Arc の複製は 4（宛先のハンドルの複製で、メールボックスの Arc を
  1 件ごとに 1 つ複製する。1-1 に反する）、原子操作は 5（今の 4 を 1 超える。1-2 に反する）。理由は、届けられなかった
  封筒を dead letters へ流す時点を今と同じにするため（11.11.1）に、宛先を付けて実行器へ回すことと、実行器へは戻りの
  辺（条件 2 の `Weak`）しか無いので `upgrade` が要ることである
- 決定文書のとおり、この数と理由は、運用担当からレビュー担当経由でオーナーへ報告する。段 3 で採らない直し方は次の 2 つで、報告に
  添える
  - path をメールボックスへ移す（`ActorRef` を id、世代、endpoint にする）：届く経路は 1〜3、断られる経路は 3 になる。
    `Mailbox<C>` に path を持たせると、段 2 の型と単体テストの形が広く変わる
  - 断られたものを、送り手のスレッドで dead letters へ流す：Arc の複製は 4（送り手 2＋DeadLetter の宛先 2）、原子操作は 4、`upgrade` は 0。1-2 は満たし、1-1 は宛先の endpoint の複製で満たさない（オーナーへ記録）。前の版の「2 になる」は、原典の `DeadLetter(message, sender, receiver)` が宛先のハンドルを持つことを数えていなかった（#286、運用判断 2026-11-27）。原典の
    `DeadLetterMailbox` も送り手のスレッドで流すので原典には近いが、dead letters の購読者が `run_until_idle` の前に通知を
    受け取り、今の時点が変わる。今の時点に頼るテストを洗い出してからでないと採れない

  上の 4／4・`upgrade` 0 は、数える範囲を限った数である（プルリクエスト #295 のレビューで明記した）。数えるのは、
  数え上げを置いた場所（`ActorRef` と `Endpoint` の複製、予約、`Mailbox::executor` の `upgrade`）で、`tell` から
  送り手のスレッドで dead letters へ流し終えるまでの区間であり、数え上げのテストが購読者の無い形で確かめた数で
  ある。流したあとの EventStream への発行は数に入らない。発行には、購読表の弱参照の `upgrade`
  （`EventStreamBusWeak::publish`）と、購読者 1 件ごとのハンドルの複製があり、抑制されたメッセージを
  `SuppressedDeadLetter` に包むときは dead letters のハンドルの複製も加わる。これらは、実行器が流していた形でも
  発行の側にあったものであり、断られる経路全体の上限ではなく、発行 1 回あたりの数として別に読む。

**#101 からの数**：`ActorRef` は、変わらない中身を指す `Arc` 1 つになった。送り手の無いメッセージの送り手は、中身を
持たないハンドルである。上の表は、段 3 が承認されたときの数を残したものである。いま検査が期待する数は次のとおりである。

| 経路 | Arc の複製（送り手あり） | Arc の複製（送り手なし） | 戻りの辺の `upgrade` |
|:---|:---|:---|:---|
| 届く。送り手は予約に勝たない | 1 | 0 | 0 |
| 届く。送り手が予約に勝つ。手で回すとき | 2 | 1 | 1 |
| 届く。送り手が予約に勝つ。プールのとき | 3（うち 1 は `ExecutorLink`） | 2（うち 1 は `ExecutorLink`） | 0 |
| プールでまとめて送るときの、次の 1 件。throughput 5 | 1.2（うち 0.2 は `ExecutorLink`） | 0.2 | 0 |
| 断られる。送り手のスレッドで発行する | 2 | 2 | 0 |

断られたメッセージは、`DeadLetter` のために宛先を複製する。送り手が無いときは dead letters も複製する。`DeadLetter` が、
送り手の代わりに dead letters を名乗るためである（`AbstractDispatcher.scala:51`）。

**条件 1 の数え方**：kernel の `sync::Arc` は標準の `Arc`（CAS の無い target では `portable_atomic_util::Arc`）の別名で、
複製の回数を数える仕掛けが無い。`strong_count` を見るだけでは、見る前に捨てられた複製を数えられない。製品のコードに
試験のための数え上げは置かず（#985）、Rust の側は次の 2 つで確かめ、Quint の側で上限を仕様として保つ。

- 複製が起きる場所を限る。`Arc<Mailbox<ActorCell>>` は、`Endpoint`、`MailboxRun`、実行器へ渡す `Runnable`、`ActorEntry` の外へ見せない
  （フィールドを private にする）。複製を書いてよいのは、`Endpoint` の `Clone`（種類ごとに 1 行の手書き）、
  `Mailbox::try_schedule` の予約、`Mailbox::link` での `ExecutorLink`（渡すたび）、`Mailbox::enter_slot` での `ExecutorLink`（実行の終わりに、期限の来たタイマーか、置かれたままの ticket があるときだけ）だけにする。プールへ最初に渡すときの 1 回は、メールボックスの一生に 1 度である。生成のときの複製（表と `ActorRef` へ）は 1 件ごとではないので、送受信の
  区間の外で起きる
- 数は、ここに挙げた場所の数であり、すべての原子操作の数ではない。切符がメールボックスのほかに持つもの（回す側が
  `upgrade` する、システムの `Weak` のハンドルと、枠とその実行器のハンドル）と、calling-thread dispatcher で動く実行の
  メールボックスのハンドル（`run_on_calling_thread`）は、数に入れない
- Rust（1 件あたりの数）：`scripts/condition_one_coverage.py` が、`-C instrument-coverage` で組んだ kernel の試験
  （`kernel/tests/ownership.rs`）を、N=1000 と N=2000 で流し、複製の箇所の実行回数の差を 1000 で割る。準備と後始末は両方で
  同じ回数なので、差から消える。数えるのは (a) `ActorRef` の `Clone` での中身の複製
  （`Arc` の複製 1 回分）、(b) `Endpoint` の `Clone`
  （`Mailbox`、`Boundary` の系統、`Routed` を分ける。共有されたハンドルを書き換えるときだけ起きる）、(c) 予約の `MailboxRun` の複製、(d) `Mailbox::link` と `Mailbox::enter_slot` での `ExecutorLink` の複製（#101、#2480）、(e) 戻りの辺の `upgrade`（`Mailbox::executor` の 1 か所）である。ロックの取得（`LockCell::with`）の回数は報告だけで、判定には使わない。CI の
  `condition-one-coverage` のジョブで流し、期待する数は上の表である。呼び出しの中で作って捨てる複製も数に入る
- Rust（残る参照）：同じ試験が、送ったあと・受信の中・idle になったあとに `strong_count` を読み、待ち行列の封筒が宛先を
  持たないこと、実行が持つメールボックスの参照が 1 つであること、漏れた複製が無いことを確かめる
- Quint：`crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt` が、経路（予約に勝たない、勝つ、プールで勝つ、断られる）ごとの手順と
  上の表の上限を、送り手のあるメッセージと無いメッセージについて持つ。`withinTheTable` は区間の複製と原子操作が表を超えないこと、`releasedAtTheEnd` は区間の終わりに
  複製が残らないことである。`scripts/quint_condition_one_mutants.py` が、一時の複製を足す、宛先を残す、戻りの辺を 2 回
  たどる、プールで戻りの辺をたどる、送り手が無いのに dead letters を持つ、の 5 つの変異に反例が出ることを確かめる（CI の quint の specs）。モデルが確かめるのは表の上限であり、コードとの
  対応は上の Rust の数が受け持つ
- 試験の行は、S1 の形（外から N 件まとめて送って `run_until_idle`）、S3 の形（自分へ送るアクターを `run_one` で回す）、
  testkit の形（外から 1 件送るたびに `run_one`）、S4 の形（2 つのアクターの往復）、プールの形（外から 1 件送るたびに切符を
  1 枚動かす）、プールへまとめて送る形（外から N 件送ってから、すべての切符を動かす）、断られる形（止めたアクターへ N 件）と、
  既定の dead letter listener へ断られる形である。S1、testkit、断られる形は、送り手なしでも流す

I1 は、段 3 では 1 スレッドと大きなロックで守られ、セルを取り出せなければ panic する（今と同じ）。I16 は、セルを
取り出してから `receive` を回し、捨てるのはロックの外、で保つ。I9 は、下の P5 で確かめる。

`mailbox_scheduling.qnt` に、段 3 の遷移を足した（段 4a まで。停止が Terminate の system message になったら
`closeOutside` を消す）。

| 動作 | 実装で当たるところ | 守る不変条件 |
|:---|:---|:---|
| `closeOutside` | 実行器の同期の停止と、システムの終了（`stop_all`。catcher の無い panic のあとの終了も）。どの実行もメールボックスを持っていないとき（大きなロックと、実行中のアクターの停止を後に回すこと。11.11.5）だけ閉じ、待っている `Run` を `ManualExecutor` から取り除く。外からの操作の 1 つとして、`control` と同じ枝から選ぶ（`outside`。下の 11.11.10） | `noInvokeAfterClose`、`submittedWithWorkOrStaleRead`（I13 は変えない） |
| `yieldRun` | 11.11.2 の `Yield` | 全部（`noStrandedMessage` は、終わりの再予約で守る） |
| `failInvoke`（前からある）、`failSystem` | 11.11.2 の「失敗の扱い」。catcher が捕まえた失敗で、suspend して親の判断を待つ。system message の失敗は効果を残し、残りの列を処理し続ける | `settledMeansIdle`（親の判断が済むまでは settled でない）、`systemMessagesConserved` |
| `panicInvoke`、`panicSystem` | 11.11.2 の巻き戻り（catcher が無い、原典の fatal）。guard がセルを戻し、印を立て直し、bit を下ろして予約し直す。そのメッセージは失われ（`lostToFatal`、`sysLostToFatal`）、システムは終了を負う（`fatal`） | `scheduledMatchesTheRun`、`noHiddenSystemMessage`、`noStrandedMessage`、`messagesConserved`、`systemMessagesConserved`、`lossOnlyWhenFatal` |

I14（`settledMeansIdle`）は、例外なしに戻した。前の版は、catcher の無い panic で失われた system message があるときも
suspend を許していた（幽霊の変数 `panickedSystemMessages`）。この例外は、種類を問わず、減らない数で、そのメールボックスの
残りの生涯の suspend を免除していた。Resume を失って永久に suspend のまま、Terminate を失って止まらない、が I14 と I12 を
通ってしまう（再レビューの高 1）。直した形は、原典の 2 つの場合に分ける。

- catcher があるとき（NonFatal）：失敗は `failInvoke` と `failSystem` で、どちらも suspend して親の判断を待つ（`pendingDecision`）。
  判断が済むまでは settled でないので、例外は要らない。system message の効果は失われない
- catcher が無いとき（fatal）：原典はシステムを終えるだけで、回復を約束しない。仕様は、失われたメッセージを処理済みに
  数えず（`lostToFatal`、`sysLostToFatal`。I8 と I12 は、この数を足して保存を見る）、`fatal` を立てる。`settled` は
  「fatal のあとの終了が済んでいる（閉じている）」ことを含むので、fatal のあと閉じるまでは、I14 は何も主張しない。
  原典が約束する「システムが終わる」は、`closeOutside` がメールボックスを閉じることで表す。`lossOnlyWhenFatal` は、
  fatal のほかにメッセージを失う遷移が無いことを見る

仕様には実行器の呼び出しの境界が無い。そのため、`panicInvoke` か `panicSystem` のあとで予約し直されたメールボックスを、
別の作業者が `closeOutside` より先に取って、残りを処理する trace が許される。実装では、次の呼び出しが何よりも先に
システムを終えるので、このメールボックスはもう回らない（11.11.2 の巻き戻りの 3）。不変条件は保たれる（settled は閉じる
まで成り立たず、喪失は数えられている）ので、仕様の健全さの問題ではなく、文章と仕様の抽象のずれである。段 5 で仕様に
実行器の側の状態を足すときに、この境界も表せるかを検討する。

前の版で、例外なしの I14 に `quint run` が見つけた筋書き（Resume の system message が panic で失われ、suspend が残る）は、
直した形でも起きる。ただし、それは fatal のあとで、システムが終わる前の状態であり、settled ではない
（`fatalPanicOwesTheTerminationTest`）。

負の対照を 6 つ足した（`initWith(<誤り>)` から始める `run` が、毎回の `quint test` で確かめる）。

| モード | 誤り | 破れる不変条件 | 確かめる `run` |
|:---|:---|:---|:---|
| `CloseDuringRun` | 実行がセルを持っている間に、外から閉じる | `noInvokeAfterClose` | `closeDuringRunInvokesAClosedActorTest`（正しい形は `closeOutsideWaitsForTheRunTest`） |
| `KeepQueuedRun` | 外から閉じるときに、待っている `Run` を列に残す | `submittedWithWorkOrStaleRead` | `keepQueuedRunSubmitsAClosedMailboxTest`（正しい形は `closeOutsideTakesTheWaitingRunTest`） |
| `PanicKeepsScheduled` | 巻き戻りで、セルは戻すが bit を下ろさない（段 2 の guard） | `scheduledMatchesTheRun` | `panicKeepsTheBitAndStrandsTheMailboxTest`（正しい形は `panicInReceiveReschedulesTheRestTest`） |
| `PanicDropsSysFlag`（#2439 で印と一緒に外した） | system message の途中の巻き戻りで、印を立て直さない | `noHiddenSystemMessage` | `panicDropsTheFlagAndHidesASystemMessageTest`（正しい形は `panicInTheDrainRaisesTheFlagAgainTest`） |
| `PanicAsRecoverable` | catcher の無い panic のあとも、システムが何も無かったように続く（前の版の設計。終了を負わない） | `settledMeansIdle`、`lossOnlyWhenFatal` | `panicAsRecoverableLosesAResumeTest`（正しい形は `fatalPanicOwesTheTerminationTest`） |
| `SilentSystemFailure` | catcher が捕まえた system message の失敗で、その 1 件を効果なしに捨て、suspend も親への通知もしない | `settledMeansIdle` | `silentSystemFailureLeavesTheActorSuspendedTest`（正しい形は `failedSystemMessageAsksTheParentTest`） |

正しい形の `run` は、段 3 で `yieldedRunReschedulesTheRestTest`、`fatalPanicOwesTheTerminationTest`、
`failedSystemMessageAsksTheParentTest` を含めて 7 本足し、`run` は 38 本になった。検査の結果は 11.11.10 にある。

#### 11.11.8 テスト

| 種類 | 中身 |
|:---|:---|
| #251 の一覧の段 3 の 2 行 | `stopping_a_parent_stops_its_child_first_and_tells_the_child_watcher` と `stopping_a_function_ref_stops_its_child_first_and_tells_both_watchers`。今は「子が先に止まった」を、2 人の watcher に `Terminated` が届く順で確かめている。2 人は別の受け手なので、原典はこの順を約束しない。代わりに、子の `post_stop` で印を記録し、その印が、親（または function ref）の watcher に `Terminated` が届くより前にあることを確かめる。親の停止は子の ChildTerminated を待ってから進み、親の `Terminated` はそのあとで送られる（T1〜T4）ので、この順は原典が約束する因果の順である。両方の watcher に 1 回ずつ届くことと `existence_confirmed` は今のまま確かめる（弱めない）。実装より前の、テストだけのコミットにする |
| 段 2 の単体テスト | `MailboxCell` の `Env` と `Next`、`run` の引数の変更に合わせて、形だけ書き換える（`type Env = ()`、`Continue` を返す、`run(&mut (), None)`）。確かめる性質と assert は変えない。実装と別のコミットにする。巻き戻りのテスト（`mailbox_run_test.rs` のセルが戻ること）には、bit が下りて再予約されることと、印の立て直しの assert を足す |
| 新しい単体テスト | 条件 1 の数え上げ（11.11.7 の表の行ごと。断られる形の 5 も確かめて報告する）、条件 4 の (a)(b)、`await_envelope` が合図で返ることと、別の仕事の合図では期限まで待ち直すこと、`run_one` が system message だけの実行で `false` を返さないこと、閉じたメールボックスの `Run` がセルを取らないこと、停止で待っている `Run` が消えること、巻き戻りの bit と印 |
| `Yield` と `after_run` の時点（11.11.2 の表の行ごと） | (1) 失敗：失敗した次のメッセージを、再起動の前に処理しない。失敗のあとメールボックスが suspend され、再起動のあとの Resume で残りが処理される。(2) `Kill`：同じ実行で後ろのメッセージを処理しない。既定の decider では後ろのメッセージが dead letters へ行き、`receive` は呼ばれない。(3) `PoisonPill`：後ろのメッセージが dead letters へ行く。(4) 失敗と `stop_and_reply` の重なり：停止が勝ち、再起動しない。`post_stop` の `sender()` が失敗したメッセージの送り手である。(5) 境界の仕事：throughput 5 で宛先に 5 件あり、1 件目がほかのアクターを `context.stop` で止めると、2 件目を処理するときには相手が止まっている（`is_actor_terminated`）。(6) 何も残らないメッセージでは、throughput の件数まで 1 回の実行で続ける（`Yield` しない） |
| catcher の無い panic（11.11.2 の巻き戻り） | (1) `receive` の panic が `run_until_idle` の呼び出し元へ出る。(2) 出たあと、次の `run_until_idle` は何も配らず、システムが終わっている（`is_terminated`）。(3) 終えたあと、条件 4 の `upgrade` が失敗する。(4) 生成の `pre_start` の panic（実行の外の呼び出し）でも同じになる。(5) 巻き戻りの最中に利用者の型の `Drop` が走らない（`Drop` で数える振る舞い） |
| セルを取り出せない停止（11.11.5） | `receive` の中から自分と、ほかのアクターを止めると、どちらも `run` が返ったあとに止まる。`stop_with_sender` が実行中のアクターに届く経路が無いことは、`try_take_cell` が `None` なら panic する口で守り、その panic を起こすテストは置かない（起こせる経路が無いため） |
| PBT（P5） | 1〜6 のアクターと、外からの送信、`receive` の中からの送信（転送）、`run_one` と `run_until_idle` の混ぜ方を、長さ 0〜8 の列は網羅し、長いものは seed を記録した乱数で作る（段 2 の P1 と同じ作り。依存は足さない）。性質：送り手と宛先の組ごとに、届く順が送った順と同じ（I9）。送ったものは、どれも 1 回だけ届くか dead letters へ行く（I8）。除外なし |
| 既存のテスト | すべて通す。順の違いで一覧に無いものが落ちたら、11.11.1 のとおり上げる |

#### 11.11.9 壊しうる入力と影響

| 区分 | 入力 | 期待 |
|:---|:---|:---|
| 並行 | 別のスレッドからの `tell`（手で回すアクターへ）と、テストのスレッドの待ち | メールボックスに積まれ、合図で待ちが起きる。`ManualExecutor` の列はロックで守る |
| 生成 | `pre_start` の中で自分や子へ送る | メールボックスに積まれ、予約される。実行は外側の配送が終わってから（今と同じく、セルは生成が終わるまでメールボックスに入れない。入れる前の `Run` は回らない：1 スレッドで、`run_one` の外にいるため） |
| 停止 | 止まったアクターへの送信、止まる途中（`post_stop` の中）の送信、待っている `Run` があるときの停止 | 断られたものは実行器へ回って dead letters。止まる途中のものは `close` で dead letters。`Run` は列から消える |
| 再起動 | キューに残ったメッセージがあるときの再起動 | 同じメールボックスとハンドルで、新しいインスタンスが残りを処理する（今と同じ） |
| stash | `unstash_all` で先頭へ戻す、bounded の容量の計算 | `enqueue_first` で先頭へ。容量の計算は `number_of_messages`（今の `count_addressed_to`） |
| 終了 | 実行待ちがあるまま終える、終えたあとにハンドルへ送る | 列は空になる。閉じたメールボックスに断られ、システムが無ければ捨てる（今の、閉じた境界が捨てるのと同じ） |
| panic | catcher の無い `receive` の panic（原典の fatal） | 11.11.2 の巻き戻り。メールボックスは予約し直され、panic は呼び出し元へ出て、次の呼び出しでシステムが終わる |
| 失敗 | catcher がある `receive` の失敗、`Kill`、毎回失敗するアクター | 11.11.2 の「失敗の扱い」。suspend して `Yield`、`run` が返ったあとに親の判断、開いていれば Resume。1 回の実行で失敗するのは 1 件だけ |
| 規模 | 1 万のアクター（S7） | 線形の検索が無くなる |
| ほかのシステム | ほかのシステムのアクターへの `tell` | そのシステムのメールボックスと `ManualExecutor` に直接積む（今は境界を通る） |

公開 API への影響：`Mailbox` などの `pub(crate)` 化（11.11.4。外の利用者はいない）。`ShardBoundary` と `MessageQueue` に
既定つきのメソッドを 1 つずつ足す（実装している側は書き換えなしで通る）。`WakeSignal` を公開の port にする。
`ActorRef` と `Envelope` は中のフィールドだけが変わる。`run_one` の rustdoc を書き直す。catcher の無いシステムで
panic が外へ出たあとは、次の呼び出しでシステムが終わる（11.11.2。今は使い続けられる。そう使うテストは無い）。
上流と保存済みのデータへの影響は無い。

速さ：§7.5 の S1〜S7 を測る。段 1 の計測（`tests/actor_system_send_stage1_bench.rs` と `scripts/stage1-bench.sh`）に
S5〜S7 を足し、§7.5 の交互の手順で、A＝段に入る直前の main、A0＝`7ecb3f5` と比べて報告する。止める基準ではない。

#### 11.11.10 動かしたコマンドと結果（設計の時点、2026-11-26）

直す前の版（`0be3b17`）の記録である。直したあとの記録は、この表の下にある。

| 検査 | 結果 |
|:---|:---|
| `scripts/quint-check-specs.sh`（CI と同じ。typecheck、`run` 34 本、`quint run` 20 手・1 万本） | すべて通った |
| `quint run --invariant=invariant`（正しい形、rust の backend、25 手・5 万本、3 回） | 3 回とも違反なし（trace の長さの最大は 26） |
| `quint run --backend=typescript --invariant=invariant --max-steps=60 --max-samples=20000` | 違反なし（最大 61 手。seed `0x1d835d64a7e5db`）。10 万本では、typescript の backend が trace の統計を出すところで落ちた（`getTraceStatistics` の `Math.max`）。数が多すぎることによる道具の側の落ち方で、仕様の違反ではない |
| 足した 4 つの誤りのモードから始める `quint run`（20 手・1 万本） | 4 つとも違反を見つけた |
| 前からある 7 つの誤りのモード（同じ条件） | `CheckThenAct`、`ExternalSuspend`、`LateEnqueue`、`DropSystemOnClose`、`MessagesBeforeSystem`、`ClearFlagAfterDrain` は見つけた。`LostWakeup` と `PartialDrain` は、20 手・1 万本では見つからなくなり、30 手・5 万本では見つけた（main の仕様では、20 手・1 万本で `LostWakeup` は 3 回中 2 回、`PartialDrain` は 3 回とも見つけた）。足した遷移、とくに `closeOutside` が早い手で閉じて trace を終わらせるため、探索が薄まった。CI の乱数の探索は正しい形だけを見るので、CI の強さは変わらない。誤りのモードは、毎回の `quint test` の `run` が決まった筋書きで確かめる |
| 最初の版（例外なしの I14） | `quint run` が違反を見つけた（Resume の system message が panic で失われ、suspend が残る）。このときは I14 に例外を足して直したが、その直し方はレビューの高 1 で取り下げた（11.11.7、11.11.11） |

設計の独立レビュー（11.11.11）を受けて直したあと（2026-11-27、quint 0.32.0）：

| 検査 | 結果 |
|:---|:---|
| `scripts/quint-check-specs.sh`（CI と同じ。typecheck、`run` 38 本、`quint run` 20 手・1 万本） | exit 0。`mailbox_scheduling.qnt` は 38 passing、`quint run` は違反なし |
| `quint run --invariant=invariant`（正しい形、rust の backend、20 手・1 万本、3 回） | 3 回とも違反なし。trace の長さの平均は 13.2〜13.4（main `7eb9d30` の仕様は 20.8、直す前の版は 9.8） |
| `quint run --invariant=invariant`（正しい形、rust の backend、25 手・5 万本、3 回） | 3 回とも違反なし（trace の長さの最大は 26、平均は 14.7〜15.0） |
| `quint run --backend=typescript --invariant=invariant --max-steps=60 --max-samples=20000` | 違反なし（trace の長さの最大は 61、平均は 20.5。seed `0x5d643e5349a4f`） |
| 14 の誤りのモードから始める `quint run`（20 手・1 万本、モードごとに 3 回） | 12 のモードは 3 回とも違反を見つけた（`PartialDrain` を含む）。`LostWakeup` と `SilentSystemFailure` は、20 手・1 万本では種に左右され、見つからない回がある（設計の再レビューの実測で、`LostWakeup` は 3 回中 2 回、`SilentSystemFailure` は最初の 3 回で 0 回、追加の 5 回で 2 回）。30 手・5 万本では、どちらも 3 回とも見つけた。CI が毎回確かめるのは、決まった筋書きの `quint test` の `run`（`silentSystemFailureLeavesTheActorSuspendedTest` など）で、乱数の探索ではない（§5.3） |

直す前の版で探索が薄まったのは、`closeOutside` が `step` の独立の枝で、開いていて実行の無い状態では毎手有効だった
ためである。多くの trace が早い手で閉じて終わり、平均の長さが main の半分（9.8）になった。停止を外からの操作の 1 つに
まとめ（`outside`。`control` の 3 種類の system message と同じ枝から 4 分の 1 で選ぶ）、平均を 13.3 に戻した。main の
20.8 に届かないのは、閉じたあとに送り手と操作の予算が尽きると trace が終わるためで、閉じる経路が段 3 で増えた分だけ
短い。正しい形の探索の深さは、そのぶん浅い状態に寄っている。25 手・5 万本と 60 手の typescript の探索で、深い状態も
確かめた。

#### 11.11.11 設計の独立レビューの指摘の処理（2026-11-26 のレビュー、`0be3b17` に対して）

レビューの判定は「要修正」で、全体の形（アクターごとのメールボックス、`ManualExecutor`、`ActorEntry`、`pub(crate)`、
停止時の解放）は妥当とされた。指摘ごとの処理は次のとおりである。

| 指摘 | 判断 | 処理 |
|:---|:---|:---|
| 高 1：I14 の例外が広すぎる。panic で失われた system message の効果を仕様が数えず、Resume や Terminate の喪失が I14 と I12 を通る | 直す | 原典の 2 つの場合に分けた（11.11.2、11.11.7）。catcher があるとき（NonFatal）は、`receive` も system message も 1 件ごとに包み、失敗したら suspend して親の判断を待つ。system message の効果は残す（Quint の `failInvoke`、`failSystem`）。catcher が無いとき（fatal）は、原典の handler と同じくシステムを終える。I14 から例外と `panickedSystemMessages` を除き、「何も進行中でない」に fatal のあとの終了を含めた。失われたものは `lostToFatal`、`sysLostToFatal` に数え、処理済みに数えない（`lossOnlyWhenFatal`）。負の対照 `PanicAsRecoverable`（前の版の設計）と `SilentSystemFailure` を足した。レビューの直し方のうち、(b) を catcher がある場合に採り、catcher が無い場合は (c) に近い形を採った。(c) と違ってメールボックスでなくシステムを終えるのは、原典がシステムの単位で終えるからと、閉じるときに dead letters へ流す実行器を、巻き戻りの最中には安全に呼べないからである。(a)（幽霊の変数を Resume の数に絞る）は、喪失を許したまま数を限るだけで、原典が NonFatal の失敗で効果を失わないことに届かないので採らない |
| 高 2：guard の予約し直しが原典と違う。実行中の枠が残って `finish_boundary` が止まる、panic の繰り返しで `run_until_idle` が返らない | 直す | (i) 実行器を借りる口を closure の形にまとめ、巻き戻ったら実行中の枠と `boundary_active` を空に戻し、次の呼び出しでシステムを終える（11.11.2 の巻き戻りの 2、3）。予約し直したメールボックスは、もう回らない。(ii) catcher がある失敗は suspend し、親の判断のあとに Resume を送る（11.11.2 の「失敗の扱い」）。(iii) catcher がある場合、1 回の実行で失敗するのは 1 件だけで、そのあとは親の判断と `RestartLimit` が終わらせる。catcher が無い場合、panic は 1 回で呼び出し元へ出て、システムが終わる。「今と同じく保証しない」の文は消した。前の版が「使い続けない」案を退けた理由（段 5 のプール）も、原典に無い保証なので取り下げた |
| 高 3：`AfterRun` が未定義。失敗と遅らせた停止の優先、Kill と PoisonPill の時点、`finish_boundary` を `Continue` のメッセージで先送りする順序 | 直す | `AfterRun` の型（`Failed`、`Kill`、`Stop`）、運ぶ情報（失敗の原因、元の送り手）、優先の表（今の `deliver` の分岐をそのまま移した）、`Yield` を返す条件（境界の仕事の 3 つの表が空でないこと。今の `finish_boundary` が何もしない場合とちょうど同じ）、`run` が返ったあとの順を 11.11.2 に書いた。`after_run` が `Option` 1 つで足りる理由も書いた。11.11.8 に、表の行ごとの時点のテスト（Kill、PoisonPill、重なり、境界の仕事、`Continue` の続行）を足した。Quint には足さない（仕様は 1 つのメールボックスの予定を表し、実行器の表を持たない。`yieldRun` は、待っている system message を処理し切ってから終わる形のまま） |
| 中 1：条件 1 の数え方を断りなく変えた。断られる経路では 5、`run_one` では 4 が常時、数え方が未定 | 直す（一部は採らない） | §3.4 の「計 3 つ」の数え方に戻し、Arc の複製と原子操作を分けた経路ごとの表を書いた（11.11.7）。判定：届く経路は満たす（複製は最悪 3、原子操作は最悪 4）。断られる経路は満たさない（複製 4、原子操作 5）。数と理由と、段 3 で採らない直し方 2 つを、運用担当からレビュー担当経由でオーナーへ報告する。数え方（複製の場所を限り、`thread_local!` で 4 種類を別々に数える。`strong_count` は補助）と、表の行ごとのテストを書いた。メールボックスの宛先の `tell` が `Envelope::new` を通らないことを 11.11.1 に明記した。「`run_one` では 4 が常時」は採らない：実行の終わりの予約し直しは `RunOutcome::Again` で `MailboxRun` を動かすので複製せず、数を決めるのは送り手が予約に勝つかどうかである（自分へ送る S3 は 2、外から 1 件ずつ送る testkit の形は 4） |
| 中 2：負の対照の乱数探索が薄まり、§5.3 の記録が成り立たない | 直す | §5.3 を現行に合わせ、誤りのモードの乱数探索は CI の対象外の手作業であることと、その流し方を書いた。加えて、薄まりの原因（`closeOutside` が独立の枝で毎手有効）を仕様の側で直した。20 手・1 万本では 12 のモードが 3 回とも違反を見つけ、`LostWakeup` と `SilentSystemFailure` は種に左右される（30 手・5 万本では 3 回とも見つける。11.11.10。設計の再レビューの中 1 で、前の版の「14 のモードのすべてが 3 回とも」を実測どおりに直した）。正しい形の trace の長さの変化と、深さが浅い状態に寄っていることを 11.11.10 に書いた |
| 中 3：停止でセルを取り出せない場合（実行中のアクターへの停止） | 直す | 11.11.5 に書いた。実行中に頼まれた停止は `pending_stops` か `after_run` の `Stop` に回り、`run` が返ったあとに行う。`stop_with_sender` が `None` を受けるのは決まりが破れたときだけで、I1 と同じく panic する |
| 低：`ManualExecutor` の型引数の置き場所が 11.11.1 と 11.11.4 で合わない | 直す | `ManualExecutor<C>` と `ManualTask<C>` に揃えた。段 3 で作るのは `ManualExecutor<ActorCell>` だけ |
| 低：`ActorEntry` の `mailbox` の行のコメントの誤り | 直す | 「メールボックス。セルはその中にある」に直した |
| 低：`await_envelope` が、別の仕事の合図のあとに待ち直すか | 直す | 期限まで待ち直す形に決めた（11.11.6）。テストも足した（11.11.8） |

#### 11.11.12 設計の再レビューの指摘の処理（2026-11-27 のレビュー、`7c39c48` に対して）

判定は「承認」で、残りは中 1 件と低 2 件だった。どれも設計の形は変えない。

| 指摘 | 判断 | 処理 |
|:---|:---|:---|
| 中 1：11.11.10 の「14 のモードのすべてが 20 手・1 万本で 3 回とも違反を見つけた」は再現しない | 直す | 11.11.10 と 11.11.11 の中 2 の行を実測どおりに直した。`LostWakeup` と `SilentSystemFailure` は 20 手・1 万本では種に左右され、30 手・5 万本では 3 回とも見つける。CI の安全は決まった筋書きの `quint test` が担う |
| 低 1：fatal のあとの終了が次の呼び出しまで遅れる | 記録する | 11.11.2 の巻き戻りの 3 に、遅れる理由と、段 5 の設計でこの終了を担うスレッドと呼び出しを明記することを書いた |
| 低 2：仕様に呼び出しの境界が無く、fatal のあと予約し直されたメールボックスが閉じる前に取られうる | 記録する | 11.11.7 に、文章と仕様の抽象のずれとして書いた。段 5 で実行器の側の状態を足すときに検討する |

#### 11.11.13 段 3 の実装で決めたこと

実装（[PR #284](https://github.com/fraktor-io/fraktor-rs/pull/284)）で、11.11 に書いていなかった形を、次のとおり決めた。承認済みの不変条件の意味は変えていない。

| 項目 | 決めた形 | 理由 |
|:---|:---|:---|
| 選択（`ActorSelection`）の宛先の解決 | 生きているアクターのパスは、`tell` を呼んだ送り手のスレッドで引き、そのアクターのメールボックスへ直接積む。引くのは、実行器の外の、自分のロックを持つ表（`LiveActors`。パスからハンドル）である。それ以外のパス（function ref、ガーディアン、誰もいないパス）は今と同じく境界を通り、実行器が配るときに解決する。送ったときにアクターがいなかったパスは、あとでそのパスにアクターができても届けず、誰もいないパスとして dead letters へ流す（原典では、送ったときに `EmptyLocalActorRef` へ行き、dead letters になる。PR #284 の Devin の指摘） | 原典の `ActorSelection.tell` は、送り手のスレッドで `deliverSelection` を呼び、見つけたアクターへ `tell` する（`ActorSelection.scala:208-260`）。選択で送ったあとに同じ送り手が直接送ったものは、選択のメッセージを追い越さない。境界を通すと、段 3 では直接の送信がメールボックスへ先に入り、`selection_message_is_not_overtaken_by_a_later_direct_send` が落ちた。11.11.2 の「`ActorSelectionMessage` は境界を通る」は、生きていないパスについてだけ残る |
| 「致命的」とする巻き戻り | 実行器を借りる口（`Executor::lend`）から巻き戻ったときのうち、実行中の枠があるとき、メールボックスの実行（`run` と、その後の仕事）の途中、境界の仕事の途中のときだけ、致命的とする | 実行器が自分で投げる拒否（終了したシステムでの生成、止まった親への子の生成など。原典が呼び出し元へ投げる例外に当たる）は、状態を変える前に起きる。これを致命的とすると、拒否のあとも使い続ける既存のテスト（`a_weak_unnamed_child_of_a_stopped_parent_is_refused`、catcher つき）が落ちる。11.11.2 の巻き戻りの 2 の「印が立たないままロックを外すとき」を、この 3 つの場合に絞った |
| 境界から来た、生きているアクター宛ての封筒 | アクターのメールボックスへ積み、予約に勝てば、同じ手でそのメールボックスを回す | 境界が実行器の外でアクター宛ての封筒を作る形（テストが自作する境界）では、今は同じ手で配っていた。積むだけにすると、次の `poll` までに配られず、境界が同じ封筒を作り続ける（`run_until_idle_delivers_from_the_boundary_while_the_queue_keeps_filling`）。満杯で断られたら dead letters へ流す（段 3 のアクターのキューは上限なし） |
| `PoisonPill` の停止 | `after_run` の `PoisonPill` から、今と同じく `stop_at_boundary` で止める（`stop_and_reply` の停止は今と同じく `stop_with_sender`） | 停止の途中で走る子の終了のフックが同じアクターの停止を頼んでも、境界の仕事の印が、最初の停止が終わるまでそれを待たせる。`stop_with_sender` を直に呼ぶと停止が入れ子になり、終了のコールバックが 2 回走った（PR #284 の Devin の指摘） |
| 「致命的」とする範囲の、境界から来た封筒 | 実行待ちの列の仕事は、`Run` も封筒も、回している間を「実行の途中」とする | 封筒の配送の中で function ref の handler が panic しても、`receive` の panic と同じく致命的にする（11.11.2 は function ref の handler の panic も挙げている。PR #284 の Devin の指摘） |
| `after_run` の置き場所 | `ActorEntry` ではなく、実行器の欄 1 つ（アクターの鍵と `AfterRun`） | 1 回の実行に高々 1 つで、`run` が返った直後に取り出す（11.11.2）。アクターごとの事実ではなく、実行ごとの事実である |
| セルの入れ物 | メールボックスの枠は `Option<Box<C>>` | 値で出し入れすると、実行のたびにセル全体を 2 回写す。S3 の計測で、この写しがいちばん大きな割合だった（240 ns から 174 ns） |
| `SystemMessage` の公開 | `pub` のまま（11.11.4 では `pub(crate)`） | 段 3 で送るのは `Resume` だけで、`pub(crate)` にすると、ほかの種類が使われないという dead_code の警告になる（抑制は人間が決める）。段 4 で送るようになったら `pub(crate)` にする |
| system message を catcher で包むこと（11.11.2） | 段 3 では包まない | 段 3 で送る system message は `Resume` だけで、利用者のコードを走らせない。利用者のコードを走らせる system message（`Create`、`Terminate` など）を段 4 で足すときに包む |
| 段 2 の `Mailbox::new`、`Mailbox::sharing` と、テストだけが読む口 | `cfg(test)` にした | `Mailbox` を `pub(crate)` にしたので、使う所が単体テストだけの関数は dead_code になる。製品の動きは変わらない |
| `CondvarSignal` | 印を原子変数に持ち、待っている者がいるときだけロックを取って起こす | 実行器は、実行待ちの列が空でなくなるたびに鳴らす（11.11.6）。待つ者がいないときに毎回ロックを取ると、S3 と S4 で 1 件ごとに効く |
| function ref への到着の合図 | 実行器が数（`ArrivalNotice`）を持ち、function ref の境界は handler を回したあとに数を足して鳴らす。`await_envelope` は、呼んだときより数が増えていれば仕事が来たとみなす | test actor への到着は、境界にも実行待ちにも残らない。数が無いと、11.11.6 の「別の仕事の合図では待ち直す」と見分けられず、到着のたびに期限まで待つ |
| 巻き戻りのテスト（11.11.8 の段 2 の単体テストの行） | 既存のテストに assert を足さず、`mailbox_unwind_test.rs` に新しいテストとして書いた | 既存のテストは書き換えない。確かめる中身（bit が下りて再予約される、印が立て直される）は同じ |
| 境界に封筒を置く手段に、セルのアクター宛ての `tell` を使っていたテスト 7 件 | red の工程の別コミットで、置く手段だけを、メールボックスを持たないハンドル（`resolve_actor_ref` で得る、誰もいないパスのハンドル。原典の `EmptyLocalActorRef` に当たる）からの `tell` に替えた。assert は変えない（運用判断、2026-11-27） | 段 3 では、セルのアクター宛ての `tell` は境界を通らない（11.11.1）。3 件は落ち、4 件は境界を一度も通らずに通っていた。`actor_system_scala213_plus_spec.rs` の `has_pending` の確かめは fraktor が足したもので、原典の `Scala's Using automatically terminates ActorSystem` は `whenTerminated.isCompleted` だけを確かめる |

#### 11.11.14 段 3 の実装の測り（2026-11-27）

§7.5 の手順（`scripts/stage1-bench.sh`、A＝段に入る直前の main `b591452`、B＝`37d350c`、A0＝`7ecb3f5`）。02:01 JST から、1 分の load average は 26〜32（機械はほかの bot と共有）。4 組とも対照の検査を通った。止める基準ではない。

| 場面 | B/A | B/A0 | A/A の組の比 | 何が効いているか |
|:---|:---|:---|:---|:---|
| S1 | 0.942 | 0.919 | 1.006, 1.003, 1.124 | 揺れの中 |
| S2 | 0.892 | 0.957 | 0.984, 1.008, 1.010 | 自分への送信が共有の列でなくメールボックスに入り、throughput 5 で回る |
| S3 | 1.341 | 1.409 | 0.995, 1.050, 0.949 | 1 件ごとにカーネルのロックの区間が 9 回（実行待ちの列の出し入れ、セルの出し入れ、キューの出し入れ、門、予約の 2 回の読み）。今の経路は 0 回 |
| S4 | 1.528 | 1.509 | 1.009, 1.013, 1.051 | S3 と同じで、1 件ごとに 11 回。相手が毎回 idle なので、予約に勝って実行待ちの列に積む |
| S5 | 0.268 | 0.325 | 1.001, 1.017, 1.070 | 宛先の線形の検索が無くなった |
| S6 | 0.033 | 0.044 | 1.006, 1.022, 0.990 | 同上 |
| S7 | 0.003 | 0.004 | 1.013, 0.997, 1.032 | 同上（約 53 µs から約 160 ns） |

ロックの回数は、条件 1 の数え上げのテストが数えた値（`LockCell::with`）である。計測の途中で、実行のたびにセル全体を値で 2 回写していたのを箱に入れて直した（S3 で 240 ns から 174 ns。11.11.13）。

testkit の待ち（`crates/actor-testkit/bundle/tests/wait_latency_bench.rs`、別のスレッドからの送信から `expect_msg` が返るまで、200 回）：test actor へ直接は中央値 10 µs、p99 59 µs、最大 0.15 ms。アクターを経て test actor へは中央値 14 µs、p99 0.22 ms、最大 0.39 ms。`POLL_INTERVAL`（10 ms）の眠りには落ちていない。

### 11.12 段 4a で決めること（[Issue #253](https://github.com/fraktor-io/fraktor-rs/issues/253)）

段 4a の設計の差分である。実装の前に、実装と別の系統の設計の独立レビューを通す（§6 の冒頭）。扱うのは、§6 の段 4a の行
（Create、Terminate、子の名前、T1〜T5、閉じるときの dead letters）、§11.6 の L3、§11.11.13 で段 4 に回した「利用者のコードを
走らせる system message を catcher で包む」、#251 の一覧で 4a に回した回復の重なりの深さ 1 の 2 件、段 3 のレビューから回した
2 点（#253 のコメント）である。

**変えないこと**：失敗と監督の判断（`receive` の失敗、`Kill`、all-for-one、decider の panic）は、段 3 と同じく実行のあとに
実行器が行う（段 4b で `Failed` と `Recreate` の system message にする）。DeathWatch と終了の通知の表、stash、`stop_and_reply`
の返事は、実行器の表のまま（段 4c）。`MailboxCell::Env` は `Executor` のままで、`ActorContext` の `&mut Executor` も残す
（段 4 の終わりで外す）。システムの終了（`stop_all`、T6〜T8）は今のまま（段 6）。dispatcher は手で回す 1 スレッドのものだけ
（複数スレッドは段 5）。

#### 11.12.1 形の全体

| 項目 | 今（段 3、main `74d8872`） | 段 4a |
|:---|:---|:---|
| 生成 | `spawn_at` がセルを入れ、その場で `create_initial` が `pre_start` を回す。開始の失敗の判断とやり直しも、そのループの中で同期に済む | `spawn_at` は名前を予約し（原典 `Children.makeChild` の `reserveChild` と `initChild`）、セルを入れ、`Create` を子の system message の列に積んで予約する（`Dispatch.init`、`start`）。`pre_start` は、子の実行が `Create` を処理するときに走る（`ActorCell.create`） |
| 停止 | `stop_with_sender` が、子を先に同期で止め、`post_stop`、閉じる、通知までをその場で行う。実行中のアクターへの停止は `pending_stops` に積み、`finish_boundary` が行う | どの停止も、対象のメールボックスに `Terminate` を積むだけにする（原典 `ActorCell.stop`、`Children.stop`）。`Terminate` は対象の実行が処理する（11.12.3）。function ref だけは、メールボックスが無いので実行器が止める |
| 子の名前 | 開始に成功した子だけを、開始のあとで記録する。止めると `forget_child` がその場で外す | 生成のときに予約し、親が子の `ChildTerminated` を処理したときに外す（原典 `removeChildAndGetStateChange`）。名前の無い子（`$n`）も親の表に入れる |
| 子の停止の知らせ | `run_child_terminated_hook` が親のフックを同期に回す（親が実行中なら `pending_child_terminated` に積む） | `ChildTerminated` を親のメールボックスに積む。親の実行が、名前を外し、フックを回し、待っていた続きを行う（11.12.4）。メールボックスの無い親（ガーディアン、function ref）の分は、子の実行の中で実行器がその場で行う |
| 再起動が子を待つ | `complete_child_stops_of` が、`pre_restart` で止めた子をその場で止め切る | `pre_restart` で止めた子の `ChildTerminated` を待ち、最後の 1 つを処理する実行で `post_restart` を回す（原典の `Recreation`。11.12.5） |
| `AfterRun` | `Failed`、`Kill`、`Stop`、`PoisonPill` | `Failed`、`Kill`、`StartFailed`（開始の失敗）。`Stop` と `PoisonPill` は、自分への `Terminate` になって消える |
| `Yield` を返すとき | 失敗、`Kill`、`PoisonPill`、`stop_and_reply`、境界の仕事（`pending_stops`、`pending_decider_failures`、`pending_child_terminated`） | 失敗、`Kill`、`pending_decider_failures` が空でないとき。ほかは `Continue` |
| 消すもの | — | `create_initial` のループ、`pending_stops`、`request_stop`、`drain_pending_stops`、`complete_child_stops_of`、`pending_child_terminated`、`flush_ready_child_terminated`、`stop_at_boundary`、`AfterRun::Stop`、`AfterRun::PoisonPill`。`finish_boundary` は `pending_decider_failures` だけを扱う形に縮める |
| `SystemMessage` | `pub`。11 種類 | `pub(crate)`。4a が送る 4 種類（`Create`、`Resume`、`Terminate`、`ChildTerminated`）だけを残す（11.12.9） |
| Quint | `mailbox_scheduling.qnt` | `actor_termination.qnt` を足す（11.12.11）。`mailbox_scheduling.qnt` は注釈だけを直す |

#### 11.12.2 生成（Create）

**生成の手順**（原典 `Children.makeChild`、`Dispatch.init`、`start`）：

1. 今と同じ拒否を、今と同じ順で同期に返す（名前の検査、終了したシステム、停止中の親、名前の重複、設定の検査）。原典の
   `actorOf` も、これらは呼び出し元へ同期に投げる
2. 親の表に名前を予約する（`ParentEntry.children` に名前とハンドルを入れる。名前の無い子は、生成した `$n` の名前で入れる。
   トップレベルなら `user_children` にも）。生きている親（エントリがある）かガーディアンに `ParentEntry` が無ければ、ここで
   作る（戦略は既定。親の `Create` が `register_parent_strategy` で書き換え、子の一覧は残す）。止まった親には作らない（今の
   `spawn_named_child_with_strategy` と同じく、停止中として断る）
3. メールボックスとセル（`ActorCell::pending`）を作り、エントリと `LiveActors` に入れる（今と同じ）
4. `Create` を子の system message の列に積んで予約し（`Mailbox::system_send`）、ハンドルを返す

`actor_of` は、`pre_start` を待たずに返る（原典と同じ。#251 の 13 件は、この違いに頼っていた）。

**`Create` の処理**（子の実行の中。原典 `ActorCell.create`、`FaultHandling.faultCreate`、`finishCreate`）：

| セルの状態 | すること |
|:---|:---|
| 停止中（`Terminate` を処理したあと） | 何もしない。原典は、子を待つ間に届いた `Recreate` を取っておき、閉じるときに dead letters へ流す。生成を始めない点は同じ |
| すでに作られている | 何もしない（やり直しの `Create` が 2 通並び、1 通目で作れたときの 2 通目。下の「やり直しの `Create` が 2 通並ぶとき」） |
| 開始に失敗していて、その失敗への判断がまだ（同じ実行の中で、先の `Create` がもう一度失敗した） | 何もしない。判断 1 回につき、作り直しは 1 回である（下の「やり直しの `Create` が 2 通並ぶとき」） |
| 開始に失敗していて、前の試みの子が残っている | その子のすべてに `Terminate` を送り、「子を待つ（理由：Creation）」にする（`faultCreate`）。最後の子の `ChildTerminated` を処理したときに、下の「作る」を行う |
| ほか | 作る。開始に失敗した状態からなら、まず失敗の suspend を 1 つ解く（`finishCreate` の `resumeNonRecursive`）。そのあと catcher で包んで、`Props` からインスタンスを作り、戦略を登録し、`pre_start` を回す（今の `ActorCell::create`。枠と `ActorContext` の作り方は今の `create_initial` と同じ）。失敗したら、メールボックスを suspend し（`handleInvokeFailure` の `suspendNonRecursive`）、セルに「開始に失敗した」を記録し、`after_run` が空なら `StartFailed` を記録する |

**開始の失敗の判断**（実行のあとに実行器が行う。段 4b で親の `Failed` にする）：今の `create_initial` の分岐を、ループにせずに
移す。失敗を publish し（`ActorInitializationException`）、戦略を当てる。判断を当てたら、セルの「開始に失敗した」の記録に
「判断が済んだ」を付ける（上の表と 11.12.5 が読む。原典で `Failed` が親に届いて判断されたことに当たる）。親が suspend されて
いる間は、判断を取っておく（11.12.6 の「親が suspend されている間の子の失敗」）。

| 判断 | すること |
|:---|:---|
| Restart（許された） | 子に `Create` を積む。`Resume` は送らない（suspend を解くのは、その `Create`。上の表） |
| Restart（回数を超えた）、Stop | 子に `Terminate` を積む。suspend のまま止まる（`Terminate` は system message なので処理される）。インスタンスが無いので `post_stop` は走らない |
| all-for-one | 今の `apply_all_for_one` と同じ判断。やり直すなら、失敗した子に `Create` を積み、兄弟は 11.12.5 の再起動。止めるなら、兄弟と一緒に `Terminate` |
| decider の panic | 今と同じく親の失敗にする（`fail_supervisor`）。子は suspend のまま待つ。親が再起動されれば、親の再起動の後半が子に `Create` を送る（11.12.5）。親が止まれば、子は T1 の `Terminate` で止まる |

**やり直しの `Create` が 2 通並ぶとき**：子の `Create` の送り手は 2 つある。子の開始の失敗への Restart の判断（上の表）と、
親の再起動の後半（11.12.5。「開始に失敗した」の記録があり、判断が済んだ子に送る）である。両方が同じ子に効くことがある。子 `c1` の
開始が失敗し、判断が Restart で `c1` に `Create` が積まれたあと、`c1` の実行より先に、親が自分の失敗（または兄弟の decider の
panic）で再起動され、後半が `c1` にもう 1 通 `Create` を送る筋書きである（設計の独立レビューの高 1）。`c1` の次の実行は、system
message を列の残りまで処理するので（11.12.8）、2 通を同じ実行で処理する。何もしなければ、1 通目がもう一度失敗したあと、2 通目が
判断を経ずに作り直し、2 回目の失敗の記録は `after_run` の 1 枠に入らず失われ、再起動の回数の勘定も狂い、1 回目の失敗への判断が
作り直せた子に当たる。

4a は、`Create` の処理の側で閉じる（上の表の「その失敗への判断がまだ」の行）。作り直すのは、判断が済んだ開始の失敗に対して
だけで、判断のまだの失敗に届いた `Create` は何もしない。1 通目が作れたなら、2 通目は「すでに作られている」で何もしない。
1 通目がまた失敗したなら、2 通目は何もせず、2 回目の失敗は実行のあとで判断され、その判断が次の作り直しを決める。どの送り手が
何通送っても、判断 1 回につき作り直しは 1 回で、1 つの実行で記録される開始の失敗は 1 件である（11.12.8）。Quint の
`oneRetryPerDecision` と、負の対照 `RetryUndecided`（判断のまだの失敗にも作り直す形）で確かめる。

原典との関係：原典の作り直しは、`Recreate` を受けた `faultRecreate` が、インスタンスが無ければ `faultCreate` へ落とす形で進む。
同じ重なりでは、原典の子の列にも `Recreate` が 2 通並びうる（親の Restart の判断の `Recreate` と、親の `finishRecreate` が
生き残りの子に送る `Recreate`）。`Recreate` は失敗中に取っておかれない（`StashWhenWaitingForChildren` だけで、`StashWhenFailed`
ではない）ので、原典では 2 通目も作り直す。原典が壊れないのは、失敗ごとに別の `Failed` が親に届いてそれぞれ判断されること、
親の `handleInvokeFailure` が子に `Suspend` を送って suspend の数が合うことによる。4a は失敗の記録が `after_run` の 1 枠で、
`Suspend` も送らない（11.12.9）ので、原典と同じく 2 通目で作り直すと記録が失われる。2 通目を捨てても、原典で起きることのうち
失われるものは無い。2 通目の作り直しは、原典では判断のまだの失敗を追い越す作り直しで、その失敗の `Failed` への判断が、作り直せた
子をあとから再起動するか止める。4a では、その失敗の判断のあとで作り直す。原典より順が 1 つ遅れるだけで、判断を経ない作り直しは
無くなる。

選ばなかった 2 つ（レビューの候補）：

- **親の再起動の後半が、やり直しの `Create` が積まれている子には送らない**（候補 a）：子のセルに「やり直しの `Create` が未処理」を
  持たせ、送り手どうしで調整する形である。送り手が増えるたびに（段 4b で `Recreate` を system message にするときなど）、同じ
  調整が要る。受け手の側で閉じる形なら、送り手の数に頼らない
- **`Create` が失敗した実行では、後ろの `Create` を処理せず列に残す**（候補 c）：実行が system message を列の残りまで処理する形
  （I11、`mailbox_scheduling.qnt` の `systemBeforeNormal` と、段 3 の drain）を、`Create` だけ崩す。残した `Create` は、次の判断の
  あとで、前の判断の分として処理され、判断と作り直しの対応が 1 つずれる

**判断の時点で子が止まっていたとき**：開始の失敗と `Terminate` が同じ実行の列に並ぶと（作ってすぐ止めた子の開始が失敗した
場合など）、実行が返ったときには子は閉じている。原典では、親は子の `Failed` を `DeathWatchNotification` より先に処理するので、
止まった子にも判断を当てる（`FaultHandling.handleFailure` は、子が親の表にある間は判断する）。4a もこれに合わせ、失敗を
publish して判断を当てる。Restart と Stop は止まった子には何もしない。decider の panic は親を失敗させる。判断に要る値（再起動の
回数）はセルから読めなくなるので、`StartFailed` と `Failed` の記録に、失敗した時点の回数を入れておく。

**親の戦略を読む時点**：子の開始の失敗の判断は、親の `ParentEntry` の戦略（子が受け継ぐ戦略）を読む。親の `Create` がまだなら、
既定の戦略を読んでしまう。4a の手で回す dispatcher は、実行待ちを予約の順（FIFO）に回し、親は子より先に予約される（親の
`Create` は、親が子を作れるようになる前に積まれる）。したがって、子の実行より先に親の `Create` が済む。段 4b で判断を親の実行に
移すと、この前提は要らなくなる（親の列では `Create` が先にある）。

**`Supervise` は送らない**：原典の `init` は親に `Supervise` を送るが、同期の `actorOf` では `makeChild` の `initChild` がすでに
子を登録しており、`supervise` は登録を確かめて debug のログを出すだけである（`ActorCell.supervise`。`handleSupervise` が働くのは
非同期の生成のときだけ）。fraktor には非同期の生成が無いので、送らず、`SystemMessage` からも外す。

**インスタンスの無いセルへの通常のメッセージ**：今の `ActorCell::receive` は、インスタンスが無ければ何もしない。4a では、
`Create` が通常のメッセージより先に処理され（I11）、開始に失敗したセルは suspend されたまま（上の判断の表と 11.12.6）なので、
この分岐には届かない。届かないことを Quint の `noReceiveWithoutInstance` と `failedStartStaysSuspended` で確かめる。分岐
そのものは今のまま残す。

#### 11.12.3 停止（Terminate）と T1〜T5

**停止を頼む口**：どれも、対象に `Terminate` を積むだけにする（原典は `ActorCell.stop` が `Terminate` を送る。`context.stop`
も `system.stop` も同じ）。

| 口 | 今 | 段 4a |
|:---|:---|:---|
| `ActorContext::stop`、`ActorSystem::stop`、`WeakActorSystem::stop` | `pending_stops` に積むか、`stop_at_boundary` で同期に止める | 対象に `Terminate` を積む。自分を止めるなら自分の列に積み、いまのメッセージのあとに処理される（I11） |
| `PoisonPill` | `after_run` の `PoisonPill` から `stop_at_boundary` | 自分に `Terminate` を積み、`Continue`（原典 `autoReceiveMessage` の `self.stop()`）。後ろのメッセージは、閉じるときに dead letters へ行く（今と同じ） |
| `stop_and_reply_after_termination` | 返事を記録し、成功したら `after_run` の `Stop` | 返事を記録し、自分に `Terminate` を積む。返事は T5 で送る（今と同じ）。失敗と重なったときは停止が勝ち、判断を当てない（今と同じ） |
| 判断の Stop、all-for-one の Stop、回数を超えた Restart、`Kill` の Stop | `stop_with_sender` を同期に呼ぶ | 対象に `Terminate` を積む |
| T1 の子の停止、`pre_restart` の子の停止（`stop_children`）、開始のやり直しの前の子の停止 | 同期に止める | 子に `Terminate` を積む |
| function ref | 実行器が同期に閉じ、子を止め、通知する | 実行器が今と同じく閉じる。子がいれば子に `Terminate` を送り、最後の子の `ChildTerminated` を実行器が受けたときに watcher へ通知する（T1〜T4 の順を保つ。`stopping_a_function_ref_stops_its_child_first_and_tells_both_watchers`） |

閉じたメールボックスに届いた `Terminate`（止まったアクターをもう一度止める）は、今と同じく何も起こさない（下の「閉じるときの
dead letters」。entry の消えた相手への止めを黙って捨てるのは原典と違う。差の一覧の #444 の行）。停止中のアクターに届いた
`Terminate` は、毎回、子のすべてに止めを試みる（原典 `terminate` の `children.foreach(stop)`、`dungeon/FaultHandling.scala:188`。
#348 で原典どおりにした。11.13.24 の「直したあとの形」の 5）。すでに `Termination` なら suspend は足さず（原典の `wasTerminating`、
`:198-205`）、停止の終わりは最後の子の `ChildTerminated` の 1 回だけである。したがって、停止は 1 回しか終わらず、段 3 で直した
「終了のコールバックが 2 回走る」は起きない（`a_poison_pill_stops_an_actor_once_when_its_hook_asks_to_stop_it_again`、
`a_second_stop_of_a_stopping_actor_reaches_its_descendants_again`）。

**`Terminate` の処理**（対象の実行の中。原典 `FaultHandling.terminate`）：

1. 理由が `Termination` で子を待っている（停止中）なら、2 と 3 を毎回行い（子のすべてに止めを試みる）、4 の suspend は足さない。
   停止の終わりは、最後の子の `ChildTerminated` の 1 回だけである（原典 `terminate` の `:188`・`:198-205`。11.13.24）。ほかの理由
   （`Creation`、`Recreation`）で待っているときは、11.12.4 のとおり理由を `Termination` に替え、待つ子をすべての子に広げて、2 から
   進む（原典 `terminate` の `setChildrenTerminationReason`）
2. T1：自分が watch している相手をすべて外す（`watchers`、`watch_messages`、`pending_terminations`、`function_watching` の
   うち、自分が watcher のもの。今の `finish_termination` の先頭の 4 行を、ここへ前に出す）。原典の `unwatchWatchedActors` で、
   待つ間に届く `Terminated` が dead letters に溜まらないようにする
3. 子のすべてに `Terminate` を送る（親の表の子）。子の entry がまだあれば `Terminate` はその子のメールボックスへ行き、閉じる前に
   積まれた分は、閉じるときに抑制された dead letter（`SuppressedDeadLetter(Terminate)`）として publish される（二重停止の
   `a_second_stop_of_a_stopping_actor_reaches_its_descendants_again`）。子がすでに閉じ終えて entry が消え、`ChildTerminated` が
   まだ自分の列にある間は、`Executor::stop` が何もせずに戻り、黙って捨てる（原典は閉じたローカルの宛先にも送り、抑制された
   dead letter を出す。`dispatch/Mailboxes.scala:62-63`。差の一覧の #444 の行）
4. 子がいれば「子を待つ（理由：Termination）」にし、メールボックスを suspend する（`suspendNonRecursive`）。待つ間は通常の
   メッセージを処理しない。子がいなければ、すぐ 5 へ
5. finishTerminate（下の表）

**finishTerminate**（子のいない `Terminate` を処理した実行か、最後の子の `ChildTerminated` を処理した実行の中。原典
`FaultHandling.finishTerminate`。今の `stop_with_sender` の後半を、この順に並べ直す）：

| 順 | すること | 今の関数 |
|:---|:---|:---|
| T2 | インスタンスがあれば、`post_stop` を catcher で包んで回す（失敗は publish して続ける）。`sender()` は、失敗したメッセージの送り手（あれば）か dead letters | `run_post_stop` |
| T2 | function ref を閉じる（今と同じく `post_stop` の前と後の 2 回） | `stop_function_refs_of` |
| T3 | stash を dead letters へ流し、メールボックスを閉じて、残りの通常のメッセージを dead letters へ流す（条件 3）。`LiveActors` から外す。待っている `Run` は無い（自分の実行の中なので） | `stash_to_dead_letters`、`queued_to_dead_letters` |
| T4 | 親に `ChildTerminated` を送る（メールボックスの無い親は、その場で名前を外す。11.12.4）。そのあと watcher に `Terminated` を送る | `notify_watchers` |
| T5 | 終了の通知（`on_termination`）を回し、`stop_and_reply` の返事を送る | `finish_termination` の残り、`flush_deferred_replies` |
| — | エントリを表から外す。セルは、実行の終わりの guard が、ロックの外で捨てる（§11.6 の L3） | — |

今との順の違いは T4 である。今は watcher への通知のあとで親のフックを同期に回すが、4a は親への `ChildTerminated` を先に送る。
親が watcher でもあるときは、親の列で `ChildTerminated`（system message）が `Terminated`（通常のメッセージ）より先に処理される
（原典 finishTerminate の注釈「if a parent is also a watcher then ChildTerminated and Terminated must be processed in this
specific order」）。

**失敗したメッセージの送り手**：今は `stop_with_sender(target, sender)` が、`post_stop` に渡す送り手を引数で運ぶ。4a では停止が
`Terminate` になるので、セルが「失敗したメッセージの送り手」を持ち、`post_stop` と `pre_restart` がそれを `sender()` として読む。
原典の `currentMessage` が、失敗のあとも失敗した封筒を指したままであることに当たる（`ActorCell.invoke` は、失敗したときに
`currentMessage` を戻さない）。次のメッセージを処理するときと、再起動のあとに消す。`Terminate` には送り手を持たせない（原典の
`Terminate` も持たない）。

**§11.6 の L3**：`Terminate` を処理して閉じた実行は、セルを戻さず、`with` を出てからロックの外で捨てる。段 3 の guard
（`RunGuard`）がすでにこの形で、段 3 では届かなかった（停止は実行の外だった）。4a では、`Terminate` で閉じる実行がこの経路を
通る。単体テストで確かめる（11.12.12）。

**閉じるときの dead letters**：

| 残っていたもの | 段 4a |
|:---|:---|
| 通常のメッセージ（`PendingTermination` は `Terminated` にする） | 今と同じく dead letters へ（条件 3） |
| stash | 今と同じく、通常のメッセージより先に dead letters へ |
| system message（閉じたときに残っていたもの、閉じたあとに届いたもの） | 捨てる（下） |
| `stop_and_reply` の返事 | T5 で送る（今と同じ） |

原典は、残った system message と閉じたあとに届いた system message を dead letters のメールボックスへ回す
（`Mailbox.processAllSystemMessages`、`Mailboxes.deadLetterMailbox`）。dead letters は `Watch` に `DeathWatchNotification` を返し、
ほかは `DeadLetter` として publish する。4a で閉じたメールボックスに残りうるのは、`Terminate`（もう一度の停止）、`Resume`
（decider の panic のあとの再開。11.12.6）、`Create`（開始のやり直しが停止と重なった場合）である。`ChildTerminated` は残らない
（親は子の通知を揃えてから閉じる。Quint の `noLostChildTerminated`）。4a ではこれらを、今と同じく捨てる（段 3 の
`queued_to_dead_letters` も捨てている）。今は、止まったアクターをもう一度止めても dead letters に何も出ない。原典の
`DeadLetter(Terminate)` などは、利用者が中を見られない内部の型で、dead letters の配送は best effort である。4a で出し始めると、
dead letters を数える既存のテストの数が変わりうる。`Watch` を送るようになる段 4c で、閉じたメールボックスの system message を
dead letters の規則（`Watch` に通知を返す）へ回すときに、一緒に決める。`actor_termination.qnt` の `sysDead` と `deadLettered` は、
閉じたメールボックスへ行った数を数えるだけで、不変条件は読まない。I12 の「system message も失われない」の保存の主張は、
1 つのメールボックスについて `mailbox_scheduling.qnt` の `systemMessagesConserved` が担う。

#### 11.12.4 子の名前と ChildTerminated

**親の表**（今の `ParentEntry`。原典の `ChildrenContainer`）：

```rust
struct ParentEntry {
  parent: ActorRef,
  strategy: SupervisorStrategy,
  /// Every child, named or not, from its creation until the parent has
  /// handled its `ChildTerminated` (Pekko's ChildrenContainer).
  children: Vec<(String, ActorRef)>,
  /// What the parent waits for its children for, and the children it waits
  /// for (Pekko's TerminatingChildrenContainer).
  waiting: Option<Waiting>,
}

struct Waiting {
  to_die: Vec<ActorRef>,
  reason: WaitReason,
}

/// Pekko's ChildrenContainer.SuspendReason without UserRequest: a child that a
/// user stops leaves nothing to go on with once it has gone.
enum WaitReason {
  Creation,
  Recreation(/* what the second half of the restart needs: the failure */),
  Termination,
}
```

- 今の `stopping: bool` は、待つ理由が `Termination` であることに替える（原典の `isTerminating`）。子の生成を断る条件は今と同じ
- `Termination` は、ほかの理由で待っている間に届いても上書きし、待つ子をすべての子に広げる（原典 `setChildrenTerminationReason`）
- 子の一覧（T1 で止める子、all-for-one の兄弟、`stop_children`）は、この表から引く。今の `children_of`（セルをエントリの表から
  探す）は、実行中の子を落とすので使わない

**`ChildTerminated` の処理**（親の実行の中。原典 `FaultHandling.handleChildTerminated`）：

1. 子を親の表から外す（名前が空く）。親が user guardian なら `user_children` からも外す。外すのは、`ChildTerminated` が持つ
   `ActorRef`（id と世代）が表の登録と一致するときだけで、一致しない通知は表を変えない（原典 `handleChildTerminated` の
   `childrenRefs.getByRef`。Quint の `handleChildTerm` も世代が一致するときだけ名前を空ける）。名前だけで外すと、古い世代の
   通知が、同じ名前で作り直した子の登録を消しうる
2. 親が作られていれば、子の終了のフックを catcher で包んで回す（今の `execute_child_terminated_hook` を、実行が持つセルで回す
   形にする）。失敗と、停止中の親での子の生成の拒否は、今と同じく `IllegalStateException("handleChildTerminated failed")` を
   1 回 publish する（原典はさらに `handleInvokeFailure` で親を失敗させる。監督を system message にする段 4b で扱う）
3. 待つ理由があり、待つ子が空になったら続きを行う。`Termination` なら finishTerminate、`Creation` なら作る（11.12.2）、
   `Recreation` なら再起動の後半（11.12.5）

**メールボックスの無い親**：user guardian、system guardian、root guardian と、function ref（testkit の `child_actor_of` の親）
には、`ChildTerminated` を積む列が無い。子の finishTerminate の中で、実行器がその場で上の 1 を行う（ガーディアンにフックは無い。
function ref の親にもフックは走らない。今の `execute_child_terminated_hook` の `is_created` の検査と同じ）。function ref が自分の
停止で子を待っていれば、3 も行う（11.12.3 の function ref の行）。原典のガーディアンはアクターで、通知を自分の実行で処理するが、
fraktor のガーディアンはセルを持たないので、その場で行う。ガーディアンの下の名前は、子の終了の処理（子の finishTerminate）の
中で空くので、親の実行を待つ形より遅くはならず、原典（ガーディアンが自分の実行で通知を処理してから空く）より早く空くことがある。

> #2508 から、function ref の下には何も置けない。メールボックスの無い親はガーディアンだけである。この文書が親としての
> function ref について書いていることは、その前のコードの話である。

**`LiveActors`（選択の表）**：今と同じく、生成で入れ、閉じるときに外す。原典では、閉じた子も親が通知を処理するまで `getChild`
で見つかり、その子の閉じたメールボックスを通って dead letters になる。4a では、閉じた子のパスは解決できず、誰もいないパスとして
dead letters になる（dead letters の受け手が、子のハンドルでなく、そのパスの空のハンドルになる）。この違いは、ワイルドカードの
展開を入れる段 4c で、子の表の持ち方と一緒に見直す（11.12.9）。

#### 11.12.5 再起動が子を待つ（Recreation）

再起動そのもの（`restart_cell`）は、段 3 と同じく、実行のあとに実行器が行う（段 4b で `Recreate` の system message にする）。
4a で停止が非同期になると、`pre_restart` で止めた子は、`post_restart` の時点ではまだ止まっていない。原典は、その子の
`ChildTerminated` が揃うまで `finishRecreate` を待つ（`faultRecreate` の `setChildrenTerminationReason(Recreation(cause))`）。
4a もこの形にする。UidClash の補助のテスト（`a_restart_completes_the_stop_of_the_grandchild_before_post_restart_replaces_it`
など）が、この順に頼っている。

`restart_cell` を 2 つに分ける。

| 半分 | すること | どこで |
|:---|:---|:---|
| 前半（原典 `faultRecreate`） | stash を戻し、`pre_restart` を回す（catcher で包む。今と同じ）。`pre_restart` が止めた子（`Terminate` を送った自分の子で、まだ親の表にいるもの）を待つ子にする | 判断を当てる実行器（今と同じ） |
| 後半（原典 `finishRecreate`） | 新しいインスタンスを作り、`post_restart` を回す（今の `ActorCell::restart`）。suspend を 1 つ解く（11.12.6）。`Kill` の生き残りの子は、今と同じく同期に再起動する（段 4b で `Recreate` にする）。開始に失敗して親の再起動を待っている子（「開始に失敗した」の記録があり、判断が済んでいる子）に `Create` を送る | 待つ子がいなければ、前半に続けてその場で。いれば、最後の子の `ChildTerminated` を処理する、そのアクターの実行の中 |

後半で、作られていない子に `create_initial` を同期に回す今の形はやめ、`Create` を送る。これが回復の重なりを深さ 1 に保つ要
である（11.12.7）。まだ最初の `Create` を処理していない子には送らない（その `Create` が作る）。

**待つ間の suspend**：待つ間、そのアクターは通常のメッセージを処理してはいけない。失敗した本人は、失敗の suspend が残っている。
失敗していないのに再起動されるアクター（all-for-one の兄弟、decider の panic で失敗した親、`Kill` の生き残りの子）は、前半の
始めに実行器が suspend し、後半が解く（原典の all-for-one の `suspendFirst` と、decider の panic を `systemInvoke` で受けた親の
`handleInvokeFailure` の suspend に当たる）。実行の外で suspend の数を変えるのは、I4（数を変えるのは実行中のスレッドだけ）から
外れる。ただし 4a は手で回す 1 スレッドで、前半を回す間そのアクターの実行は無い（実行器がセルを持っている）ので、競合は
起きない。段 4b で `Recreate` を system message にするときに、実行の中へ移す。

**待つ間に届く system message**：原典は、子を待つ間に届いた `Recreate`、`Suspend`、`Resume`、`Failed` を取っておき、待ちが
終わってから処理する（`ActorCell.systemInvoke` の `StashWhenWaitingForChildren`）。4a で待つ間に届きうるのは、`Terminate`
（理由を `Termination` に上書きする。11.12.4）、`ChildTerminated`（処理する）、`Create`（停止中なら何もしない。11.12.2）である。
`Resume` は届かない（11.12.6 で、再起動の判断は `Resume` を送らず、後半が解く形にした）。取っておく仕組みは、`Suspend` などを
送るようになる段 4b で入れる。届けばどうなるかは、Quint の負の対照 `ResumeOnRestart` が示す（待つ間に通常のメッセージを
処理する）。

`complete_child_stops_of` は消える。`pending_stops` の中から子への停止だけを先に行う仕組みは、停止が `Terminate` になると要らない。

#### 11.12.6 suspend と Resume の数え方（段 3 の `resume_if_open` を改める）

段 3 は、失敗と `Kill` の判断を当てたあと、メールボックスが開いていれば必ず `Resume` を送る（`finish_run` の `resume_if_open`）。
判断の効果が同期に終わる段 3 ではこれで合っていたが、4a で停止と再起動の後半が非同期になると、次の 3 つの誤りになる。

- decider の panic で親が止まると、子の `Terminate` は親の T1 から後で届くが、`Resume` はすぐ送られる。子は止まる前に後ろの
  メッセージを処理する（原典では、子は親の判断が来るまで suspend のまま）。判断が Stop のときは、`Resume` が `Terminate` の
  後ろに並ぶので害は出ないが、数え方を 1 つにするため送らない
- 判断が Restart で、再起動が子を待つと、`Resume` が待つ間に処理され、待つ間に通常のメッセージを処理する（Quint の
  `ResumeOnRestart`）
- 開始の失敗に `Resume` を送ると、やり直しの `Create` が解く分と合わせて 2 回解くことになる。2 度目の開始の失敗のあと、
  インスタンスの無いまま suspend が 0 になり、通常のメッセージが届く（Quint の `ResumeAfterStartFailure`）

4a の決まりは、「失敗 1 回につき suspend 1 回。それを解くのは、判断の効果が終わったときの 1 回だけ」である。どこが解くかは
原典に合わせる。

| 失敗 | 判断 | 解くもの | 原典 |
|:---|:---|:---|:---|
| `receive` の失敗、`Kill` | Restart | 再起動の後半 | `finishRecreate` の `resumeNonRecursive` |
| 同上 | Stop | 解かない（suspend のまま `Terminate` を処理して閉じる） | 止まるまで suspend のまま |
| 同上 | decider の panic（親の失敗） | 親が再起動されて残ったときだけ、実行器が `Resume` を送る。親が止まるなら送らない（子は T1 で止まる） | 親の再起動で生き残りの子が `Recreate` を受けるか、親の `faultResume` の `resumeChildren` |
| 開始の失敗 | Restart | やり直しの `Create`（11.12.2） | `finishCreate` の `resumeNonRecursive` |
| 同上 | Stop | 解かない | 同上 |
| 同上 | decider の panic | 親の再起動の後半が送る `Create`（11.12.5） | 親の再起動で、作られていない子が `Recreate` を受けて `faultCreate` |
| 失敗していないのに再起動されるアクター | — | 再起動の後半（前半の始めの suspend を解く） | `suspendFirst` と `finishRecreate` |

「親が残ったか」は、decider の panic を当てた結果（親への判断が Restart だったか）で決める。`fail_supervisor`、`apply_failure`、
`handle_kill` が判断の結果を返す形に直す。

**親が suspend されている間の子の失敗**：4a では、親が suspend されたまま、複数の実行にまたがって残ることがある（自分の失敗の
判断を待つ間、開始に失敗して判断かやり直しを待つ間、子を待つ間）。その間に別の子の失敗の判断を当てると、親の戦略の decider の
panic が、子を待っている親や、インスタンスの無い親を失敗させ、進行中の再起動の中でもう一度再起動する（11.12.7 の深さ 1 が
崩れる）。decider が panic するかは回してみるまで分からないので、どの判断も取っておく。

- 子の失敗（`receive` の失敗、`Kill`、開始の失敗）の判断は、親が suspend されていないときに当てる。親が suspend されていれば、
  実行器は失敗を親の `ParentEntry` に取っておき、子は suspend のまま待つ
- 取っておいた失敗は、親の suspend が 0 に戻ったときに、届いた順に判断する。実行器は、親の実行が返ったときと、親への判断の
  効果を当てたあとに、親の suspend を見る
- 親が閉じたら、取っておいた失敗は捨てる（子は T1 で止まっている。原典でも、閉じる親が取っておいた `Failed` は判断されない）
- 取っておいた失敗を判断するのは、失敗した子が今も親の表にいる（`ActorRef` の id と世代が表の登録と一致する）ときだけである。
  表に無い子の失敗は、判断せずに捨てる（decider も呼ばない）。取っておく間に、親の再起動の `pre_restart` や開始のやり直しの
  前の停止がその子を止め、親がその `ChildTerminated` を処理して表から外していることがある。原典 `FaultHandling.handleFailure`
  （`FaultHandling.scala:305-323`）は、`getChildByRef` で子が親の知る子であり、UID が `Failed` の持つ uid と一致するときだけ
  判断し、ほかは「dropping Failed from unknown child」「dropping Failed from old child」として捨てる（`preRestart` で止めた子からの
  `Failed` を受けないための照合）。取っておいた `Failed` が戻るのは `finishRecreate` のあとで、その時点で止めた子は表に無い。
  11.12.2 の「判断の時点で子が止まっていたとき」は、`Failed` が `DeathWatchNotification` より先に処理され、子がまだ表にいる場合で、
  取り置きを経る判断には及ばない。11.12.4 の `ChildTerminated` の照合と同じ関門を、判断の側にも置く
- 原典の `Failed` が `StashWhenFailed` と `StashWhenWaitingForChildren` で、親が失敗中か子を待つ間は取っておかれることに当たる
  （`ActorCell.systemInvoke` の `shouldStash`）。段 4b で判断を親の `Failed` にすると、これは親の列の取り置きになる
- 段 3 では、判断が実行のすぐあとに同期に終わるので、親が suspend されたまま子の判断を待つ時点は無い。段 3 の振る舞いは変わらない

Quint では `decide` の前提（親が閉じているか、親の suspend が 0）で表す。設計の独立レビューの指摘ではなく、中 1 を直すときに、
直す前の仕様が decider の panic の判断だけを「親が子を待つ間は起きない」として外していた（`canRestart` の前提）のを見て足した。
実装は decider が panic するかを前もって知れないので、判断のすべてを取っておく形にした。

#### 11.12.7 回復の重なりの深さ 1（#251 の 2 件）

`executor_value_test.rs` の `repeated_child_recovery_failures_obey_parent_retry_limit` と
`repeated_child_recovery_failures_do_not_nest_parent_recovery` は、書き換えずに深さ 1 のまま通す（#253 の完了条件、オーナー決定
2026-11-26）。

**#251 の試作が深さ 2 になった理由**：親の `receive` が子を作り、子の `pre_start` が失敗し、子の戦略（親から受け継ぐ）の
decider が panic する。decider の panic は親の失敗になり、親の親（one-for-one）が親を再起動する。親の `pre_restart` は回復の
範囲（テストの `RecoveryScope`）を古い振る舞いの枠に入れ、その枠は再起動が終わるまで生きている。試作では、親の再起動の後半が、
作られていない子に `create_initial` を同期に回した。子の `pre_start` がまた失敗し、decider がまた panic し、その親の失敗が、
まだ終わっていない親の再起動の中で当てられた（`finish_boundary` が、実行中の枠が空になったその時点で走った）。親が自分の
再起動の中でもう一度再起動され、`post_restart` が数えた範囲が 2 になった。原典では、この流れの各段（子の `Create`、親への
`Failed`、親の `Recreate`、子の `Recreate` から `faultCreate`）が別々の system message で、それぞれ別の実行で進むので、入れ子に
ならない。

**4a の決まり**：生成（インスタンスを作り `pre_start` を回すこと）は、その子自身の実行が `Create` を処理するときにだけ行う。
開始のやり直しも、親の再起動の後半が作られていない子を作り直すのも、`Create` を送るだけにする（11.12.2、11.12.5）。これで、
親の再起動の中で子の `pre_start` が走ることは無くなる。子の 2 度目の失敗は、親の再起動が返り、古い振る舞いの枠が捨てられた
あとの、子の次の実行で起きる。

`run_recovery(failures = 3, max_retries = 3)`（`do_not_nest`）の流れ：

1. 親が `"go"` を処理し、子 `bob` を作る（名前を予約し、`Create` を積む）
2. `bob` の実行が `Create` を処理し、`pre_start` が失敗する。suspend して `StartFailed` を記録する
3. 実行が返り、実行器が判断する。decider が panic し、親の失敗になる。親は実行中でないので、その場で親の親の戦略が親を
   再起動する。前半で `pre_restart` が範囲を 1 にする。止めた子は無いので、その場で後半に進み、`post_restart` が深さ 1 を記録し、
   `bob`（開始に失敗し、判断が済んだ子）に `Create` を送る。再起動が返り、古い枠が捨てられて、範囲は 0 に戻る
4. `bob` の次の実行が 2 と 3 を繰り返す（2 回目、3 回目）。4 回目の開始が成功する。試行 4、再起動 3、深さ 1

`run_recovery(failures = 3, max_retries = 2)`（`obey_parent_retry_limit`）では、3 回目の再起動が回数を超え、親への判断が Stop に
なる。親に `Terminate` を積み、`bob` には `Resume` も `Create` も送らない（11.12.6）。親の実行が T1 で `healthy` と `bob` に
`Terminate` を送って待ち、両方の `ChildTerminated` のあとで閉じる。試行 3、再起動 2、深さ 1、親と子が止まり、`bob` についての
終了のフックは 1 回である（親が止まる途中でも、作られた親のフックは走る。原典 `handleChildTerminated` の `actor != null`）。

Quint では、`actor_termination.qnt` の `recoveryNotNested` と、負の対照 `CreateInsideRestart` が、この決まりを表す。各アクターは
進行中の再起動の数（`restarting`。前半の始めで増え、後半の終わりで減る）を持ち、`recoveryNotNested` は、再起動が始まる時点で
同じアクターの再起動が進行中でない（深さが 1 を超えない）ことである。`CreateInsideRestart` は、#251 の試作の遷移そのものを書く。
親の再起動の後半が、開始に失敗した子の作り直しをその場で行い、作り直しが失敗すると、親の再起動は、その子の失敗が判断される
まで進行中のまま残る（試作で、古い振る舞いの枠が生きている間に `finish_boundary` が判断したことに当たる）。その判断の decider が
panic すると、親の再起動が進行中のまま、親の再起動が始まり、深さが 2 になる。正しい形では、再起動が進行中のアクターは子を待って
suspend されており、子の失敗の判断は取っておかれる（11.12.6）ので、同じ数で深さ 1 が保たれる。

#### 11.12.8 利用者のコードを走らせる system message を catcher で包む（§11.11.13 から）

| system message | 利用者のコード | catcher があるとき（原典の NonFatal） | catcher が無いとき（原典の fatal） |
|:---|:---|:---|:---|
| `Create` | `Props` の factory、`supervisor_strategy`、`pre_start` | 失敗したら suspend し、`after_run` が空なら `StartFailed` を記録して、列の残りを処理し続ける（§11.11.2 の `failSystem` の形） | 段 3 の巻き戻り。実行の guard が後始末をし、次の呼び出しでシステムが終わる（`in_run` が立っているので致命的になる） |
| `Terminate`（finishTerminate） | `post_stop` | 今の `run_post_stop` と同じく publish し、停止を最後まで進める | 同上 |
| `ChildTerminated` | 子の終了のフック | 今と同じく `IllegalStateException("handleChildTerminated failed")` を 1 回 publish し、続きを行う | 同上 |
| `Resume` | なし | — | — |

`after_run` が空でないとき（同じ実行で、先に `receive` が失敗している）は、後の失敗を記録しない（原典の `isFailed`。
§11.11.2）。4a では、1 つの実行で記録される失敗は高々 1 件である。失敗したら suspend して通常のメッセージを取らず、`Create` が
もう一度失敗するには、間に実行のあとの判断が要る。同じ実行の列に `Create` が 2 通並んでも、判断のまだの失敗に届いた 2 通目は
何もしない（11.12.2 の「やり直しの `Create` が 2 通並ぶとき」）。

#### 11.12.9 段 3 から回した 2 点

**1. `SystemMessage` を `pub(crate)` にする**（#253 のコメントの 1）。4a が送るのは、`Create`、`Resume`、`Terminate`、
`ChildTerminated` の 4 種類である。ほかの 7 種類は、`pub(crate)` にすると、どこからも作られないという dead_code の警告になる
（抑制は人間が決める）。そこで、4a では送らない種類を enum から外し、送り始める段で足す。

| 種類 | 4a | 足す段 |
|:---|:---|:---|
| `Create`、`Terminate`、`ChildTerminated` | 送る | — |
| `Resume` | 送る（段 3 から。11.12.6） | — |
| `Suspend`、`Recreate`、`Failed` | 外す | 4b |
| `Watch`、`Unwatch`、`DeathWatchNotification` | 外す | 4c |
| `Supervise` | 外す | 足さない（11.12.2。非同期の生成が無い） |

段 2 と段 3 の単体テストは、`Suspend` を 6 か所で使っている（`mailbox_run_test.rs` の `Recorder` と `Fragile` の枝と 2 つの
テスト、`mailbox_test.rs` の 1 つのテストの 2 か所）。これは、実装と別の、テストだけのコミットで形を直す（§11.11.8 の「段 2 の単体テスト」の
行と同じ扱い）。

| テスト | 今 | 直す形 | 確かめる性質 |
|:---|:---|:---|:---|
| `a_suspended_mailbox_handles_only_system_messages_until_resumed` | `Suspend` の system message で suspend する | 1 件目の通常のメッセージの処理の中で suspend する（`Recorder` の `on_message`。I4 のとおり、数を変えるのは実行の中） | suspend されたメールボックスは、`Resume` まで system message だけを処理する（変えない）。記録の文字列は `"suspend"` から `"m0"` に変わる |
| `a_panic_among_system_messages_raises_the_flag_again` と `Fragile` | `Suspend` で panic し、`Resume` が残る | `Create` で panic し、`Resume` が残る | 巻き戻りで印が立て直される（変えない） |
| `closing_a_mailbox_with_its_own_queue_hands_back_what_it_held` | `Suspend` と `Create` を積んで閉じる | `Resume` と `Create` を積んで閉じる | 閉じると、積んだ system message が順に返る（変えない） |
| `Recorder` の `system_invoke` | `Suspend` の枝 | 枝を消す | — |

記録の文字列が 1 か所変わるので、このコミットの形も、設計の独立レビューで見てもらう。

設計の独立レビュー（2026-11-27、`d436bea` に対して）は、この表のとおり triage として扱うのでよいとした。3 件とも確かめる性質は
変わらず、記録の文字列の変化は確かめる対象ではない付随の変化である。実装で避ける道（送らない `Suspend` を enum に残す）は、
dead_code の抑制が要り、#253 の完了条件（4a が送る 4 種類だけを残す）に反する。条件は 2 つで、この直しを実装と別の、テストだけの
コミットに分けることと、表のとおりであることを設計の独立レビューで見たという記録（この段落）を、実装の PR にも載せることである。

**2. ワイルドカードの `ActorSelection`**（#253 のコメントの 2）。今の `ActorSelection` は、パターン（`*`、`?`）を持つパスを
展開しない。生きているアクターの完全なパスだけを送り手のスレッドで引き、ほかは境界を通って、配るときに完全なパスとして
解決するので、ワイルドカードのパスは誰もいないパスとして dead letters になる。原典の `deliverSelection` は、送り手のスレッドで、
アンカーから子の表（`refWithCell.children`、`getSingleChild`）をたどり、パターンに合う子のすべてへ送る
（`ActorSelection.scala:208-260`。合う子が無く、展開の途中でもなければ、空のハンドルへ）。

これは **段 4c** で扱う。理由は 3 つである。

- 展開は、送り手のスレッドから子の表を読む。4a は子の表を実行器の中（`ParentEntry`）に置いたままにし、送り手のスレッドから
  読める表は `LiveActors`（パスからハンドル）だけである。文脈から `&mut Executor` を外し、子の表をセルか共有の表へ移すのは
  段 4 の終わりで、展開はその表を読むのが原典の形に近い
- 4a は生成と停止の意味論の段で、選択の機能を足すと、レビューと洗い出しの範囲が広がる。4c は 3 段の中でいちばん小さい
  （§6 の大きさ 5、5、3）
- 4a が決める子の表の中身（生成から、親が `ChildTerminated` を処理するまで）は、展開が読むものとして、そのまま使える
  （11.12.4）。4c で、11.12.4 の `LiveActors` から外す時点の違いも一緒に見直す

段 4c の issue の完了条件に、「ワイルドカードの選択を送信の時点で展開する（原典 `deliverSelection`）。展開の途中で合う子が
無い枝は dead letters にしない（`wildcardFanOut`）。function ref はパターンに合わない（`children` に入らない）が、名前では
選べる（`getSingleChild`）」を入れるよう、運用担当へ上げる。

#### 11.12.10 testkit と公開 API への影響

| 何が | 今 | 段 4a |
|:---|:---|:---|
| `ActorSystem::actor_of` など生成の口 | `pre_start` を済ませて返る。開始の失敗の判断も済んでいる | `pre_start` の前に返る。開始と、その失敗の判断は、次に回したとき |
| `ActorSystem::stop` | 止め切って返る | `Terminate` を積んで返る。`is_actor_terminated` は、回すまで `false` |
| 名前の再利用 | 止めた直後から使える | メールボックスを持つ親の下では、親が `ChildTerminated` を処理したあと（`run_until_idle` のあと）から使える（原典と同じ）。ガーディアンと function ref の下（トップレベルの名前など）では、子の終了の処理の中でその場で空く（11.12.4 の「メールボックスの無い親」） |
| 既定の `pre_restart`（`stop_children` のあと `post_stop`） | 子を止め切ってから `post_stop` | 子に `Terminate` を送ってすぐ `post_stop`（原典と同じ。子が止まるのは後で、`post_restart` は子が止まってから） |
| catcher の無い `pre_start` の panic | `actor_of` から出る | `run_until_idle` などから出る。次の呼び出しでシステムが終わるのは同じ |
| testkit の `TestFsmRef` | 生成が同期であることに頼り、開始に失敗した機械を、作った直後の `is_actor_terminated` で見分ける（原典の `TestFSMRef` は CallingThreadDispatcher で同期に作る） | 作ったあと、その機械が作られるか止まるまで手で回す dispatcher を回し（`run_one` を繰り返す。実行待ちの列で前にある仕事も回る）、そのあとで今と同じ検査をする。段 7b で CallingThreadDispatcher を入れたら、それに置き換える |

`ActorContext::stop` の rustdoc のうち「The port records the request and the executor carries it out after the actor returns.」
は、「`Terminate` を対象の列に積む」に直す。`ActorContext::stop_children` の rustdoc（「Completes child stops before …」）も直す。
上流と保存済みのデータへの影響は無い。

#### 11.12.11 不変条件と Quint

**`mailbox_scheduling.qnt`**：遷移は変えない。1 つのアクターの `Terminate`（子のいない場合）は、前から `OSystem(Terminate)` の
system message として、実行の中で閉じる形で書いてある。§11.11.7 は「停止が `Terminate` の system message になったら
`closeOutside` を消す」としたが、`closeOutside` はシステムの終了（`stop_all`）と fatal のあとの終了も表しているので残し、意味を
「システムの終了だけ」に狭める。直したのは注釈だけである（冒頭の段 3 の節、`Outside`、`closeOutside`、`outside`）。負の対照の
`CloseDuringRun` と `KeepQueuedRun` も、システムの終了について、そのまま意味を持つ。

**`actor_termination.qnt`**（§5.4 の案を、この段で書いた）：木の形のアクター（ガーディアン ROOT の下に p、p の下に c1 と c2、
c1 の下に g）を、名前ごとの枠で表す。枠は、名前が空けば次の世代が使う。p は c1 を watch し、外の watcher がすべてを watch
する。各アクターは、system message の列（`Create`、`Terminate`、`Resume`、`ChildTerm`）、通常のメッセージの列、suspend の数、
子の表（名前）、待つ子と理由、判断を待つ失敗を持つ。1 手は、1 つのアクターの実行が system message を 1 件か通常のメッセージを
1 件処理すること、外からの生成・送信・停止、実行器の判断、finishTerminate の 2 つ目の通知のどれかである。別のアクターの手は
自由に混ざる（プールのスレッドに当たる）。1 つのメールボックスの予約と、system message を通常のメッセージより先に処理する
ことは `mailbox_scheduling.qnt` の受け持ちで、ここでは「system message の列が空で、suspend されていないときだけ通常の
メッセージを取る」とだけ書く。

| 動作 | 実装で当たるところ |
|:---|:---|
| `spawn` | 生成の手順（11.12.2）。名前が空いていて、親が停止中でないときだけ |
| `send` | `tell` |
| `stop` | 停止を頼む口（11.12.3）。`Terminate` を積む |
| `runSys` | 実行が system message を 1 件処理する。`Create`、`Terminate`、`Resume`、`ChildTerm` の処理は 11.12.2〜11.12.5 |
| `receive` | 実行が通常のメッセージを 1 件処理する。catcher の下で失敗しうる |
| `decide` | 実行のあとの実行器の判断（11.12.2 の開始の失敗、段 3 の `apply_failure`、11.12.5 の再起動、11.12.6 の数え方）。親が suspend されている間は取っておく（11.12.6 の「親が suspend されている間の子の失敗」） |
| `tellRest` | finishTerminate の 2 つ目の通知。親への `ChildTerminated` と watcher への `Terminated` の間に、ほかのスレッドが親を回せることを表す |

| 不変条件 | 中身 | 何を表すか |
|:---|:---|:---|
| `noCloseBeforeChildren` | 閉じた（`post_stop` を回した）アクターは子を持たない | T1、T2 |
| `noLostChildTerminated` | 子の `ChildTerminated` が閉じた親に届かない | T1、I12 |
| `namesHeldWhileLive`、`heldNamesHaveActors` | 生きているアクターは親の表に名前を持ち、表の名前にはアクターがいる | 子の名前 |
| `noticesAfterTheEnd` | watcher が `Terminated` を受けるのは、そのアクターが閉じたあと | T3、T4 |
| `noticesOnce`、`postStopOnce` | どの世代の終わりも、watcher への `Terminated` と親への `ChildTerminated`（ガーディアンの下では名前を空けること）はそれぞれ 1 回まで。`post_stop` も世代ごとに 1 回まで（通知は世代ごとの数で数える） | T2、T4、二重の停止 |
| `parentLearnsBeforeWatchers` | 親でもある watcher は、子の `ChildTerminated` を、その子の `Terminated` より先に処理する | T4 |
| `noTerminatedToAStoppingWatcher` | 停止中のアクターに `Terminated` を送らない | T1 の unwatch |
| `createBeforeTerminate` | 閉じたアクターは、その前に `Create` を処理している | `Create` が `Terminate` より先 |
| `noReceiveWithoutInstance`、`failedStartStaysSuspended` | インスタンスの無いアクターに通常のメッセージを渡さない。開始に失敗したアクターは、やり直しの `Create` まで suspend のまま | 11.12.2、11.12.6 |
| `oneRetryPerDecision` | 開始の失敗を作り直すのは、その失敗への判断が済んだあとだけ（判断 1 回に作り直し 1 回） | 11.12.2 のやり直しの `Create` が 2 通並ぶとき |
| `noReceiveWhileWaiting` | 子を待つ間は通常のメッセージを処理しない | T1、11.12.5 |
| `retryWithoutTheAttemptsChildren` | 開始のやり直しは、前の試みの子がいなくなってから作る | 11.12.2 |
| `restartAfterStoppedChildren` | `post_restart` は、`pre_restart` で止めた子がいなくなってから | 11.12.5 |
| `recoveryNotNested` | 再起動が始まる時点で、同じアクターの再起動が進行中でない（進行中の再起動の数 `restarting` から求めた深さが 1 を超えない） | 11.12.7 |
| `waitsEnd` | 何も進行中でない（列が空、判断を待つ失敗が無い、通知が残っていない）とき、子を待つアクターはいない | 待ちが必ず終わる |
| `settledMeansResumed` | 何も進行中でないとき、インスタンスのある（または作られる前の）アクターの suspend は 0 である | 11.12.6 の「失敗 1 回に suspend 1 回、解くのは 1 回」。段 3 の I14 を木に広げたもの |

負の対照（`initWith(<誤り>)` から始める `run` が、毎回の `quint test` で確かめる）：

| モード | 誤り | 破れる不変条件 | 確かめる `run` |
|:---|:---|:---|:---|
| `CloseWithChildren` | `Terminate` が子を待たずに閉じる | `noCloseBeforeChildren`、`noLostChildTerminated` | `closeWithChildrenLosesTheChildsNoticeTest` |
| `NotifyBeforePostStop` | `Terminate` が届いた時点で watcher に知らせる | `noticesAfterTheEnd` | `notifyBeforePostStopTellsTheWatcherTooEarlyTest` |
| `WatchersFirst` | finishTerminate が watcher に先に知らせる | `parentLearnsBeforeWatchers` | `watchersFirstLetsTheParentSeeTerminatedFirstTest` |
| `EarlyNameRelease` | `Terminate` が届いた時点で名前を空ける | `namesHeldWhileLive` | `earlyNameReleaseFreesTheNameOfALiveActorTest` |
| `SyncStop` | 実行器が実行の外で止める（段 3 の形）。`Create` の前に閉じる | `createBeforeTerminate` | `syncStopClosesBeforeTheCreateTest` |
| `KeepWatching` | 停止中も watch を外さない | `noTerminatedToAStoppingWatcher` | `keepWatchingSendsTerminatedToAStoppingActorTest` |
| `ResumeAfterStartFailure` | 開始の失敗の判断のあとにも `Resume` を送る（段 3 の `resume_if_open` のまま） | `failedStartStaysSuspended`、`noReceiveWithoutInstance` | `resumeAfterStartFailureWakesAnActorWithoutInstanceTest` |
| `ResumeOnRestart` | 再起動の判断がすぐ `Resume` を送る（段 3 の形） | `noReceiveWhileWaiting` | `resumeOnRestartReceivesWhileWaitingTest` |
| `NoCreationWait` | 開始のやり直しが前の試みの子を待たない | `retryWithoutTheAttemptsChildren` | `noCreationWaitKeepsTheAttemptsChildrenTest` |
| `NoRecreationWait` | `post_restart` が止めた子を待たない | `restartAfterStoppedChildren` | `noRecreationWaitRestartsBeforeTheChildrenGoTest` |
| `CreateInsideRestart` | 親の再起動の後半が子の開始をその場でやり直し、やり直しが失敗すると、その判断まで再起動が進行中のまま残る（#251 の試作の形。11.12.7） | `recoveryNotNested` | `createInsideRestartNestsTheRecoveryTest` |
| `NoTerminateToChildren` | `Terminate` が子に停止を送らずに待つ | `waitsEnd` | `noTerminateToChildrenWaitsForeverTest` |
| `RetryUndecided` | 判断のまだの開始の失敗に届いた `Create` も作り直す | `oneRetryPerDecision` | `retryUndecidedRetriesTwiceForOneDecisionTest` |
| `NotifyTwice` | finishTerminate が親と watcher にその場で知らせ、2 つ目の通知でも watcher に知らせる | `noticesOnce` | `notifyTwiceTellsTheWatcherTwiceTest` |
| `KeepSuspended` | 再起動の後半が失敗の suspend を解かない | `settledMeansResumed` | `keepSuspendedLeavesARestartedActorSuspendedTest` |

正しい形の `run` は 9 本で（`aStopBehindTheCreateRunsAfterPreStartTest`、`aParentClosesInTheRunOfItsLastChildsNoticeTest`、
`theNameStaysTakenUntilTheParentLearnsTest`、`aFailedStartThatIsStoppedRunsNoPostStopTest`、
`aRetriedStartStopsTheAttemptsChildrenFirstTest`、`aRestartWaitsForTheChildrenItStoppedTest`、
`anEscalatedStartFailureIsRetriedAfterTheParentRestartTest`、`twoQueuedCreatesRetryOncePerDecisionTest`、
`aWatchingParentLearnsOfItsChildFirstTest`）、`run` は全部で 24 本である。

仕様の単純化（仕様の外に置いたもの）：

- 生成は、親が子を待っている間には行わない（原典は `Creation` と `Recreation` の待ちの間も子を作れる）。名前の枠の再利用は、
  古い世代の 2 つの通知が済んでから行う（実際には新しいセルなので、古い世代の通知は失われない）
- `pre_restart` は、子をすべて止めるか、1 つも止めないかを選ぶ（部分集合にはしない）
- 監督の判断は 3 つ（Restart、Stop、decider の panic）で、all-for-one と `Kill` は入れない（どちらも 11.12.5 と 11.12.6 の同じ口を
  通る）
- DeathWatch は「p が c1 を watch」と「外の watcher がすべてを watch」に固定する（watch と unwatch の操作は段 4c の仕様）
- T5（`on_termination` と `stop_and_reply` の返事が通知のあと）は仕様に入れない。§5.4 の案（`actor_termination.qnt` は T1〜T5）
  との差で、11.12.12 の単体テストで確かめる
- `sysDead` と `deadLettered` は数えるだけで、不変条件は読まない（11.12.3 の「閉じるときの dead letters」）
- 判断の取り置き（11.12.6）は、`decide` の前提（親が閉じているか、親の suspend が 0）としてだけ表し、取り置きの列そのものは状態に
  持たない。届いた順の解放と、捨てる条件（親が閉じた、子が親の表に無い）の誤りは仕様では捕まえられず、11.12.12 の単体テストが担う
- 「p が c1 を watch」の watcher は名前（`WATCHER`）で選び、世代を見ない。c1 の finishTerminate の 2 つ目の通知（`tellRest`）が
  残る間に、p が閉じて名前の枠が次の世代に使われると、仕様では watch していない新しい p に `Terminated` が届く。実装は通知を
  `ActorRef`（id と世代）に送るので、この誤配は起きない。仕様の不変条件はこの筋書きを読まない（PR #291 の Devin のレビューの指摘）

#### 11.12.12 テスト

| 種類 | 中身 |
|:---|:---|
| #251 の一覧の段 4a の 13 件 | 一覧の直し方で、red の工程のテストだけのコミットに分けて直す（triage への差し戻し。原典より弱めない）。多くは、`actor_of` の直後に `pre_start` の結果を読む前に回す形になる |
| 回復の重なりの深さの 2 件 | 書き換えずに通す（11.12.7） |
| 段 3 の橋渡しを確かめた単体テストのうち、4a で意味が変わるもの | `a_stop_asked_for_in_receive_ends_the_run_and_takes_effect_before_the_next_message`（`context.stop` で `Yield` し、次のメッセージの前に相手が止まっている。4a では `Yield` せず、相手は自分の実行で止まる。原典の停止は非同期で、次のメッセージの時点で止まっていることは約束しない）、`stopping_an_actor_takes_the_run_that_waits_for_it`（停止が待っている `Run` を取り除く。4a では、その `Run` が `Terminate` を処理する）、`a_panic_in_pre_start_without_a_catcher_terminates_on_the_next_call`（11.12.10）。どれも fraktor が段 3 で足したテストで、§11.11.2 が「段 4 で消す」とした `Yield` と同期の停止を確かめていた。red の工程のテストだけのコミットで、4a の形を確かめるテストに直す（直した形は実装の PR に載せる） |
| 段 2・段 3 の単体テストの `Suspend` | 11.12.9 の表 |
| 一覧に無いテストが停止の非同期で落ちたとき | #251 の洗い出しの試作は、停止を同期のまま残し、止める対象の `Create` を先に済ませる形だった（#251 の一覧の「試作の入れ方」）。そのため、停止を `Terminate` にしたことで落ちるテスト（`stop` の直後に止まったことを読む、止めた直後に同じ名前で作る、既定の `pre_restart` の子の停止の順に頼る、など）は、一覧に載っていない。設計の時点で読んで見つけた例は、`a_restart_of_one_child_keeps_the_other_child_stop_waiting` である（`pre_restart` で止めた兄弟が `post_restart` の時点でまだ生きていることを確かめる。4a では、兄弟の `Terminate` は、親の再起動が子を待つ間に兄弟の実行で処理されうる。原典でもこの順は約束しない）。実装の最初の工程として、#251 と同じ作りの洗い出しを行い、運用担当の判定を受けてから red に入る。テストは書き換えずに上げる（§11.11.1 と同じ）。洗い出しの決まりは次の 3 つである（設計の独立レビューの答え）。(1) 写しは、生成と停止の両方を system message にした形（`Create` と `Terminate` の非同期を両方入れた形）で作る。#251 の試作のように、どちらかを同期のまま残さない。(2) その写しで、テストスイートの全体（testkit を含む `cargo test --workspace`）を流し、一覧に無い落ちを、原典の振る舞いと判定つきで issue に載せる。(3) 落ちずに通るが意味が弱まるテスト（`run_until_idle` がすべてを回すので、生成と停止の順の違いを見ないテストなど）は、流すだけでは拾えない。生成と停止に触れるテストを目で読む分を残し、読んだ範囲と見つけたものも issue に載せる |
| 新しい単体テスト | 生成：`actor_of` の直後は `pre_start` が走っていない／名前は生成の時点で予約される（同じ名前の 2 つ目は断られる）／作ってすぐ止めた子は `pre_start`、`post_stop` の順に走る。停止：子のいる親は子の `ChildTerminated` まで開いていて、待つ間は通常のメッセージを処理しない（T1）／`post_stop` は子の `post_stop` のあと（T2）／watcher が `Terminated` を受けた時点でメールボックスが閉じている（T3）／親でもある watcher は、子の名前が空いたあとで `Terminated` を受ける（T4）／`on_termination` と返事は通知のあと（T5）／止まるアクターが watch していた相手の `Terminated` が dead letters に出ない（T1 の unwatch）／`Terminate` で閉じた実行がセルを戻さず、ロックの外で捨てる（L3。`Drop` で別のアクターへ送る振る舞いで確かめる）／2 度目の `Terminate` は何も起こさない。再起動：待つ間は通常のメッセージを処理しない／all-for-one の兄弟が待つ間も同じ。suspend：11.12.6 の表の行ごと（Stop の判断のあと、後ろのメッセージが `receive` に届かない、など）。開始の失敗：前の試みの子が止まってから作り直す（既存の `a_retried_start_does_not_keep_the_children_of_the_failed_attempt` も確かめる）／開始の失敗と同じ実行で止まった子にも判断が当たり、decider の panic が親を失敗させる／開始のやり直しの `Create` が 2 通並んだとき（子の Restart の判断と、親の再起動の後半）、作り直しは判断 1 回につき 1 回だけで、1 通目がまた失敗したら 2 回目の失敗も判断される（`pre_start` の回数、記録された失敗と判断の回数、再起動の回数で確かめる。11.12.2）。判断の取り置き：親が子を待つ間（`Recreation`）に失敗した子の判断は、親の再起動の後半のあとに当たり、decider の panic が親の再起動の中で親をもう一度再起動しない（11.12.6）／子の失敗が取っておかれ、親の再起動の `pre_restart` がその子を止め、親が `ChildTerminated` を処理して表から外したあと、解放された判断は捨てられ、decider は呼ばれない（decider が panic する戦略でも親は失敗しない。11.12.6） |
| PBT（P5） | `mailbox_order_property_test.rs` は、停止を含むまま通す。停止が非同期になっても、送ったものは 1 回だけ届くか dead letters へ行く（I8） |
| 速さ | §7.5 の S1〜S4 を、A＝段に入る直前の main（`74d8872`）、A0＝`7ecb3f5` と比べて報告する。1 件ごとの送受信の経路は変えないので、揺れの中に収まる見込みである（生成と停止の経路は 1 件ごとには走らない）。止める基準ではない |

#### 11.12.13 壊しうる入力と影響

| 区分 | 入力 | 期待 |
|:---|:---|:---|
| 生成 | 作ってすぐ止める（`Create` の後ろに `Terminate`） | 列の順で `Create` が先。`pre_start` のあと `post_stop`。開始に失敗していれば `post_stop` は走らない |
| 生成 | 作ってすぐ送る | 通常のメッセージは `Create` のあと |
| 生成 | `pre_start` の中で子を作り、そのあと失敗する | 子は親の表にいる。やり直しの前に止まり、名前が空いてから作り直す |
| 生成 | まだ作られていない親の下に、外から子を作る（`WeakActorSystem::spawn_child`） | 親の表を作って名前を予約する。親の `Create` が戦略を書き換える |
| 停止 | 子のいる親を止め、待つ間に親へ送る | 親は suspend され、送ったものは閉じるときに dead letters |
| 停止 | 停止中の親に子を作る | 今と同じく断る（`InvalidActorNameException::terminating`） |
| 停止 | 止まったアクターをもう一度止める | 何も起こらない |
| 停止 | 子の終了のフックが、停止中の親で子を作ろうとする | 今と同じく断られ、`IllegalStateException` を 1 回 publish |
| 名前 | 止めた直後に同じ名前で作る | 親が `ChildTerminated` を処理するまで断られる（原典と同じ） |
| 再起動 | 既定の `pre_restart`（子をすべて止める）で再起動する | 子が止まってから `post_restart`。待つ間は suspend |
| 再起動 | all-for-one で、失敗していない兄弟が子を待つ | 兄弟は前半で suspend され、後半で解かれる |
| 失敗 | 開始の失敗、`receive` の失敗、`Kill` と、各判断 | 11.12.6 の表。インスタンスの無いアクターには通常のメッセージが届かない |
| panic | catcher の無い `pre_start`、`post_stop`、終了のフックの panic | 段 3 の巻き戻り。次の呼び出しでシステムが終わる |
| 終了 | 子を待つ途中でシステムを終える | `stop_all` が今と同じくすべてを閉じる（`post_stop` は走らない。T6 は段 6） |
| function ref | 子を持つ function ref を止める | 子が止まってから watcher へ通知 |

#### 11.12.14 動かしたコマンドと結果（設計の時点、2026-11-27、quint 0.32.0）

| 検査 | 結果 |
|:---|:---|
| `scripts/quint-check-specs.sh`（CI と同じ。typecheck、各仕様の `run`、`quint run` 20 手・1 万本） | exit 0。`actor_termination.qnt` は 20 passing、`mailbox_scheduling.qnt` は 38 passing（遷移は変えていない） |
| `actor_termination.qnt` の `quint run --invariant=invariant`（正しい形、rust の backend、20 手・1 万本、3 回） | 3 回とも違反なし（trace の長さの最大 21、平均 21.0） |
| 同（40 手・5 万本、3 回） | 3 回とも違反なし（最大 41、平均 31.9。予算を使い切って止まる trace が多い） |
| 同（`--backend=typescript`、60 手・5,000 本） | 違反なし（最大 42、平均 31.7。seed `0x18a49f1e90a7d6`） |
| 12 の誤りのモードから始める `quint run`（20 手・1 万本、モードごとに 3 回。`action init` を `initWith(<モード>)` に書き換えた写し） | 12 のモードとも、3 回とも違反を見つけた |
| 探索が届く状態（正しい形、20 手・1 万本。その状態を否定した式を不変条件にして流す） | `Recreation` の待ち、`Creation` の待ち、p と c1 が同時に `Termination` で待つ、名前の 2 世代目、判断の前に閉じた開始の失敗、p が `Recreation` で待つ間に c1 が開始に失敗している、の 6 つとも見つけた |
| `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | errors 0（新しい仕様に Apache-2.0 の見出しを付けた） |
| ほかの CI と同じ検査（`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、ledger と tools の Python のテストと Pekko baseline の検査、thumbv7em の `cargo check`、syn-check、`npm run check:aislop`） | すべて exit 0。`cargo test --workspace` は 1389 件が通過、失敗 0（Rust のコードは変えていない）。syn-check は違反 0 |

設計の独立レビューを受けて直したあと（2026-11-27、quint 0.32.0。11.12.16）：

| 検査 | 結果 |
|:---|:---|
| `scripts/quint-check-specs.sh` | exit 0。`actor_termination.qnt` は 24 passing（正しい形 9 本、負の対照 15 本）、ほかの仕様は変えていない |
| `actor_termination.qnt` の `quint run --invariant=invariant`（正しい形、rust の backend、20 手・1 万本、3 回） | 3 回とも違反なし（trace の長さの最大 21、平均 20.99） |
| 同（40 手・5 万本、3 回） | 3 回とも違反なし（最大 41、平均 33.8） |
| 同（`--backend=typescript`、60 手・5,000 本） | 違反なし（最大 42、平均 33.6。seed `0x10f8605643e8a0`） |
| 15 の誤りのモードから始める `quint run`（20 手・1 万本、モードごとに 3 回） | 14 のモードは 3 回とも違反を見つけた。`CreateInsideRestart` は `recoveryNotNested`、`NotifyTwice` は `noticesOnce`、`KeepSuspended` は `settledMeansResumed` を、それぞれその不変条件だけを渡した `quint run` でも破った（レビューが写しで試した 2 つの変異は、`NotifyTwice` と `KeepSuspended` と同じ形で、どちらも乱数の探索で落ちるようになった）。`RetryUndecided` は、20 手・1 万本では種に左右され、9 回中 3 回だけ見つけた（2 通目の `Create` が並び、1 通目がもう一度失敗し、判断より先に 2 通目を処理する、の 3 つが揃う必要がある）。30 手・5 万本では 6 回とも、40 手・20 万本でも見つけた。CI が毎回確かめるのは、決まった筋書きの `retryUndecidedRetriesTwiceForOneDecisionTest` である |
| 探索が届く状態（正しい形、20 手・1 万本。その状態を否定した式を不変条件にして流す） | 同じ子の列に `Create` が 2 通並ぶ状態、親が suspend されている間に子の判断が取っておかれている状態、親が `Recreation` で待つ間に子の判断が取っておかれている状態、再起動が進行中の状態、閉じて `post_stop` を 1 回回した状態は見つけた。判断のまだの開始の失敗の後ろに `Create` が残る状態（高 1 の 2 通目が届く時点）は、2 回のうち 1 回見つけた |
| `npm run check:aislop`、`license_headers.py --check` | どちらも exit 0。Rust のコードは変えていない |

#### 11.12.15 選ばなかった形

- **停止を同期のまま残し、止める対象の `Create` を先に済ませる**（#251 の試作の形）：#251 の 13 件だけで済むが、T1 の「子が
  揃うまで待つ」が無く、§6 の 4a の行（Terminate、T1〜T5）を満たさない
- **開始のやり直しと親の再起動の後半で、`create_initial` を同期に回す**：#251 の試作で深さ 2 になった形（11.12.7）
- **開始の失敗のあとも段 3 と同じく `Resume` を送り、`Create` は suspend に触らない**：判断が親の停止になると、子はインスタンスの
  無いまま、T1 の `Terminate` が届くまで suspend が 0 になり、通常のメッセージが届く。やり直しの `Create` が解く形（原典の
  `finishCreate`）にした
- **待つ間の system message を取っておく仕組み（`StashWhenWaitingForChildren`）を 4a で入れる**：4a では、待つ間に `Resume` などが
  届く経路が無い（11.12.5）。入れても届かない枝になり、確かめられない。`Suspend` と `Recreate` を送る 4b で入れる
- **`SystemMessage` を 4b か 4c まで `pub` のままにする**：#253 の完了条件（段 3 のレビューの 1）に反する。外して足し直す形に
  した（11.12.9）
- **閉じたメールボックスの system message を、原典どおり `DeadLetter` として publish する**：11.12.3 の理由で、`Watch` を送る 4c で
  決める
- **ワイルドカードの選択を 4a で入れる**：11.12.9 の理由で 4c

#### 11.12.16 設計の独立レビューの指摘の処理（2026-11-27 のレビュー、`d436bea` に対して）

レビューの判定は「要修正（高 1、中 3、低 4）」で、全体の形（`Create` と `Terminate` を system message にすること、名前の予約と
解放の時点、T1〜T5 の順、`resume_if_open` の改め方、深さ 1 の保ち方、`SystemMessage` の 4 種類、ワイルドカードの 4c 行き）は
原典と合うとされた。指摘ごとの処理は次のとおりである。

| 指摘 | 判断 | 処理 |
|:---|:---|:---|
| 高 1：開始のやり直しの `Create` が 2 通並ぶと、判断を経ない作り直しと開始の失敗の記録の喪失が同じ実行の中で起きる | 直す（候補 b） | `Create` の処理に「開始に失敗していて、その失敗への判断がまだ」の行を足し、何もしない形にした（11.12.2 の表と「やり直しの `Create` が 2 通並ぶとき」）。判断を当てたら、セルの記録に「判断が済んだ」を付ける。候補 a と c を選ばなかった理由も同じ節に書いた。レビューの「原典ではこの形は起きない」は訂正して記した。原典でも `Recreate` が 2 通並べば 2 通目は作り直す（`Recreate` は `StashWhenFailed` でない）が、原典は失敗ごとに `Failed` が届き、親の `Suspend` で数が合うので壊れない。4a は記録が 1 枠で `Suspend` も送らないので、2 通目を捨てる。Quint に `oneRetryPerDecision`、負の対照 `RetryUndecided`、正しい形の `twoQueuedCreatesRetryOncePerDecisionTest` を足し、この筋書きに要る 3 回の失敗のため `FAILS` を 2 から 3 にした。11.12.12 の新しい単体テストに 1 件足した |
| 中 1：`recoveryNotNested` は状態から導かれない幽霊の印で、負の対照 `CreateInsideRestart` が同語反復 | 直す | 各アクターに進行中の再起動の数 `restarting` を持たせ（前半の始めで増え、後半の終わりで減る）、再起動が始まる時点の深さの最大を `deepestRestart` に残す。`recoveryNotNested` は深さが 1 を超えないこととした。`CreateInsideRestart` は、後半が子の作り直しをその場で行い、失敗すると判断まで再起動が進行中のまま残る遷移にした（11.12.7）。印の `nested` と、`decide` の引数で印を立てる分岐は消した。直す中で、直す前の仕様が decider の panic の判断だけを親が子を待つ間は起きないとして外していたことに気づき、判断のすべてを親の suspend が解けるまで取っておく形を設計に足した（下の最後の行） |
| 中 2：`notices` が集合で、終了の通知の二重を数えられない | 直す | `notices`（watcher への `Terminated`）と `parentNotices`（親への `ChildTerminated`、ガーディアンの下では名前を空けること）を世代ごとの数にし、`post_stop` も世代ごとの回数（`postStops`）にした。不変条件 `noticesOnce` と `postStopOnce` を足し、負の対照 `NotifyTwice`（レビューが写しで試した変異と同じ形）を足した |
| 中 3：suspend の残りを捕まえる不変条件が無い | 直す | `settledMeansResumed`（何も進行中でないとき、インスタンスのある、または作られる前のアクターの suspend は 0）を足した。正しい形で成り立つことを `quint run` で確かめてから足した（11.12.14）。負の対照 `KeepSuspended`（レビューが写しで試した「後半が suspend を解かない」変異と同じ形）を足した |
| 低 1：名前の再利用の記述が、メールボックスの無い親の場合と合わない | 直す | 11.12.10 の行をメールボックスのある親とガーディアンの下に分け、11.12.4 の「遅くはならない」の範囲を限った |
| 低 2：`ChildTerminated` で親の表から外すときの照合が書かれていない | 直す | 11.12.4 の 1 に、`ActorRef`（id と世代）が表の登録と一致するときだけ外し、一致しない通知は表を変えないことを書いた |
| 低 3：`sysDead` と `deadLettered` は数えるだけ。T5 は仕様の外 | 直す | 11.12.3 の文を「数えるだけ。保存の主張は `mailbox_scheduling.qnt` の `systemMessagesConserved`」に直し、11.12.11 の仕様の単純化に T5 と数えるだけの 2 つを書いた |
| 低 4：`Terminate` の処理の「停止中なら何もしない」が誤読できる | 直す | 11.12.3 の 1 を、理由が `Termination` のときだけ何もせず、ほかの理由なら `Termination` に替えて進む形に書いた |
| 運用担当の点 (1)：停止を非同期にした分の洗い出しを実装の最初の工程にする進め方 | 直す（設計に書く） | 11.12.12 の「一覧に無いテスト」の行に、写しは生成と停止の両方を system message にした形で作ること、テストスイートの全体（testkit を含む）を流すこと、落ちずに意味が弱まるテストを目で読む分を残すことを書いた |
| 運用担当の点 (2)：`Suspend` を外すと形が変わる単体テスト 3 件 | 直す（記録する） | 11.12.9 の表のとおり triage として扱う。レビューの答えと 2 つの条件（テストだけのコミット、実装の PR への記録）を 11.12.9 に書いた |
| （レビューの指摘ではない）親が suspend されている間の子の失敗 | 足す（要レビュー） | 中 1 を直す中で見つけた。4a では親が suspend されたまま複数の実行にまたがる（自分の失敗の判断待ち、開始の失敗、子を待つ間）。その間に子の判断を当てると、decider の panic が子を待つ親やインスタンスの無い親を失敗させ、深さ 1 が崩れる。原典の `Failed` の `StashWhenFailed` と `StashWhenWaitingForChildren` に合わせ、判断を親の `ParentEntry` に取っておき、親の suspend が 0 に戻ったら届いた順に判断し、親が閉じたら捨てる形を 11.12.6 に足した。Quint では `decide` の前提で表す。この行は、次の設計レビューで見てもらう |

#### 11.12.17 設計の再レビューの指摘の処理（2026-11-27 のレビュー、`6a541e8` に対して）

再レビューは、前回の指摘（高 1、中 3、低 4）がすべて直っていることを確かめ、11.12.6 に足した「親が suspend されている間の子の
失敗」の規則も原典と合うとした。残る指摘は次の 2 件で、どちらも直した。

| 指摘 | 判断 | 処理 |
|:---|:---|:---|
| 中 1：取っておいた判断を当てるとき、子が既に親の表から外れている場合の扱いが書かれていない（原典 `FaultHandling.handleFailure` は `getChildByRef` と UID の照合で、`preRestart` で止めた子からの `Failed` を捨てる） | 直す | 11.12.6 に、取っておいた判断を解放するのは子が `ActorRef` の id と世代で今も親の表にいるときだけで、表に無い子の失敗は判断せずに捨てる（decider を呼ばない）ことを書いた。11.12.12 の「判断の取り置き」の単体テストに、取っておかれた子の失敗が、親の再起動の `pre_restart` で子が止められて表から外れたあとに捨てられ、decider が呼ばれない筋書きを 1 件足した |
| 低 1：仕様は取り置きを `decide` の前提としてだけ表し、解放の順と捨てる条件は状態に無い | 直す | 11.12.11 の仕様の単純化に 1 行書いた。その範囲は 11.12.12 の単体テストが担う |

#### 11.12.18 段 4a の実装で決めたこと

承認済みの設計に書いていない形を、実装で次のとおり決めた（段 3 の 11.11.13 の前例）。

| 何を | 決めた形 | 理由 |
|:---|:---|:---|
| 待つ子の持ち方 | `ParentEntry` は、11.12.4 の `Waiting { to_die, reason }` でなく、停止を頼んだ子の一覧 `dying`（原典の `shallDie`）と、待つ理由 `waiting` を別に持つ。表の子に `Terminate` を送るたびに `dying` に入れ、`ChildTerminated` で外す。待ちが終わるのは `dying` が空になったとき | 原典の `Children.stop` は、どの経路で頼んだ停止でも表の子を `shallDie` に入れ、`faultRecreate` は `TerminatingChildrenContainer` の `toDie` が空になるまで待つ（`FaultHandling.scala:114`）。`pre_restart` で止めた子だけを数える形だと、失敗の前に止めた子の `ChildTerminated` を待たずに `post_restart` が走る |
| 停止中の印 | 子のいない `Terminate` も `waiting` を `Termination` にしてから finishTerminate へ進む。段 3 の `stopping: bool` はこれに替えた | `post_stop` の中の子の生成を、今と同じく断るため（`post_stop_cannot_create_an_explicitly_supervised_child`） |
| decider の panic のあとの子の再開 | 11.12.6 の表の「親が再起動されて残ったときだけ、実行器が `Resume` を送る」は、親への判断のすぐあとでなく、親の再起動の後半の終わりに送る形にした。親の `ParentEntry` に `resume_after_restart` として子を記録し、後半が、まだ表にいる子に `Resume` を送る。親が止まれば記録はエントリと一緒に消え、子は T1 で止まる | 判断のすぐあとに送ると、親の再起動が子を待つ（`Recreation`）間に `Resume` が届く。原典で子が再開するのは親の `finishRecreate` のあとである。親の判断がさらに取っておかれた場合も、同じ記録で済む |
| decider が panic した親の suspend | 親を失敗させる時点で、親のメールボックスを 1 つ suspend する（原典の `handleInvokeFailure` の `suspendNonRecursive`）。判断の効果の終わりで解くのは、ほかの失敗と同じ（11.12.6 の表） | 「失敗 1 回に suspend 1 回」を decider の panic にも当てる。11.12.5 の「前半の始めに実行器が suspend する」は、この親については失敗の時点に前へ出した。all-for-one の兄弟と `Kill` の生き残りの子は、前半の始めに suspend する |
| 古い振る舞いの枠 | 再起動の前半が終わっても、古いインスタンスの振る舞いの枠をセルに戻しておき、後半の終わりで捨てる | 段 3 と同じく、枠は `post_restart` のあとまで生きる。回復の重なりの深さを数えるテスト（`RecoveryScope`）は、この寿命を前提にしている |
| 失敗の記録 | `Failure` に、子、親、種類、原因、送り手、失敗した時点の再起動の回数に加えて、子の戦略と、それを親から受け継ぐかを入れる | 11.12.2 の「判断の時点で子が止まっていたとき」は、セルから何も読めない。受け継がない戦略も記録しておかないと判断できない |
| 取り置きの解放の見回り | 取り置いた失敗の数を数えておき、0 でないときだけ、実行のあとに親の表を見回る | 実行のたびに全アクターを見回ると、1 件ごとの経路が重くなる。数えた上での見回りなら、取り置きの無いときの費用は比較 1 回である（11.12.19 の S1〜S7） |
| `PoisonPill` と `stop_and_reply` | `PoisonPill` は、実行が自分のメールボックスの system message の列に直接 `Terminate` を積む（予約はしない。実行の終わりの予約が拾う）。`stop_and_reply_after_termination` は、返事を記録して `Executor::stop` で自分に `Terminate` を送る。同じメッセージで `receive` が失敗しても、返事が記録されていれば判断を当てない | 11.12.3 の表のとおりの効果を、`AfterRun` を使わずに出す |
| メールボックスの読み口 | `Mailbox::is_open_and_suspended` を足した | 取り置きの判定に要る。テストの補助に同じ名前の `is_suspended`（閉じていても数だけを見る）があるので、名前を分けた |
| 名前の無いトップレベルのアクター | `$n` の名前でも `user_children` に入れ、止まったら外す | 11.12.2 の 2 のとおり。名前の重なりの検査は、名前を渡した生成だけが読む |
| `Kill` の生き残りの子 | 後半が同期に再起動する子から、`dying` にいる子、子を待っている子（`is_waiting`）、まだ作られていない子（`is_created` が偽。最初の `Create` の前か、開始に失敗した子）を外す | 段 3 は `pending_stops` にいる子を外していた。`pending_stops` は消えたので、同じ意味の `dying` を読む。子を待っている子と作られていない子を外すのは、この表の「停止中か、子を待っているアクターの再起動」と「all-for-one のインスタンスの無い兄弟」と同じ理由である（#254 のコメントの 3 で、実装に合わせて書き足した。段 4b でこの行の振る舞いは消える。11.13.9） |
| 停止中か、子を待っているアクターの再起動 | 判断が Restart でも、停止中のアクター（`Terminate` を処理し、子を待つ）は再起動しない。all-for-one では、子を待っている兄弟（停止、開始のやり直し、進行中の再起動のどれでも）を飛ばす。`Kill` の生き残りの子も同じ | 原典の `faultRecreate` は、停止中でないアクターだけを再起動する（`isNormal`）。子を待つ間の `Recreate` は `StashWhenWaitingForChildren` で取っておかれ、待ちのあとに処理される。4a は取り置く仕組みを持たない（11.12.5）ので飛ばす。進行中の再起動の後半が新しいインスタンスを作るので、もう 1 回の再起動の分だけ原典と回数が違う（PR #291 の Devin のレビュー） |
| all-for-one のインスタンスの無い兄弟 | 最初の `Create` をまだ処理していない兄弟は、その `Create` に任せる。開始に失敗して判断が済んだ兄弟には `Create` を送る | 原典の `faultRecreate` は、インスタンスが無ければ `faultCreate` へ落とす。`post_restart` だけを回して `pre_start` を飛ばす形を避ける（PR #291 の Devin のレビュー） |
| セルの無い親の decider の panic | decider が panic した親にセルが無い（function ref、ガーディアン、止まった親）ときは、`resume_after_restart` に記録せず、子にすぐ `Resume` を送る | セルの無い親は再起動されないので、記録すると子が suspend のまま残る。段 3 と同じ振る舞いになる（PR #291 の Devin のレビュー） |
| 子を待つ function ref | 止めた function ref が子を待つ間は、watch の上では生きている（`is_live`）。待つ間の `watch` は同じ登録になり、最後の子が止まったときに 1 回だけ知らせる | 待つ間に生きていないとすると、`watch` がその場で確かめられていない `Terminated` を返し、最後の子の分と 2 回届く（PR #291 の Devin のレビュー） |
| 親の表の更新 | 子を外す、停止を頼んだ子に数える、すべての子を待つ、の 3 つは `ParentEntry` の振る舞いにした。メールボックスを持つ親と持たない親は、同じ `remove_child` を通る | 貧血モデルを避ける規則（rich-domain-model）。親の種類で判定が分かれていた（PR #291 の Devin のレビュー） |
| testkit の `TestFsmRef` | 機械の `pre_start` の終わりで、handle に「始まった」の印を付ける（`FsmHandle::mark_started`、`has_started`。印は再起動をまたいで残る）。`TestFsmRef` は、印が付くか機械が止まるまで `run_one` を繰り返す | 11.12.10 の「作られるか止まるまで回す」を、testkit の外から見える形で判定する。生成の要求の印（factory が走ったこと）だけでは、開始の失敗の判断と停止がまだ列にあることがある |

洗い出し（11.12.12 の決まり）で triage へ差し戻すと決まったテストと直し方は、実装の PR の本文の表にある（運用判断、2026-11-27）。

#### 11.12.19 段 4a の実装の測り（2026-11-27）

§7.5 の手順（`scripts/stage1-bench.sh`、A＝段 4a の枝が取り込んだ main `526e4f2`、B＝実装のコミット `e64d581`、A0＝`7ecb3f5`）。A は、§11.12.12 の「段に入る直前の main（`74d8872`）」でなく、枝に取り込んだ main にした（#286 の dead letters の直しを含み、B との差が段 4a の分だけになる）。06:00 JST から、1 分の load average は 22〜30（機械はほかの bot と共有）。止める基準ではない。

計測のテスト（`actor_system_send_stage1_bench.rs`）は、生成のあとすぐに時計を始める。4a では生成が非同期なので、B だけ、時計の中で各アクターの `Create` も回る（S5〜S7 では 100〜1 万の `Create`）。そこで 2 通り測った。(1) テストのまま。(2) 写しのテストで、時計を始める前に `run_until_idle` を入れた形（スクリプトが B の写しを A と A0 にも写すので、3 つとも同じ形）。リポジトリのテストは変えていない。

| 場面 | (1) B/A | (1) B/A0 | (1) A/A の組の比 | (2) B/A | (2) B/A0 | (2) A/A の組の比 |
|:---|:---|:---|:---|:---|:---|:---|
| S1 | 0.989 | 0.825 | 0.998, 1.049, 0.993 | 0.994 | 0.892 | 0.965, 1.024, 0.989 |
| S2 | 0.971 | 0.937 | 1.037, 0.927, 1.101 | 0.908 | 0.984 | 0.830, 1.079, 1.024 |
| S3 | 0.870 | 1.499 | 1.064, 0.841, 1.098 | 0.874 | 1.529 | 0.895, 1.107, 1.060 |
| S4 | 0.916 | 1.456 | 1.037, 0.870, 1.051 | 0.882 | 1.696 | 0.807, 1.178, 0.913 |
| S5 | 0.950 | 0.306 | 1.025, 0.995, 1.051 | 0.925 | 0.312 | 0.929, 1.002, 0.993 |
| S6 | 0.965 | 0.042 | 1.127, 0.902, 1.070 | 0.881 | 0.044 | 1.025, 0.984, 0.997 |
| S7 | 0.927 | 0.004 | 0.956, 0.963, 1.113 | 0.865 | 0.004 | 0.926, 1.023, 0.957 |

B/A は 7 場面とも 1 を下回ったが、A/A の組の比の揺れ（0.81〜1.18）の中に収まり、速くなったとは言えない。1 件ごとの送受信の経路で段 4a が変えたのは、`invoke` が `Yield` を決めるために見る表が 3 つから 1 つになったこと、実行のあとの取り置きの見回りが数の比較 1 回であること、失敗したメッセージの送り手を消す代入 1 回である。条件 1 の数え上げ（`stage3` の S1、testkit の回し方、S4）は、生成を数える範囲の外に出すと、段 3 と同じ値（1 件ごとの Arc の複製と原子の増分）に一致した。B/A0 の S3 と S4 は段 3 の 11.11.14 と同じ理由（1 件ごとのロックの区間）で、段 4a の差ではない。

### 11.13 段 4b で決めること（[Issue #254](https://github.com/fraktor-io/fraktor-rs/issues/254)）

段 4b の前提（この節に入れると前提の一覧）：

1. **`Kill` を積む列**：通常のメッセージの列（対象のメールボックス）。system message の列には積まない。送り手の側は、`Kill` が普通の
   メッセージなので `ActorRef.tell`（`ActorRef.scala:139` の `tell` → `!`）から `Dispatch.sendMessage`（`dungeon/Dispatch.scala:172-179`
   の `dispatcher.dispatch(this, msgToDispatch)`）で対象のメールボックスに積まれる（system message の `sendSystemMessage` は
   `:226-228` で別の口である）。受け手の側は `invoke` が `AutoReceivedMessage` として `autoReceiveMessage` に渡し
   （`ActorCell.scala:573-574`）、`:594` の `case Kill => throw ActorKilledException("Kill")` で失敗になる。11.13.1 の表と
   11.13.3 の `Kill` の行
2. **`Escalate` は panic で表す**：`Directive` に `Escalate` を足さず、decider の panic を `handleInvokeFailure` に渡す。
   `Resume` の判断も足さない。公開 API（`Directive`）は変えない（11.13.4）
3. **`mark_dying`（親の表の子の行を「停止を頼んだ子」にする）を書く実行**：
   - 原典：`toDie` を書くのは、親の `Children.stop` の `shallDie`（`dungeon/Children.scala:132-145`）だけである。`:133` の
     `childrenRefs.getByRef(actor).isDefined` で、止める相手が自分の子のときにだけ書くので、書くのはいつも親自身の実行である（親が
     自分の子を止める `context.stop(child)`、`terminate` と `faultCreate` の `children foreach stop`、既定の `preRestart`、判断の
     Stop）。自分を止める子（`context.stop(self)`）、自分の子でないアクターを止めるアクター、`system.stop` で止めるトップレベルで
     ないアクター（`ActorSystem.scala:970-979`。`:977` は `actor.stop()` だけ）は `toDie` に入らない。`post_restart` の失敗は、親の
     判断の Stop を経て親が書く（`dungeon/FaultHandling.scala:298-302`）
   - 644ba80 の本番：`Executor::stop`（`executor_value.rs:2205-2220`。印は `:2215`）が、呼び手を問わず、止まるアクターの親の表に
     印を付ける。呼び手は、親の実行（`ActorContext::stop` で自分の子を止める、`stop_children_and_wait` の `:2181-2187`、
     `apply_directive` の Stop）のほかに、止まるアクター自身の実行（`ActorContext::stop`、`actor_context.rs:575-577` は相手を選ばない）、
     ほかのアクターの実行（自分の子でないアクターを止める `ActorContext::stop`）、実行の外（`ActorSystem::stop` の
     `actor_system_value.rs:419`、`WeakActorSystem::stop` の `weak_actor_system.rs:236`）である。`finish_recreate` の `post_restart` の
     失敗の枝（`:4017-4026`。印は `:4022`）は、止まるアクター自身の実行で印を付ける。`handle_terminate`（`:2229-2241`）は印を
     付けない。親が自分の子を止めるときは原典と同じである
   - **原典と違う**：親でない呼び手の停止にも印が付く。そのうち、ほかのアクターの実行と実行の外からの書き込みは、11.13.4 の
     規則 1（行を書くのは親の実行か、その行の子自身の実行だけ）にも反する。見える差は、子を残す `pre_restart` の再起動で、親が、
     親でない呼び手に止められた子を待つことである（PR #300 の設計の直し 2 回目で 644ba80 に観測を足して実測：`g` の子 `x` を
     `system.stop` で止め、`x` が自分の子 `y` を待つ間に `g` が失敗して子を残す `pre_restart` で再起動すると、記録は
     `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart` で、`g` は `x` を待った）。原典の `g` は `x` を待たない：
     `toDie` が空なので `faultRecreate` の `:114` がその場で `finishRecreate` に進み、`g:post_restart` は `g:pre_restart` の直後に来る。
     生き残りとして `x` に送る `Recreate` は、`x` が自分の子を待つ間なら `faultRecreate` の `isNormal` が偽の枝（`faultResume(null)`）に
     届き、閉じていれば dead letters に行く。**直すのは [#347](https://github.com/fraktor-io/fraktor-rs/issues/347)**（PR #300 の設計の直し 2 回目の報告で運用担当に上げ、立った。設計は 11.13.23）。`post_restart` の失敗の印は、**直すのは #301**（親の判断にすれば、印は親の Stop が付ける）。
     どちらの差も main からあり（main の `stop` も呼び手を問わず印を付ける）、#300 で入ったものではない
   - **Quint は、親でない呼び手の停止については原典の側にある**：`actor_termination.qnt` の `toDie` を書くのは親の 1 手だけ
     （`handleTerminate`、`faultCreate`、`restartActor`）で、`stop` の動作は `Terminate` を積むだけで `toDie` を書かない。`stop` は
     `system.stop` と `context.stop` の両方に当たるので、**親が `receive` の中で自分の子を止める形（原典は `shallDie` で印を付ける）は
     モデルに無い**（`stop` で表すと、原典と違って印が付かない）。親が子を止めて印を付ける形は、子を止める `pre_restart`
     （`restartActor` の `stopKids`）、`Terminate`、`faultCreate` の 3 つだけである。上の差は Quint の外にある（あとで：11.13.23 で、
     判断の Stop も印を付ける形に直し、親でない呼び手の停止を待たないことを不変条件 `restartWaitsForWhatTheParentStopped` にした）。段 5 の実行の重なり（どの実行が書くか）も Quint では表さない（1 手で 1 アクターの 1 通）。単体テストで
     確かめる（11.13.12）
4. **失敗の sender を子のセルへ移す時点**：失敗を起こした実行の中で、11.13.3 の 1 の直後に 1 回だけ書く。`receive` の失敗、
   `Kill`、開始の失敗の 3 つが書く。decider の panic では書かない（11.13.2）。`ActorContext::sender` の公開 doc は意味を変えない
   （失敗した実行の `receive` の中と、`pre_restart`／`post_stop` の側で読む値は同じで、持ち主だけが子のセルに移る）

段 4b の設計の差分である。実装の前に、実装と別の系統の設計の独立レビューを通す（§6 の冒頭）。扱うのは、§6 の段 4b の行
（Failed、Suspend、Resume、Recreate、all-for-one）、#254 の完了条件の回復の重なりの深さ 1 の 2 件、段 4a のレビューから回した
3 点（#254 のコメント：子を待つ間の `Recreate` の取り置き、all-for-one のインスタンスの無い兄弟、`Kill` の行の書き足し）、
11.12.18 で 4b に回した差である。原典は `dungeon/FaultHandling.scala`、`ActorCell.scala` の `systemInvoke`、
`dispatch/sysmsg/SystemMessage.scala`、`FaultHandling.scala`（`SupervisorStrategy`、`OneForOneStrategy`、`AllForOneStrategy`）、
`dungeon/Dispatch.scala`、`dungeon/Children.scala` である（Pekko v2.0.0）。

**オーナー決定（2026-11-27）：D4b-1 は A**。原典の `finishRecreate` は、再起動したアクターが残した子（`pre_restart` で止めなかった
子）のすべてに `Recreate` を送り、子も再起動する（`FaultHandling.scala:278-300` の `survivors`）。失敗したアクターの子は、判断が
出るまで suspend される（`handleInvokeFailure` の `suspendChildren`、`faultSuspend`）。fraktor は段 3 からどちらも行わない（残した子を
再起動するのは `Kill` のときだけで、子は suspend しない）。段 4b は、両方を原典どおりに入れる（11.13.6、11.13.7）。

これにより、#254 の完了条件で「書き換えずに通す」とした `repeated_child_recovery_failures_do_not_nest_parent_recovery`
（`executor_value_test.rs`）のうち、親が `pre_restart` で残した子 `healthy` が親の再起動のあとも作り直されないことを確かめる 2 つの
assert（`run_recovery` の `healthy_creations == 1` と、再起動のあとの値が 1 であること。`:519-520`）が、原典の振る舞いと合わなくなる。
オーナーは、2026-11-26 の決定の「書き換えずに深さ 1 のまま通す」を、深さ 1 の assert に限ると読み直した。深さ 1 の assert は書き換えず、
`healthy` の 2 つの assert は、原典より強い前提（親が再起動しても残した子は作り直されない）に頼っているので、triage へ差し戻す。
テストの担当（Opus）が、原典の振る舞い（`healthy` は親の再起動のたびに作り直される）を確かめる形に直す（#254 と #251 に記録）。
深さ 1 の流れは 11.13.10 にある。

決める前に比べた形（記録として残す）：

| 選択肢 | 中身 | 結果 |
|:---|:---|:---|
| A（採った） | 原典どおり、子の suspend と残した子の再起動を入れる。`healthy` の 2 つの assert は triage へ差し戻す。深さ 1 の assert は書き換えない | 原典の意味論になる |
| B（採らなかった） | 段 4a と同じく、子を suspend せず、残した子は `Kill` のときだけ再起動する | `run_recovery` は書き換えずに通るが、原典との差（失敗したアクターの子が判断の前に通常のメッセージを処理する。残した子が再起動しない）が残り、`docs/guides/porting-rules.md` の「作りのずれは直す」から外れる |

Quint では、A の形で不変条件 `noReceiveUnderAFailedParent` が成り立ち、子を suspend しない形（負の対照 `NoSuspendChildren`。
B の半分）では成り立たない。子を suspend して、残した子を再起動しない形（負の対照 `NoSurvivorRecreate`）では、子が suspend された
まま残る（`settledMeansResumed`。11.13.11）。2 つは対で、片方だけを入れることはできない。

**変えないこと**：DeathWatch と終了の通知の表、stash、`stop_and_reply` の返事は、実行器の表のまま（段 4c）。`MailboxCell::Env`
は `Executor` のままで、`ActorContext` の `&mut Executor` も残す（段 4 の終わりで外す）。システムの終了（`stop_all`、T6〜T8）は
今のまま（段 6）。dispatcher は手で回す 1 スレッドのものだけ（複数スレッドは段 5）。閉じたメールボックスの system message を
捨てる扱い（11.12.3）も今のまま（段 4c）。`post_restart` の失敗でアクターを止める扱い（11.12.5 の後半の失敗の行）も、止めるという
結果は今のまま（11.13.15）。ただし、止める手順は、列の末尾に `Terminate` を積む今の形から、その実行の中で `Terminate` の処理を
行う形に変える。取り置き（11.13.8）を入れると、末尾に積む形では、取っておいた `Recreate` や `Failed` が `Terminate` より先に
処理されるからである（11.13.6）。

#### 11.13.1 形の全体

| 項目 | 今（段 4a、main `174052c`） | 段 4b |
|:---|:---|:---|
| 失敗の記録 | `after_run` の 1 枠に記録し、実行が返ってから実行器が判断する（`finish_run` の `decide`） | 失敗した実行の中で、原典の `handleInvokeFailure` を行う。自分を suspend し、子に `Suspend` を送り、親の列に `Failed` を積む（11.13.3）。`after_run` は消える |
| `Kill` を積む列 | 通常のメッセージとして対象のメールボックスに積み、実行器が `handle_kill` で判断する | 送り手は通常のメッセージの列に積む（`ActorRef.tell` → `Dispatch.sendMessage`、`dungeon/Dispatch.scala:172-179`。system message の `sendSystemMessage` は `:226-228` で別の口）。受け手は `AutoReceivedMessage` として `autoReceiveMessage` が `throw ActorKilledException("Kill")` で失敗にする（`ActorCell.scala:573-574`、`:594`）。対象の失敗は親の system message の列に `Failed` を積む（11.13.3） |
| 判断 | 実行器が行う。親が suspend されていれば `ParentEntry.held` に取っておき、`release_held_failures` が見回って解く | 親の実行が `Failed` を処理するときに行う（原典 `handleFailure`。11.13.4）。取り置きは、親の system message の取り置き（11.13.8） |
| 再起動 | 実行器が `restart_cell` で前半を回し、子を待てば後半を親の実行で回す | 子の列の `Recreate` を子の実行が処理する（原典 `faultRecreate`、`finishRecreate`。11.13.6） |
| 開始のやり直し | `Create` を送る（判断の済んだ印と、まだの印で 2 通目を捨てる） | `Recreate` を送る。インスタンスが無ければ `faultCreate` に落ちる。`Create` は生成の 1 通だけになる |
| 失敗したアクターの子 | suspend しない | `Suspend` で suspend する（原典の再帰の suspend。11.13.7） |
| suspend された親の下での子の生成 | 子は suspend されない | 子の `Create` のうしろに、親の suspend の数だけ `Suspend` を積む（原典 `Children.makeChild`、`Children.scala:340`。11.13.7） |
| 残した子（生き残り） | `Kill` のときだけ、後半が同期に再起動する | どの失敗でも、後半が `Recreate` を送る（11.13.6） |
| decider の panic | `pending_decider_failures`、`fail_supervisor`、`apply_supervisor_failure`、`resume_after_restart` | 親の実行の中の、親自身の `handleInvokeFailure`（原典の Escalate と、`handleFailure` が投げた場合。11.13.4）。失敗した子は、親の再起動の後半から生き残りとして `Recreate` を受ける |
| all-for-one | `apply_all_for_one`。子を待つ兄弟を飛ばし、作られていない兄弟は最初の `Create` に任せる | 兄弟のすべてに `Suspend` と `Recreate` を送る（原典 `restartChild(suspendFirst = true)`。11.13.5） |
| 子を待つ間に届く system message | 取っておく仕組みは無い（届く経路を作らない） | 原典の `shouldStash` で取っておき、状態が下がったら列の残りより先に処理する（11.13.8） |
| `post_restart` の失敗の停止 | 列の末尾に `Terminate` を積む（`self.stop`） | その実行の中で `Terminate` を処理する（11.13.6） |
| suspend の数を変える場所 | 再起動の前半の始めに実行器が変える（I4 の例外。11.12.5） | 自分の実行の中だけ（I4 を満たす） |
| `Next::Yield` | 失敗、`Kill`、`pending_decider_failures` で返す | 返さない。suspend されたメールボックスは、もともと通常のメッセージを取らない（11.13.3） |
| 再起動の回数（`RestartHistory`） | 子のセルが持つ。`Failure` が失敗の時点の回数を写す | 親の表の子の記録（原典 `ChildRestartStats`）が持つ（11.13.4） |
| `SystemMessage` | 4 種類（`Create`、`Resume`、`Terminate`、`ChildTerminated`） | 7 種類（`Suspend`、`Recreate`、`Failed` を足す。`Resume` は原因の有無を持つ。11.13.2） |
| Quint | `actor_termination.qnt` の `decide`（実行器の判断） | `actor_termination.qnt` の `decide` を消し、`Failed`、`Suspend`、`Resume`、`Recreate` と取り置きを書く（11.13.11） |

消すもの：`after_run`、`finish_run` の `decide` と `release_held_failures`、`ParentEntry.held`、`held_failures`、
`take_releasable_failure`、`ParentEntry.resume_after_restart`、`apply_decision` と `restart_child` の実行器の経路、`restart_cell` の
`suspend_first`、`pending_decider_failures`、`finish_boundary`、`apply_pending_decider_failures`、`apply_supervisor_failure`、
`StartFailure` の `Undecided` と `Decided`（と `mark_start_failure_decided`）、`finish_recreate` の「`Kill` のときだけ」の分岐と
「判断の済んだ開始の失敗に `Create`」の分岐、`Failure` の `restart_count`、`own_strategy`、`strategy_inherited`、`sender`
（11.13.4）、`Mailbox::is_open_and_suspended` と `MailboxStatus::is_open_and_suspended`（4a の取り置きの判定だけが使う。読み口は
`suspend_count` と `is_suspended` に置き換える。11.13.8）。`Next` は、`Yield` を返す口が無くなるので、
`MailboxCell::invoke` の戻りごと消すか、実装で決める（使わない枝を抑制では残さない）。

#### 11.13.2 `SystemMessage` の形

| 種類 | 中身 | 送り手 | 原典 |
|:---|:---|:---|:---|
| `Create` | なし | 生成（11.12.2） | `Create(None)` |
| `Terminate` | なし | 停止の口（11.12.3） | `Terminate()` |
| `ChildTerminated { child }` | 子の `ActorRef` | 子の finishTerminate（11.12.4） | `DeathWatchNotification` の親の分 |
| `Suspend` | なし | 失敗したアクター（子へ）、`faultSuspend`（子へ）、all-for-one（兄弟へ）、生成（suspend された親の下の子へ、親の suspend の数だけ。11.13.7） | `Suspend()`（`StashWhenWaitingForChildren`） |
| `Resume { caused_by_failure: bool }` | 失敗への答えか | `faultResume`（子へ）、メールボックスの無い親の decider の panic（11.13.4） | `Resume(causedByFailure)`（`StashWhenWaitingForChildren`） |
| `Recreate { cause: RestartCause }` | 再起動の原因（今の `RestartCause`） | 判断の Restart、all-for-one、`finishRecreate`（生き残りへ） | `Recreate(cause)`（`StashWhenWaitingForChildren`） |
| `Failed(Failure)` | 失敗した子の `ActorRef`（id と世代）、種類（`FailureKind`）、原因の名前と文 | 失敗したアクター（親へ） | `Failed(child, cause, uid)`（`StashWhenFailed`、`StashWhenWaitingForChildren`） |

`Failure` は、今の構造体から、判断に要らなくなる 4 つ（`restart_count`、`own_strategy`、`strategy_inherited`、`sender`）を外した形に
する。再起動の回数と子の戦略は親の表から読み（11.13.4）、失敗したメッセージの送り手は子のセルが持つ（11.12.3 の「失敗した
メッセージの送り手」。原典の `currentMessage` と同じく、失敗した子の側にある）。移す時点は、**失敗を起こした実行の中で、
11.13.3 の 1 の直後（セルを suspend する前後、`Failed` を親の列に積む前）**に 1 回だけ書く。失敗の種類ごとに、書くのは
`receive` の失敗（`invoke`）と `Kill`（`invoke`）、開始の失敗（`create_now`）の 3 つで、いずれもその実行の `envelope.sender` を
子のセルの `failed_sender` に写す（開始の失敗の分は #311 で外した。原典の `failActor` は `currentMessage` を `null` にする。11.13.22。`pre_restart` と `post_stop` が `sender()` で読む。今の `finish_terminate` の `post_stop` の
`failed_sender` と `sender()` の doc はこのフィールドを読む形に読み替える）。child の `Failed` の判断で decider が panic した
場合は移さない（張本人は子で、親のセルの `sender()` は変わらない。11.13.4 の 1〜4）。`Failed` は、11.12.9 の決まりどおり、送り始める
この段で enum に足す。`Watch`、`Unwatch`、`DeathWatchNotification` は段 4c、`Supervise` は足さない（11.12.9）。

#### 11.13.3 失敗（`handleInvokeFailure`）

失敗は、失敗した実行の中で、原典の `handleInvokeFailure`（`FaultHandling.scala:215-245`）の順に処理する。

1. 自分のメールボックスを suspend する（1 回）
2. 返事を待つ失敗がまだ無ければ（原典 `isFailed` が偽）、「失敗の張本人」（原典 `perpetrator`）をセルに記録する。張本人は、
   自分の失敗なら自分、子の `Failed` の判断で decider が panic したなら（11.13.4）その子である
3. 親の表の子のすべてに `Suspend` を送る。ただし、2 で張本人に子を記録したときは、その子には送らない（その子は自分の失敗で
   suspend されている）。外すのは**この回の 2 で記録した子だけ**である。返事を待つ失敗がもうあるとき（2 を飛ばしたとき）は、前に
   記録した張本人の子も含めて、子のすべてに送る（下の「失敗中にもう一度失敗したとき」）
4. 親の列に `Failed` を積む。メールボックスの無い親（ガーディアン、function ref）は、その場で判断する（11.13.4）

失敗の種類と、その場所：

| 失敗 | 場所 | 今との違い |
|:---|:---|:---|
| `receive` の失敗（catcher の下） | `invoke` | `after_run` に記録して `Yield` を返す代わりに、上の 1〜4 を行い、`Continue` を返す。suspend されたメールボックスは、次の通常のメッセージを取らない（I4、`mailbox_scheduling.qnt` の `noInvokeWhileSuspended`） |
| `Kill` | `invoke`（対象の通常のメッセージの列） | 同じ。`FailureKind::Killed`。原典の `Kill` は通常のメッセージで、送り手の `ActorRef.tell`（`ActorRef.scala:139`）が `Dispatch.sendMessage`（`dungeon/Dispatch.scala:172-179`）で対象のメールボックスに積み、受け手の `invoke` の `autoReceiveMessage` が `ActorKilledException` を投げる（`ActorCell.scala:573-574`、`:594`）。`Suspend`、`Resume`、`Recreate`、`Failed` と違って system message ではない（`sendSystemMessage` は `dungeon/Dispatch.scala:226-228` の別の口）ので、取り置き（11.13.8）の対象にもならない。通常のメッセージの列に積むのは、送り手（`ActorRef::tell` の `Kill`）と、`stop_and_reply` の対象の `self` だけで、親は積まない。対象が `Kill` を処理して失敗を起こし、親の列に `Failed` を積む |
| 開始の失敗（`Create` と、やり直しの `create`） | `create_now` | 同じ。`FailureKind::Initialization`。「開始に失敗した」の印は残す（インスタンスが無いことの印。判断が済んだかの区別は消す） |
| decider の panic | 親の実行の `Failed` の処理 | 親の 1〜4。張本人はその子（11.13.4） |
| 子の終了のフックの失敗 | 親の実行の `ChildTerminated` の処理 | 今は publish だけ（11.12.4 の 2）。原典どおり、publish のあとに 1〜4 を行う（`FaultHandling.scala:327-339` の `handleInvokeFailure(Nil, e)`。`FailureKind::MessageHandling`）。停止中の親での子の生成の拒否も同じ。publish は 2 回になり、2 つは原因の文が違う（下） |

子の終了のフックの失敗の 2 回の publish（原典 `FaultHandling.scala:337-338`）：

| 回 | 出す場所 | 原因の名前と文 | 原典 |
|:---|:---|:---|:---|
| 1 回目 | このアクターの実行。このアクターの path | 今のまま、`IllegalStateException` の「handleChildTerminated failed」（`HANDLE_CHILD_TERMINATED_FAILED_MESSAGE`） | `publish(Error(e, self.path, clazz(actor), "handleChildTerminated failed"))` |
| 2 回目 | 親の親の実行の `Failed` の判断（11.13.4 の 2）。失敗した子（このアクター）の path | `Failed` に載せた元の失敗のまま。子の生成の拒否なら `IllegalStateException` の「cannot create children while terminating or terminated」（`TERMINATED_MESSAGE`）、フックの panic なら `RuntimeException` と panic の文 | `logFailure` の `Error(cause, child.path, …, cause.getMessage)` |

2 回目に「handleChildTerminated failed」を載せてはいけない。移植した Pekko の Spec（`supervisor_misc_spec.rs` の
`EventFilter::typed("IllegalStateException").with_message("handleChildTerminated failed")`、原典 `SupervisorMiscSpec.scala:160` の
`occurrences = 1`）と、`actor_system_value_test.rs` の同じ組の数え方は、文で 1 回目だけを数えるので、この形で 1 回のまま通る。

1 つの実行で 2 度失敗しても（失敗したあとの system message の処理がまた失敗するなど）、そのたびに 1〜4 を行う。suspend は
2 回、`Failed` も 2 通で、親はそれぞれを判断する。4a の「1 つの実行で記録される失敗は高々 1 件」（11.12.8）は、`after_run` の
1 枠のための決まりで、この段で要らなくなる。`stop_and_reply` の返事が記録されているときは、今と同じく判断を当てない
（`Terminate` が積まれている。11.12.3）。

**失敗中にもう一度失敗したとき**（返事を待つ失敗があるうちの、2 度目の 1〜4）：原典の `handleInvokeFailure`
（`dungeon/FaultHandling.scala:215-234`）は、`suspendChildren` から外す子（`skip`）を `:220-224` で決める。

- `:221`：処理中のメッセージが子の `Failed` で、まだ失敗していない（`!isFailed`）なら、`setFailed(child)` してその子だけを外す
- `:222`：まだ失敗していなければ、`setFailed(self)` して、外す子は無し
- `:223`：**もう失敗している（`isFailed`、`:73`）なら、外す子は無し**（`case _ => Set.empty`）。`setFailed` も呼ばないので、前の
  張本人の記録はそのまま残る

`:225` の `suspendChildren(exceptFor = skip ++ childrenNotToSuspend)` は、`Children.suspendChildren`（`dungeon/Children.scala:209-214`）で
`exceptFor` にない子のすべてに `suspend()` を送る。つまり 2 度目の失敗では、前の失敗で外した張本人の子にも `Suspend` が届く。
こう振る舞う：

- 1 度目の失敗（親 p の decider が子 c の `Failed` で panic）では c を外し、p のほかの子に `Suspend` を送る。c の suspend は c 自身の
  失敗の 1 つ
- 2 度目の失敗（たとえば、失敗中の p が `ChildTerminated` を処理して子の終了のフックが panic する）では、c にも `Suspend` を送る。
  c の suspend は 2 つになる。p は `Failed(p)` を 2 通、親に送る
- p の親が 2 通とも Restart にすると、p は 2 回再起動し、p の後半（`finishRecreate`、`:293-294`）は生き残りの c に `Recreate` を 2 回
  送る。c の 2 つの suspend は、この 2 通の `Recreate` と 1 つずつ対になる（11.13.6 の最後の段落）。2 通目の `Recreate` まで、c は
  suspend されたままで、通常のメッセージを取らない（原典はコードの読み。実測していない）

Quint の `failActor`（`actor_termination.qnt:371-380`）も同じ形である：`first = a.failed == ""` のときだけ張本人を `skip` に入れ、
2 度目は `skip` が空で、子のすべてに `Suspend` を送る。

**65c9ee1 の本番は、ここが原典と違っていた**（PR #300 のマージの前の読みの 2。main からの退行）：`handle_invoke_failure` が
記録済みの張本人を読み、2 度目の失敗でも前の張本人の子を外していたため、c の suspend は 1 つのまま 2 通の `Recreate` を受け、
2 通目は suspend されていない c に届いた。PR #300（squash `ff3b742`）でマージ済みの本番修正で原典どおりに直した：外すのは、
この回で張本人を記録したときだけである。既存試験 `a_second_failure_while_failed_suspends_the_first_perpetrator_too`
（`stage4b_tests/recreate_test.rs`）が、c の 2 つの suspend が p の 2 回の再起動の `Recreate` と 1 つずつ対になり、c が
2 通目の `Recreate` まで通常のメッセージを取らず、最後に `m` と `ping` を処理することを確かめる。テストは 11.13.18 の 9。

#### 11.13.4 判断（親の実行の中の `Failed`）

親の実行が `Failed` を処理するとき（原典 `handleFailure`、`FaultHandling.scala:305-325`）：

1. 失敗した子が、親の表に、`Failed` の `ActorRef`（id と世代）と同じ登録で残っているときだけ判断する。ほかは捨てる（原典の
   「dropping Failed from unknown child」「from old child」。11.12.6 の照合を、取り置きの解放から `Failed` の処理へ移す）
2. 失敗を publish する（今の `publish_child_failure`）
3. 戦略を決める。下の「生成のときの戦略と親の戦略の優先（#350）」の規則による：生成のときに戦略を渡された子は、その戦略
   （親の表の子の記録に置く。下）で判断し、渡されなかった子は、親のアクターの `supervisor_strategy`（`ParentEntry.strategy`）で判断する。
   判断する親がトップレベルのときは #300 の形（同じ節）。decider を catcher で包んで回す（今の
   `decide_catching`）。**失敗した子が自分の子に当てる
   戦略（その子の `Actor::supervisor_strategy`。その子の `ParentEntry.strategy`）は、その子自身の失敗の判断に使わない**（下の
   「判断するのは親の戦略だけ」）
4. 判断を当てる

| 判断 | one-for-one | all-for-one |
|:---|:---|:---|
| Restart（許された） | 子に `Recreate` を送る（`restartChild(suspendFirst = false)`） | 11.13.5 |
| Restart（回数を超えた）、Stop | 子に `Terminate` を送る | 子のすべてに `Terminate` を送る |
| decider の panic | 親の失敗にする（11.13.3 の 1〜4。張本人はその子）。子は suspend のまま待つ | 同じ |

#349 の専用 run は、許可切れのときにガーディアンが p を停止する経路と、all-for-one の親が両子に停止を要求する経路を通る。キューと終了状態の観測点は 11.13.17 (b) の追試表に示す。

**`Escalate` は panic で表す**：原典の `Directive` は `Restart`、`Stop`、`Resume`、`Escalate` の 4 つで、`Escalate` は
`handleFailure`（`dungeon/FaultHandling.scala:305-325`）の `:314` の `if (!handleFailure(...)) throw f.cause` で親を失敗させる
（`actor/FaultHandling.scala:385-387` の `Escalate` の `processFailure` が偽を返す）。fraktor の `Directive`（`supervision/directive.rs`）は
`Restart` と `Stop` だけで、`Resume` と `Escalate` は持たない。段 4b は、**`Escalate`（と `Resume` の判断）を `Directive` に足さず、
decider が panic したことを `Escalate` の代わりにする**。`decide_catching`（`executor_value.rs:3116-3135`。panic を捕まえるのは `:3127` の `catcher.run`、`RunOutcome::Failed` を
`Err(message)` にするのは `:3132`）が panic を捕まえ、
親の `handleInvokeFailure`（11.13.3 の 1〜4）に張本人を子として渡す。これは原典の `throw f.cause` が `systemInvoke` の catcher
（`ActorCell.scala:542-544`）で捕まり、親の `handleInvokeFailure` に届くのと同じ形である。`Resume` の判断が無いので、
`Resume` を送るのは、function ref の親の decider の panic の後だけである（11.13.7）。`/user`（ガーディアン）の decider の panic は、
原典の `/user` の Escalate と同じく `/user` の失敗になり、系が終わる（#335 で直した形。11.13.21）。`Directive` に
`Escalate` を足すのは #301 の後の話で、段 4b では公開 API を変えない。

decider の panic のあとの子は、親の判断の効果で決まる。親が再起動され、親の `pre_restart` がその子を止めなければ（既定の
`pre_restart` は子をすべて止める）、親の後半が生き残りの子に `Recreate` を送り（11.13.6）、子は再起動されるか（インスタンスが
あれば）、開始をやり直す（無ければ）。親が止まるか、`pre_restart` が子を止めれば、子は `Terminate` で止まる。これで、
4a の `resume_after_restart`（後半の終わりに `Resume` を送る）と、「判断の済んだ開始の失敗に `Create`」の 2 つの経路が、原典の
1 つの経路（生き残りの `Recreate`）になる。

**判断するのは親の戦略だけ（[#319](https://github.com/fraktor-io/fraktor-rs/issues/319)・[#332](https://github.com/fraktor-io/fraktor-rs/issues/332)。c6a52e7 の直し）**：

ここで「親の戦略」と言うのは、判断する親が子に当てる戦略である。fraktor では、生成のときに子へ渡す戦略も、それに含む。生成のときの戦略は、
Pekko で親が `supervisorStrategy` を override することの代わりである（下の「生成のときの戦略と親の戦略の優先（#350）」）。この節で
退けるのは、**失敗した子が自分の子に当てる戦略**を、その子自身の失敗の判断に使うことだけである。

原典の行：

- 子の失敗を判断するのは、親のインスタンスの `supervisorStrategy` だけである（`dungeon/FaultHandling.scala:313-314` の
  `actor.supervisorStrategy.handleFailure(this, f.child, …)`。`actor` は判断する親自身）。失敗した子の `supervisorStrategy` は、
  その子の子の失敗にだけ使われ、その子自身の失敗には使われない
- トップレベルのアクター（`/user` の子）の失敗を判断するのは `/user` の戦略である。`/user` は
  `Props(classOf[Guardian], guardianStrategy)`（`ActorRefProvider.scala:580`）で作られ、`guardianStrategy`（`:534`）は config の
  `guardian-supervisor-strategy` から作られる。既定の `DefaultSupervisorStrategy.create` は `SupervisorStrategy.defaultStrategy` を返し
  （`actor/FaultHandling.scala:98-100`）、その decider（`:218-223`）は `Exception` に `Restart` を返す
- `handleInvokeFailure` は、どの失敗でも親に `Failed` を送る（`dungeon/FaultHandling.scala:226-234`）。知らせない枝は無い

c6a52e7 のずれ（2 つ。どちらも原典に無い）：

1. `choose_decision` は、all-for-one の戦略が判断せず（890918a の `executor_value.rs:3656-3666` の早い戻りを通らず）、判断する親の
   戦略に独自の decider が無く、失敗した子の失敗が escalation でない（`:3673` の `!inputs.escalation`。子の張本人が子自身）とき、
   **失敗した子が自分の子に当てる戦略**（`DecisionInputs.own_strategy`。中身は `parent_entry(&failure.child).strategy`）の decider で、
   その子自身の失敗を判断する（`:3672-3678`）。トップレベルのアクターでは、`inline_decide` が同じものを渡す（`:3583`）。escalation の
   失敗では、この枝を飛ばして生成のときの戦略の decider に進む（下の `speaks`）。644ba80 では、この枝ごと消えた
2. その decider が panic し、判断したアクターに親が無いと、`handle_failed` が `tell_parent = false` にし（`:3560`）、
   `handle_invoke_failure` が親に知らせずに返る（`:3522-3524`）。判断したアクターは、自分と子を suspend したまま、来ない答えを待つ

見える差（PR #300 の設計の読み切り、890918a で実測。原典と main はどちらも同じ側）：

- 失敗する親 `parent` が、自分の子のために panic する decider を持つ。`parent` の失敗でその decider が回って panic し、判断した
  トップレベルのアクター、`parent`、`child` の 3 つが suspend のまま二度と動かない（記録は `["child:pre_start"]` だけで、suspend の
  数は `[1, 1, 1]`）。`stage4b_tests.rs` の `a_message_to_a_child_under_a_failed_parent_waits_for_the_decision` は、この止まり方で通っている
- 自分の子のために `Stop` を返す decider を持つトップレベルのアクターが、自分の失敗で止まる。main と原典では再起動する
  （`top:pre_restart`、`top:post_restart`）

正しい振る舞い（原典どおり）：

- **decider の panic のとき**：親 P の戦略の decider が子 C の `Failed` で panic すると、P の失敗になる（11.13.3 の 1〜4。張本人は C。
  C には `Suspend` を送らず、P のほかの子に送る）。P は**いつも**親に知らせる。P の親がメールボックスを持てば、その列に `Failed(P)` を
  積む。P がトップレベルなら、ガーディアンがその場で判断する（下の「メールボックスの無い親」）。P の失敗を判断するのは P の親の
  戦略（P が生成のときに戦略を渡されていれば、その戦略。下の「生成のときの戦略と親の戦略の優先（#350）」。
  トップレベルなら `/user` の戦略。#335 で直した形。下の行と 11.13.21）で、
  panic した decider を持つ P 自身の戦略は使わない。既定の戦略なら `Restart` で、P は再起動される。P の `pre_restart` が子を止め
  なければ、P の後半が生き残りの子（C を含む）に `Recreate` を送る（11.13.6）。上の 1 本目のテストの筋書きなら、`parent` が
  再起動し、`child` も再起動して、`ping` は `child:post_restart` のあとで 1 回処理される
- **トップレベルのアクター T が、自分の子のために `Stop` を返す decider を持つとき**：T 自身の失敗は、ガーディアンが `/user` の
  戦略で判断する（#335 で直した形。11.13.21。直す前は、T の生成のときの戦略 `spawn_at(..., SupervisorStrategy::default_strategy(), ...)`、
  644ba80 の `executor_value.rs:1527`、`:1888` で判断していた）。既定の `/user` の戦略は `default_strategy`（原典の `/user` の
  `defaultStrategy` に当たる）なので、`Restart` になる。T の decider は、T の子の失敗にだけ効く
- **この `Restart` は、原典では `guardian-supervisor-strategy` が既定のときだけである**：`/user` の戦略は config の
  `guardian-supervisor-strategy` から作られ（`ActorRefProvider.scala:534`）、既定の `DefaultSupervisorStrategy` なら `defaultStrategy`
  （`Restart`）になる。`StoppingSupervisorStrategy` にすると、トップレベルのアクターは自分の失敗で止まる（`ActorSystemSpec.scala:353-374`
  の「allow configuration of guardian supervisor strategy」）。**直した形（#335。11.13.21）**：`ActorSystemSetup` の
  `GuardianSupervisorStrategy`（既定は `default_strategy`）が `/user` の戦略になり、トップレベルのアクターの失敗は、生成のときの
  `default_strategy` でなく、この戦略で判断する（`inline_decide` の親の無い入力の `governing`）。#332 の red の期待（止まらずに
  再起動する）は、既定の設定のときのものである

実装の担当が直すところ（直す前の行は 890918a の `executor_value.rs`、直したあとの行は 644ba80 の同じファイル。テストは別の担当）。
644ba80（「decide a failure with the parent strategy only」）で、表の直しはすべて入った：

| 場所（890918a の行） | 直し | 644ba80 の形 |
|:---|:---|:---|
| `DecisionInputs.own_strategy`（`:294-295`） | フィールドを消す | 消えた。`DecisionInputs` は `:290-304`（`governing`、`spawn_strategy`、`count`、`escalation`、`parent_not_top`） |
| `decision_inputs`（`:3621-3636`。`:3623` の `own_strategy`） | 失敗した子の `ParentEntry` を読まない。doc（`:3613-3614`）の「the strategy the child applies to its own children」も消す | `:3607-3615`。失敗した子の `ParentEntry` を読まない。doc の文も消えた |
| `inline_decide`（`:3577-3600`。`:3583` の `own_strategy`） | 同じく消す。親の無い子の入力は、生成のときの戦略（`cell.strategy()`）と回数と `escalation` になる | `:3565-3589`。親の無い子の入力は `:3569-3575`（`governing: None`、`spawn_strategy: Some(cell.strategy())`、回数、`escalation`、`parent_not_top: false`） |
| `choose_decision`（`:3655-3699`。`:3672-3678` の `own_strategy` の枝と、doc の `:3644-3647` の文） | 枝を消す。`Decision::DeciderPanicked` の `from_child_strategy`（`:313-316`）も消す | `:3631-3669`。枝は消え、`speaks` は `:3651`。`Decision::DeciderPanicked { message }`（`Decision` は `:307-314`） |
| `handle_failed`（`:3546-3566`。`:3558-3560` の `tell_parent`） | 消す。decider の panic は、いつも `handle_invoke_failure` で親に知らせる | `:3535-3554`。decider の panic は `:3547-3552` で、いつも `handle_invoke_failure` に渡す |
| `handle_invoke_failure`（`:3496-3533`。引数 `tell_parent`、`:3522-3524` の早い戻り、doc の `:3492-3495`） | 引数ごと消す | `:3489-3524`。引数と早い戻りは消え、`:3514` の `match cell.parent()` がいつも親に知らせる（親が無ければ `inline_decide`） |

これは、11.13.1 の「消すもの」に挙げた `own_strategy` を、`Failure` からだけでなく判断の入力からも消すことである。読み切りで
`own_strategy` の枝を止めて全体を流したとき、落ちたのは上の 1 本目のテストだけだった（ほかの lib と integration のテストは通った）。
生成のときの戦略の decider が判断に加わる条件（`choose_decision` の `speaks`、644ba80 の `:3651`。判断する親がさらに親を持つとき、
escalation のとき、開始の失敗のとき）は、この直しでは変えない。

**生成のときの戦略と親の戦略の優先（[#350](https://github.com/fraktor-io/fraktor-rs/issues/350)。オーナー決定、2026-11-28）**：

- 原典 classic には子ごとに渡す戦略が無く、親は戦略を 1 つしか持たない。子の失敗を判断するのは、いつも判断する親の
  `supervisorStrategy` である（`dungeon/FaultHandling.scala:313-314`。`Props` は戦略を持たない）。子によって戦略を変えたい親は、
  `supervisorStrategy` を override する。testkit の `childActorOf(props, strategy)` も、子に戦略を渡すのではなく、親（testActor）の
  `supervisorStrategy` に代入する（`TestKit.scala:131-134`。使う側は `TestProbeSpec.scala:68-87`。`Supervisor.scala:20` は
  `override val supervisorStrategy` を引数で受ける親）
- fraktor の `ActorContext::actor_of` で作った子は親の `Actor::supervisor_strategy` を受け継ぐ。
  `ActorContext::actor_of_with_strategy`、`WeakActorSystem::spawn_child`、`try_spawn_child` は子の生成時に戦略を明示する。
  どちらを優先するかは fraktor の公開 API の規則である。
- **規則**（`handle_failed`、`inline_decide`、`choose_decision`）：
  1. 判断する親のセルに親参照がある場合と、判断する親が function ref の場合は、明示した戦略だけで判断する。
     その戦略に独自の decider があれば使い、無ければその方針に従う。兄弟に及ぶかどうかもその戦略の all-for-one 指定で決まる。
  2. 子の生成時に戦略を指定しなければ、親の戦略で判断する。子自身の `supervisor_strategy` は、その子が作る子に適用する。
  3. 判断する親がシステムから生成されたトップレベルのアクター（セルに親参照が無い）なら、次の順に選ぶ。
     (a) all-for-one の戦略があれば、親の戦略、生成時の戦略の順で選ぶ。(b) 次に親の独自 decider を使う。
     (c) 子の初期化失敗か escalation なら、生成時の独自 decider を使う。(d) どれにも該当しなければ、
     生成時の戦略、親の戦略の順で方針だけを使う。どちらの戦略も無ければ既定の方針を使う。
     トップレベルのアクター**自身**の失敗は `/user` が判断する。システムから通常の方法で生成した場合は
     `/user` の戦略だけがある。`spawn_child` 等で `/user` を親に指定して戦略を明示した場合は、
     `/user` の戦略を親の戦略として (a)〜(d) を適用する（11.13.21）。

実測（2026-11-28。使い捨ての worktree で流し、repo には入れていない。記録は coordinator の memo `check-350-origin.md`）：

- #350 の red 3 本（11.13.18 の 8）は、main `18f6690`、`1515131`、c6a52e7 のどれでも 3 本とも落ち、落ち方（assert と left/right）も
  同じだった。3 本は、判断する親 `middle` をトップレベルのアクター `guardian` の下に置く。だから `parent_not_top` が真の枝だけを通り、
  #300 と main を区別しない
- 親がトップレベルの形のプローブ（親は既定の戦略、子には止める decider を渡して作る）は、main と `1515131` で落ち（decider が 1 回
  呼ばれた）、c6a52e7 で通った（呼ばれない）。トップレベルの親については、#300 の方が main より原典に近い（規則の 3）
- 3 本を通す本番の直し（使い捨て）を d35ca6d に当てると、main からある 19 本が落ちた（lib 15、`actor_life_cycle_spec.rs` 3、
  `fraktor-testkit` の `test_probe_spec.rs` 1）。19 本は、main でも `1515131` でも通る。19 本は「生成のときに渡した
  戦略で判断する」（規則の 1）の意味で書かれている

**読みの誤り**（直し 2 回目、51319c2）：コードを読んだだけで、生成のときの戦略を「親の戦略でない」と読み、`speaks` を「#300（c6a52e7）で入った、原典と違う差」としたが、生成のときの戦略は fraktor では Pekko の親の `supervisorStrategy` の override の代わりとして使われていて main でも同じで、実測で #300 の差ではないと分かった。

**規則と今のコードの食い違いは、57ea251・d39b871 で消えた**：46073e9（この節を書いた時点）の `choose_decision` は、判断する親が
トップレベルでないときも、(a) 親の戦略が all-for-one ならそれを先に使い、(b) 親の戦略に独自の decider があればそれを先に使って、
どちらの場合も生成のときの戦略に進まなかった（読み。実測していない）。57ea251（生成のときの戦略の decider を、トップレベルでない親の
下で先に回す）と d39b871（decider の有無によらず、生成のときの戦略だけで判断する）で、`choose_decision` の始めに規則の 1 の早い
戻り（65c9ee1 の `:3679-3686`）が入った。今の形は次のとおりである：

- 判断する親がトップレベルでなく（`parent_not_top` が真）、失敗した子が生成のときの戦略を持てば、その戦略**だけ**で判断する。
  decider があればその decider、無ければその policy で決め（`decide_catching` → `SupervisorStrategy::decide_for_child`、`:3888-3900`）、
  all-for-one の範囲もその戦略のもの（`spawn.is_all_for_one()`、`:3682`）である。親の戦略の all-for-one と独自の decider は使わない。
  main の `strategy_for` と同じ意味である
- 受け継いだ子（生成のときの戦略が無い）は、早い戻りを通らず、上の規則の 3 の (a)〜(d) に進む。(a)〜(d) の中で生成のときの戦略は
  無いので、親の戦略が判断する（規則の 2）
- function ref の親（testkit の `child_actor_of*`）は `parent_not_top` が真の側である（`inline_decide` の `function_refs.contains`）

確かめたもの（PR #300 のマージの前の読み、65c9ee1、Opus 5.5。読みの実測で、この直しでは流していない）：早い戻りを外すと 7 本が落ちる
（規則の 1 の 3 本、`stage4b_tests.rs:293` の `a_child_started_with_a_strategy_is_decided_by_it_under_a_parents_all_for_one`、`:337` の
`…_over_the_parents_decider`、`:388` の `…_without_a_decider_is_decided_by_it` と、ほか 4 本）。ただし、早い戻りの all-for-one の範囲
（`:3682` の `spawn.is_all_for_one()`）を偽にしても落ちるテストは無い（読みの m2。規則の 1 の 3 本は、どれも子を one-for-one で作る）。
足すテストは 11.13.18 の 9 に書いた。

差の一覧（`docs/pekko-differences.md`、`pekko-diff-list` ブランチ）の #350 の行の「トップレベルでない親では PR #300 が規則1から外れ、
main から退行している」は、46073e9 までのコードのことで、65c9ee1 には当たらない。一覧は #300 の外なので、この PR では直さない。

Quint（`actor_termination.qnt`）は、規則によって変わらない。モデルは判断の方向（`d`、`rd`）と p の戦略が one-for-one か all-for-one か
（`afo`）だけを持ち、どの戦略の decider かを持たない。判断は、生成のときの戦略で判断するときも親の実行の中で、親の表の子の記録から
行う（`decision_inputs`）ので、`decideWithInstance`（親がインスタンスを持つときだけ判断する）とも食い違わない。読み直して、食い違いは
見つからなかった。モデルの外に残るもの：兄弟の子が別々の、生成のときの戦略を持つ形（モデルの `afo` は p の子のすべてに 1 つ）と、
どの戦略が判断するかの優先（規則の 1〜3。上の「食い違いは消えた」の早い戻りも含む）。

Quint（`actor_termination.qnt`）は判断の方向（`d` は判断する親が、`rd` はガーディアンが選ぶ）だけを持ち、どの戦略の decider かは
持たないので、c6a52e7 のずれの 1 はモデルの外にある。c6a52e7 のずれの 2 は、負の対照 `UntoldEscalation` として写した（11.13.11）。モデルの p は
ガーディアン（ROOT）の子で、セルとメールボックスを持ち、親のセルを持たない。fraktor のトップレベルのアクター（`cell.parent()` が
無い。`handle_invoke_failure` は `inline_decide` に進む）と同じ位置で、c6a52e7 の `tell_parent = false` が起きる位置である。
このモードが写すのは、c6a52e7 のずれの 1 の条件のうちモデルが持つもの：判断するのが p（親のセルが無い）、p の戦略が one-for-one（all-for-one の
早い戻りを通らない）、失敗した子の失敗が escalation でない（子の張本人が子自身）。モデルが持たない 2 つ（p の戦略に独自の decider が
無い、子が自分の子に当てる戦略に decider がある）は、モードの読みとして置いた前提である。この読みの下で、p の判断の
decider の panic（`d = DEscalate`）は、子が自分の子に当てる戦略の decider の panic で、p はそれを誰にも知らせない。escalation の
失敗と all-for-one では、c6a52e7 も知らせる（境は `untoldEscalationStillTellsAnEscalatedFailureTest` が固定する）。**写していない残り**：
同じ位置で p 自身の戦略の decider が panic した場合、c6a52e7 は知らせるが、このモードは知らせない（モデルは 2 つの decider を
区別できない）。

**再起動の回数を親の表に置く**：原典は、子の再起動の回数と時間の窓を、親の子の表（`ChildRestartStats`）に置く。判断は親の
実行の中で行うので、親の実行から子のセルを読むと、段 5 で子の実行と競合する。4b では、`RestartHistory` を子のセルから親の
表の子の記録へ移す。親の表の子の記録は、名前、`ActorRef` に加えて、`RestartHistory` と、生成のときに渡された戦略（受け継ぐ
なら無し）を持つ。記録は生成で作り、親が `ChildTerminated` を処理したときに消える（11.12.4）。`Failed` は子が表にいるときだけ
判断するので、4a の「失敗した時点の回数を `Failure` に写す」（11.12.2 の「判断の時点で子が止まっていたとき」）は要らなくなる。
止まった子の `Failed` も、親が `ChildTerminated` より先に処理すれば判断される（原典と同じ）。親の列には、子の `Failed` が
`ChildTerminated` より先に積まれる。親が suspend されていて `Failed` が取っておかれたときは、`ChildTerminated` が先に処理され、
戻った `Failed` は 1 で捨てられる（これも原典と同じ）。

**どの実行からどの表を書くか**（段 5 で子の実行と競合しないための規則。11.13.15 の「再起動の回数を子のセルに残さない」理由の
行である。規則は 2 行）：

1. **親の表の子の記録の行を書くのは、親の実行か、その行の子自身の実行だけである。** 子の実行から親の表の**ほかの子の行**を
   読み書きしない。親の実行は子のセルを読まない（4a の `restart_count` のような操作を置かない）。
2. この規則の下で、親の表の子の記録を書くのは次の 4 か所である（原典は 1〜3 と 4 の親の側。行は 644ba80 の `executor_value.rs`）：
   1. 親の実行：`Failed` の判断で、判断した子の行の再起動の回数を変える（`requestRestartPermission`。`actor/FaultHandling.scala:56-62`。
      回数の変わり方は枝ごとに違う。11.13.5 の「`forall` の短絡」）。all-for-one は `forall` の短絡（最初に断られた子まで）まで
   2. 親の実行：自分の子を止めるときの `mark_dying`（`ParentEntry::mark_dying` の `:250-254`。原典の `Children.stop` の `shallDie`、
      `dungeon/Children.scala:132-145`）。子のセルは読まない。原典で `toDie` を書くのは、この行だけである
   3. 親の実行：子の `ChildTerminated` を受けたときの、その子の行の削除（`handle_child_terminated` の `:2319-2343`、`removeChild`。
      11.12.4）。メールボックスの無い親（ガーディアン、function ref）の下では、子の実行の終わりで消す（`child_ended_under` の
      `:2303-2310`）
   4. 子の実行：11.13.6 の手順 2（`post_restart` の失敗）の `mark_dying`（`finish_recreate` の `:4022`）。**子自身の行だけ**を書く。
      **原典と違う**（原典は親の判断の Stop で、2 の行として親が書く）。直すのは #301（前提 3）

   644ba80 では、このほかに `Executor::stop`（`:2205-2220`、印は `:2215`）が、親でない呼び手（止まるアクター自身、ほかのアクター、
   実行の外）の停止にも印を付ける。止まるアクター自身の実行からの書き込みは規則 1 の内だが、ほかのアクターの実行と実行の外からの
   書き込みは規則 1 に反する。**原典と違う**（前提 3）。直すのは #347（前提 3。設計は 11.13.23）

   親の表のほかの子の行の読み書きが要る操作（4a の「子の `Failed` を判断するときに兄弟の表を読む」など）は段 4b に置かない。

**メールボックスの無い親**：ガーディアンと function ref には `Failed` を積む列が無い。4a の `ChildTerminated` と同じく、失敗した
子の実行の中で、実行器がその場で 1〜4 を行う。Restart は子の列に `Recreate` を積み、子の実行がこのあとで処理する。decider の
panic は、親によって分かれる（#335 で直した形。11.13.21）。function ref の親では、4a と同じく publish を 1 回して、インスタンスの
ある子には `Resume { caused_by_failure: true }` を送り、開始に失敗した子はそのまま残す（11.12.18 の「セルの無い親の decider の
panic」）。`/user` では `/user` の失敗になり、`/user` がトップレベルのアクターのすべてを止め、最後の 1 つが止まった実行のあとで
系が終わる。

**ガーディアンの子の `Failed` で `Restart` が出たときの効果**（原典の行を引いて決める）：原典で `/user` ガーディアンは
セルとインスタンスを持つアクターである（`ActorRefProvider.scala:565-591` の `lazy val guardian` が `LocalActorRef` を作り、
root guardian の子に `initChild` する）。`/user` の失敗は、root guardian の `handleFailure`
（`dungeon/FaultHandling.scala:305-325`）が処理し、`:314` の `actor.supervisorStrategy.handleFailure(...)` を通る。root guardian の戦略は
`rootGuardianStrategy`（`ActorRefProvider.scala:525-529`）で、`case ex => ...; SupervisorStrategy.Stop` である。つまり
**原典は `/user` の失敗を Stop にする**（`OneForOneStrategy` の decider が返す `Stop`）。

そこで `Restart` の効果を考え直す。`DefaultSupervisorStrategy`（`actor/FaultHandling.scala:98-100`）は `defaultStrategy` を返し、
`guardianStrategy`（`ActorRefProvider.scala:534`）は config の `guardian-supervisor-strategy`（既定 `DefaultSupervisorStrategy`）を
作る。しかし `guardianStrategy` は `Props(classOf[Guardian], guardianStrategy)`（`:580`）で `/user` 自身の `supervisorStrategy` に
入る。すなわち、`/user` が**子**の失敗に出す判断は `defaultStrategy`（`Restart` を含む）で、**`/user` 自身**の失敗を判断するのは
root guardian（`Stop`）。fraktor のガーディアンはセルを持たず、子の `Failed` の判断だけをその場で行う。ガーディアン自身の
`Failed` を受ける相手（root guardian）は無いが、root guardian の判断はいつも `Stop` なので、ガーディアン自身の失敗は
「`/user` を止める」として実行器が写す（#335 で直した形。11.13.21）。**ガーディアン自身の失敗に `Restart` は出ない**。

**設計の帰結**：

- **ガーディアンの子（テストのアクター）の `Failed`**：ガーディアンはその場で判断し、`Restart` なら子の列に `Recreate` を積む
  （原典の `/user` の `defaultStrategy` と同じ）。`Stop` なら子の列に `Terminate` を積む。
- **ガーディアン自身の失敗**（`/user` の戦略の decider の panic でユーザーのアクターの失敗がガーディアンの失敗になったとき、
  `/user` に `Kill` が届いたとき）：**直した形（[#335](https://github.com/fraktor-io/fraktor-rs/issues/335)。11.13.21）**。原典の
  root guardian の `Stop`（`ActorRefProvider.scala:525-529`）を実行器が写す。`Error` を 2 件出し（`guardian failed, shutting down
  system` と、`/user` のパスの失敗）、`/user` を止める。`/user` を止めると、トップレベルのアクターのすべてに `Terminate` を送り
  （普通の停止の道。`post_stop` は深い方から走る）、新しいトップレベルの生成を断り、最後のトップレベルが止まった実行のあとで
  系を終える（`stop_all`）。`/user` 宛の `PoisonPill` は、イベントを出さずに `/user` を止める。原典の行は
  `ActorSystemSpec.scala:331-337`（`/user` への `Kill` でシステムが終わる）・`:353-374`（`guardian-supervisor-strategy` を
  `StoppingSupervisorStrategy` に変えると、トップレベルの失敗で止まる）・`:376-392`（`/user` の戦略が Escalate するとシステムが
  終わる。fraktor では decider の panic に当たる）、`ActorRefProvider.scala:525-534`（`rootGuardianStrategy`、`guardianStrategy`）・
  `:565-591`（`lazy val guardian`）である。系の終わりの残り（`/system` の下を `post_stop` なしで捨てること）は**原典と違う**。
  直すのは #271（11.13.21）。Quint は、`rootDecide` の `DEscalate` をガーディアンでは `stopGuardian` にし、`underAnAbandonedStart`
  の除外を function ref の親の下だけにした（11.13.21）。
- **子の終了のフックの失敗で、親がガーディアンの下にある場合**：フックの失敗は**親の実行の中で** 1〜4 を行い（動作は 11.13.3 の表。
  1〜4 の 4 で親の親（ガーディアン）に `Failed` を積む）、ガーディアンが**その場で判断する**（原典 `dungeon/FaultHandling.scala:334-339`
  と、親のセルの `handleInvokeFailure`（`:215-234`）が親の親へ `Failed` を送ること）。そのあとは、**親が停止中かどうかで分かれる**：
  - **C7：停止中でない親**（`actor_system_value_test.rs` の `a_panicking_child_terminated_hook_leaves_the_parent_alive_and_logs_once`）：
    親はガーディアンの子なので、`Restart` には効果がある。**親は再起動され、`ping`/`pong` に答え続ける**（`stage4b_tests.rs` の
    `a_child_terminated_hook_failure_makes_the_parent_fail` が確かめている）
  - **C11：停止中の親**（`supervisor_misc_spec.rs` の `be_able_to_create_a_similar_kid_in_the_fault_handling_strategy`。親を
    `system.stop` で止める途中で、子の終了のフックが子を作ろうとして断られる）：**親は再起動せず、止まる**。原典の行：停止中の親は
    子の生成を断る（`dungeon/Children.scala:313-314` の `cannot create children while terminating or terminated`）。`terminate` が
    `dungeon/FaultHandling.scala:205` で `setFailed(self)` を済ませているので、`handleInvokeFailure`（`:215-234`）は `skip` が空のまま
    親の親へ `Failed` を送る。`handleChildTerminated` は、フックの失敗のあとも `status match` に進み、最後の子なら同じ呼び出しの中で
    `finishTerminate()` する（`:345-348`）。親の親が `Failed` に `Restart` を出しても、`Recreate` が届く先はもう止まっている。
    fraktor の本番も、親は止まる（PR #300 の設計の読み切りで、890918a の C11 に観測を足して `parent_terminated=true`）。Quint も、
    `Termination` で待つ親の下では `spawn` を行わない（11.13.11 の単純化）
  2 つのテストの扱いは 11.13.13 の「判断が要る」の 2 と 3 にある。

**どの節に書くか（1 か所にまとめる）**：子の終了のフックの失敗の**動作（publish の 2 回、1〜4 の順、親の列に `Failed` を積む）は
11.13.3 の表の「子の終了のフックの失敗」の行と、その下の 2 回の publish の表にだけ書く**。11.13.4 は、その失敗を親が受けた
あとの**判断の経路**（ガーディアンの `Restart` の効果）だけを書く。11.13.12（テストの面）と 11.13.13（洗い出し）は、
「失敗の動作は 11.13.3、判断は 11.13.4」を指すに留める。

4b の再帰の suspend により、開始に失敗したまま残された子の子は、suspend されたまま残る（4a では動き続けた）。Quint の
`settledMeansResumed` は、この子の下を除く（11.13.11）。

**親の戦略を読む時点**：判断は親の実行の中で、親のインスタンスがあるときにだけ行う。`Failed` は、親が suspend されている間は
取っておかれ（11.13.8）、親の列では親の `Create` が先にある。11.12.2 の「親の戦略を読む時点」の前提（手で回す dispatcher が
FIFO で、親が先に予約される）は要らなくなる。Quint の `decideWithInstance` で確かめる。

#### 11.13.5 all-for-one

原典 `AllForOneStrategy.processFailure`（`actor/FaultHandling.scala:554-567`。`:562` の `forall`、`:563` の `restartChild`、`:565` の
`context.stop`、`:566-567` の `}`）：Restart が許されるのは、親の表の子のすべてで再起動の
許しが出たとき（`children.forall(_.requestRestartPermission(retriesWindow))`）。許されれば、子のすべてに、失敗した子でなければ
`Suspend` を、そのあとで `Recreate` を送る（`restartChild(suspendFirst = crs.child != child)`）。許されなければ、子のすべてに
`Terminate` を送る。

**`forall` の短絡（数え方の肝）**：`forall` は **Scala の `&&` と同じく最初に偽を返した子で止まる**（`actor/FaultHandling.scala:562`）。
`requestRestartPermission`（`ChildRestartStats`、`:56-62`）が回数を変えるのは、次の 3 つの枝だけである：上限があって窓が無ければ
`:59` の `maxNrOfRetriesCount += 1`（+1 してから上限と比べる）、窓があれば、窓の内で `:79` の `maxNrOfRetriesCount = retriesDone`（+1）、
窓の外で `:82` の `maxNrOfRetriesCount = 1`（1 に戻して許す）。上限が 1 未満なら `:58` の `case (Some(retries), _) if retries < 1 => false`
で増やさずに断り、上限も窓も無ければ `:61` の `case (None, _) => true` で増やさずに許す（「呼ばれるたびに増える」のではない）。短絡は
「どの子に許しを求めるか」を決める。**規則は「判断のたびに、`forall` が止まった子（最初に断られた子）までの子に許しを求め、その子たちの
回数は上の枝のとおりに変わる。止まったあとの子には求めず、回数は据え置き」**である。順は親の表の子の `stats` の反復の順（`getAllChildStats` は `childrenRefs.stats`、`dungeon/Children.scala:228`）である。子の表は
名前を鍵にした `immutable.TreeMap[String, ChildStats]` なので（`dungeon/ChildrenContainer.scala:120` の `NormalChildrenContainer`、
`:173-174` の `TerminatingChildrenContainer`。`stats` はどちらも `:137-138`、`:200-201` で `ChildRestartsIterable(c)`）、**原典の順は
子の名前の順**である。失敗した子が最初に来るとは限らない。
したがって、(1) 全員に許しが出れば全員に求める、(2) 途中の子で断られれば、その子までに求め、その後ろの子は据え置き、(3) 最初の子で
断られれば、ほかの子には求めない、の 3 通りがある。求められた子の回数は、上限が 1 以上で窓が無ければ +1、窓があれば窓の内で +1、
窓の外で 1 に戻る。上限が 0 なら最初の子が `:58` で断り（(3)）、どの子の回数も変わらない。上限も窓も無ければ全員が `:61` で許され
（(1)）、どの子の回数も変わらない。**この数え方は原典の `forall` と `ChildRestartStats` の行そのもの**で、
fraktor の実装は短絡する `for` ループで書く（`children.for_each` を全部回してから判定しない）。テストの回数の assert は、この順に
依存する（`supervision_all_for_one_regression.rs` の `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender`、
`initialization_failure_stops_all_siblings_and_obeys_restart_permission`。11.13.13 の「判断が要る」の扱い）。

**順の差（[#333](https://github.com/fraktor-io/fraktor-rs/issues/333)）**：fraktor の実装は、親の表の子の記録を `Vec` の**挿入順**
（作った順）で回す（`ParentEntry.children: Vec<ChildRecord>`、890918a の `executor_value.rs:192`。`children_of` の `:570-575`）。
**原典と違う**（原典は名前の順）。この差は main からあり、#300 で入ったものではない。見える差は、上限のある all-for-one でどの子の
回数が増えるか、兄弟へ `Suspend`、`Recreate`、`Terminate` を送る順、`handleChildTerminated` に渡す子の並びである。直すのは #333
（この差の記録を #333 に書き足す。段 4b の PR では直さない）。今のテストは子を `child-0`、`child-1` の順に作るので、挿入順と名前の順が
同じで、この差を拾わない。差を拾うテストは、`b` を先に、`a` をあとに作り、`all_for_one(1)` の上限でどちらの回数が先に尽きるかを読む
形になる（#333 で足す）。回数の assert の期待を書くときは、原典の名前の順を前提にする。Quint は子を集合で持ち、再起動の許しを
全体の 1 つの予算（`b.restarts`）で数えるので、この差はモデルの外にある。

子のすべては、親の表の子のすべてである（`getAllChildStats`。停止を頼んだ子も、閉じて `ChildTerminated` を待つ子も含む）。兄弟の
状態で分けず、どの兄弟にも同じものを送る。兄弟の側で起きることは、その兄弟の列の順と状態で決まる。

| 兄弟の状態 | 兄弟の実行で起きること（原典） |
|:---|:---|
| 作られて、子を待っていない | `Suspend`（`faultSuspend`：自分と子を suspend）、`Recreate`（`faultRecreate`：`pre_restart`、子を待つか、`finishRecreate` が suspend を 1 つ解き、`post_restart`） |
| まだ最初の `Create` を処理していない | 列は `Create`、`Suspend`、`Recreate` の順。`Create` が `pre_start` を回し、そのあとの `Recreate` が再起動する。`pre_start` は 2 回（`Create` と、既定の `post_restart`）、`post_restart` は 1 回で、再起動の許しを 1 回数える。#254 のコメントの 2。4a はこの兄弟を最初の `Create` に任せ、`pre_start` が 1 回少なく、`post_restart` が無く、回数に数えなかった |
| 開始に失敗している | `Suspend` のあとの `Recreate` は、インスタンスが無いので `faultCreate` に落ちる（前の試みの子を止めて待ち、作り直す）。その兄弟の `Failed` がまだ親の列にあれば、その判断がもう 1 回 `Recreate` を送り、作られた兄弟を再起動する。suspend は、兄弟の失敗の 1 回と `Suspend` の 1 回を、2 通の `Recreate` がそれぞれ解く |
| 子を待っている（`Creation`、`Recreation`） | `Suspend` と `Recreate` は取っておかれ（`StashWhenWaitingForChildren`）、待ちが終わってから処理される。#254 のコメントの 1。4a はこの兄弟を飛ばし、再起動が 1 回少なかった |
| 停止中（`Termination` で待つ） | 取っておかれ、閉じるときに捨てられる（4a と同じく dead letters にはしない。段 4c）。**原典と違う**：原典は状態 1 で取っておかず、インスタンスがあれば `faultRecreate` の `isNormal` が偽の枝（`faultResume(null)`）で止まり続け、開始に失敗していてインスタンスが無ければ `faultCreate` で作り直す（11.13.8 の「`Termination` の状態」） |
| 閉じている | 閉じたメールボックスに断られる（今と同じ） |

失敗した子が開始の失敗なら、その子への `Recreate` は `faultCreate` に落ちる（4a の「失敗した子に `Create`」と同じ効果）。

#### 11.13.6 `Recreate`（`faultRecreate`、`faultCreate`、`finishRecreate`）

子の実行が `Recreate` を処理するとき（原典 `faultRecreate`、`FaultHandling.scala:92-117`）：

| セルの状態 | すること |
|:---|:---|
| インスタンスが無い（開始に失敗した） | `faultCreate`（`FaultHandling.scala:158-169`。`finishCreate` は `:171-178`）：前の試みの子に `Terminate` を送り、いれば「子を待つ（理由：Creation）」にする。いなければ（または最後の子の `ChildTerminated` で）`finishCreate`：suspend を 1 つ解き、張本人の記録を消して、作る（11.12.2 の「作る」）。作るのが失敗すれば 11.13.3 |
| 子を待っていない（原典 `isNormal`） | 前半：stash を戻し、失敗したメッセージの送り手を `sender()` にして `pre_restart` を回す（今の `restart_cell` の前半）。失敗したメッセージの記録が無ければ（巻き込まれた兄弟、生き残り）`sender()` は dead letters で、記録は前半の終わりで消す（#311。11.13.22）。`pre_restart` が panic したときは `PreRestartException` を publish し、panic が無かったときと同じに進む（#336。11.13.20）。停止を頼んだ子（`dying`）がいれば「子を待つ（理由：Recreation）」にし、いなければ後半へ |
| 子を待っている | ここには来ない（`Creation`、`Recreation`、`Termination` のどれで待っていても取っておかれる。11.13.8） |

原典の `faultRecreate` には、もう 1 つ、子を待っていない（`isNormal` が偽）ときの分岐（`faultResume(null)` で suspend の数を
合わせる）がある。原典では、`Termination` で待つアクターが `SuspendedState`（状態 1）なので `Recreate` を取っておかず、この分岐に
届く。fraktor は `Termination` で待つアクターも状態 2 にして `Recreate` を取っておく（11.13.8）ので、この分岐には届かない。届かない
分岐は書かない（Quint の `faultRecreate` にも無い）。#348 の設計の目標では、`Termination` を状態 1 にし、この分岐を書く
（11.13.24）。

後半（原典 `finishRecreate`、`FaultHandling.scala:278-303`）：

1. 生き残りの子を控える（親の表の子のすべて。待ちが終わった時点なので、停止を頼んだ子はもういない。待つ間に作られた子は含む。
   **前半の `pre_restart` で古いインスタンスが作った子も含む**。新しいインスタンスが作る子は含まない）
2. suspend を 1 つ解き、張本人の記録を消す
3. 新しいインスタンスを作り、`post_restart` を回す（今の `finish_recreate`）。古い振る舞いの枠は、ここで捨てる（11.12.18）
4. 1 の子のすべてに `Recreate` を送る（D4b-1 の A。原典の「only after parent is up and running again do restart the children
   which were not stopped」）

**生き残りを控える時点**（1 の原典の行）：原典は、控えを `finishRecreate` の始め（`dungeon/FaultHandling.scala:280` の
`val survivors = children`。注記は `:279` の「before the new actor instance creates new ones」）で取る。`finishRecreate` は、
`faultRecreate` の前半の `aroundPreRestart`（`:104`）のあと、子を待たなければその場で（`:114`）、待てば最後の子の
`ChildTerminated` のあとで走る。だから控えには、次の子がすべて入る：

- 失敗の前からいて、`pre_restart` が止めなかった子
- `pre_restart` の中で古いインスタンスが作った子
- 子を待つ間（`Recreation`）に作られた子（子の終了のフック、`WeakActorSystem::spawn_child`）

入らないのは、`:286-288` の `newActor()` と `aroundPostRestart` で新しいインスタンスが作る子だけである。Quint の `finishRecreate`
（`actor_termination.qnt:417-432`）も、`:429` の `sendTo(x3, a.children, Recreate)` で、後半の始めの時点の子のすべてに送る。

`pre_restart` の中で作った子は、suspend された親の下で作られる（前半を走らせる親は suspend されている。`:113` の assert）ので、親の
suspend の数だけ `Suspend` を受ける（`dungeon/Children.scala:340-347`。11.13.7）。こう振る舞う：その子は `Create`、`Suspend` の順に
処理して suspend のまま待ち、親の後半の 4 の `Recreate`（`:293-294` の `child.restart(cause)`）で再起動して suspend が解け、そのあとで
通常のメッセージを処理する（原典はコードの読み。実測していない）。

**65c9ee1 の本番は、ここが原典と違っていた**（PR #300 のマージの前の読みの 1。main からの退行）：`fault_recreate` が控え
（`pending_survivors`）を `pre_restart` の**前**に取り、`finish_recreate` は控えだけに `Recreate` を送っていた。待つ間の子は
`spawn_at` で控えに足していたが、`pre_restart` で作った子は控えに入らず、親の後半の `Recreate` を受けないまま、生成のときに
受けた `Suspend` が解かれなかった（読みの実測：`late:pre_start` のあとに `late:ping` が来ない。main は来る）。
PR #300（squash `ff3b742`）でマージ済みの本番修正で原典どおりに直した：`fault_recreate` の `pending_survivors` と
`spawn_at` の追加の控えを消し、`finish_recreate` が後半の始めに親の表の子のすべてから控えを取る。既存試験
`a_child_created_under_a_suspended_parent_receives_the_parents_suspend`（`stage4b_tests.rs`）が `pre_restart` で作った子の
再起動と `late:ping` を、今回足した `a_child_created_in_the_new_instances_post_restart_does_not_take_the_answered_suspend`
（`stage4b_tests/recreate_test.rs`）が、新しいインスタンスを作る前に suspend を解く順（後半の 2 が 3 より前）を確かめる。
テストは 11.13.18 の 9。

**3 が失敗したとき**（振る舞いを作る recipe か `post_restart` の panic）：段 4b は、今と同じくアクターを止める（11.13.15。原典どおり
親の判断にするのは #301）。手順は次のとおりで、4 は行わない。

1. 今と同じく、失敗を publish し（`publish_child_failure`）、古いインスタンスの `post_stop` を抑える（`suppress_post_stop`。
   `pre_restart` で済んでいる）
2. 親の表で、このアクターを停止を頼んだ子にする（今の `stop` の `mark_dying`。644ba80 の `finish_recreate` の `:4022`）。この操作は、
   このアクターの実行（手順 3 と同じ実行）から親の表を書く（11.13.4 の「どの実行からどの表を書くか」の 2 の 4）。**原典と違う**：
   原典は `post_restart` の失敗を親の判断にし、親の Stop が `Children.stop` の `shallDie` で書く。直すのは #301（前提 3）
3. その実行の中で、`Terminate` の処理（`handle_terminate`）を行う。`self.stop(&target)` で列の末尾に `Terminate` を積むことは
   しない

末尾に積むと、2 で suspend が 1 つ解けたあと、`Terminate` を処理する前に、状態が下がる（11.13.8）。状態が下がると、取っておいた
列が、列に積んだ `Terminate` より先に戻る。suspend されて `Failed` を取っておいていたなら（状態 1）、止まるはずのアクターがその
`Failed` を判断する。自分の再起動で子を待つ間に `Recreate` を取っておいていたなら（状態 2。#254 のコメントの 1）、その `Recreate` が
2 回目の `pre_restart` を回し、再起動が成功すれば、止まるはずのアクターが動き続ける。その場で `Terminate` を処理すれば、子が無いとき
はその実行の中で閉じて取っておいた列は捨てられ、子がいるときは `Termination` で待つ（状態 2。suspend は 1 つ足される）ので、状態は
下がらず、取っておいた列は閉じるときに捨てられる。生き残りの子は、`Recreate` の代わりに `Terminate` を受ける。Quint の
`aFailedRestartOnlyStops`（負の対照 `StopAtTheTail`）で確かめる。この不変条件は**段 4b の仮の性質**であり、原典の性質ではない。
#301 で原典に合わせるときに、`aFailedRestartOnlyStops` と `StopAtTheTail` の 2 本を見直す（11.13.15）。

**原典で 3 が失敗したときに起きること**（上の「その場で止める」との比べ。原典は止めも再起動も親の判断に委ね、
`Terminate` より先に取っておいた列を処理しないという前提ではない）：

1. `catch`（`FaultHandling.scala:298-302`）が `setFailedFatally()` と `clearActorFields(actor, recreate = false)` を行い、
   `handleInvokeFailure(survivors, PostRestartException(self, e, cause))` を呼ぶ（`:301`）
2. `handleInvokeFailure` は `suspendNonRecursive()`（`:218`）と `suspendChildren(exceptFor = skip ++ survivors)`（`:225`。
   `survivors` は `:280` の控えなので、張本人の記録は立っても子はもう suspend されない）を走らせ、親の列に
   `Failed(self, PostRestartException)` を積む（`:233`）
3. 子の待ちはもう終わっている。最後の子の `removeChildAndGetStateChange` が、理由 `Recreation` の `TerminatingChildrenContainer` を、
   `toDie` が空になった時点で `NormalChildrenContainer` に戻しているからである（`ChildrenContainer.scala:181-186` の
   `case _ => NormalChildrenContainer(c - child.path.name)`）。`waitingForChildrenOrNull`（`Children.scala:203-206`）は `null`、
   `mailbox.isSuspended` は真なので、状態は 2 ではなく 1 になる（`ActorCell.scala:501-504` の `calculateState`）
4. `systemInvoke` は `newState (1) < currentState (2)` なので、取っておいた列を戻す（`ActorCell.scala:545-548` の
   `rest.reversePrepend(unstashAll())`）。**原典は、取っておいた列を `Terminate` より先に処理する**（`Terminate` はまだ列に無い。
   止めるかどうかは親の判断で決まる）
5. 戻った列の `Suspend` は `faultSuspend`（`:124-128`）、`Recreate` は `faultRecreate`（`:92-118`）に届く。状態 1 に
   `StashWhenFailed` があるのは `Failed` だけ（`dispatch/sysmsg/SystemMessage.scala:226-247`）なので、`Recreate` は取っておかれない。
   `!isFailedFatally` で `preRestart` だけ飛ばし（`:104`）、`isFailed` は `FailedFatally` を数えない（`:73`、`:83-86` の
   `clearFailed` は `FailedFatally` を残す）ので `setChildrenTerminationReason` は偽を返し、`:114` の `finishRecreate` が走る。
   3 つ目のインスタンスを作り、`aroundPostRestart` をもう 1 回回す（`:286-288`。既定の `postRestart` は `preStart` を回す）。
   この 3 つ目も失敗すれば、もう 1 回りする（段 4b の `finishCreate` の繰り返しと同じ）
6. 親が `Failed(self, PostRestartException)` を判断する（既定の decider、`actor/FaultHandling.scala:218-223` の
   `case _: ActorInitializationException => Stop`）。**all-for-one なら兄弟も止まる**（`actor/FaultHandling.scala:561-566` の
   `for (c <- children) context.stop(c.child)`）。c1 が 3 つ目のインスタンスを持っていれば、その `postStop` が回る（`newActor` が
   `_actor` を新しいインスタンスに替えている。`ActorCell.scala:641-653` の `:652`）。

**兄弟と新しいインスタンスの `postStop`**：

- **3 つ目のインスタンス（自分の `postStop`）**：段 4b は `suppress_post_stop` で回さない（古いインスタンスの `pre_restart` は済んで
  おり、`post_stop` は 1 回だけ。段 4a と同じ）。原典は、手順 5 で 3 つ目のインスタンスができれば、5 の `finishRecreate` の後半で
  `survivors` が空でなくても `restart` の失敗は log だけなので、止まったときの `finishTerminate`（`FaultHandling.scala:247-257`）が
  3 つ目のインスタンスの `aroundPostStop` を回す。3 つ目ができなければ `_actor` は `null`（手順 1 の `clearActorFields`）なので、
  `postStop` はどのインスタンスにも回らない
- **兄弟（all-for-one のほかの子）**：段 4b は c1 だけを止めるので、兄弟はそのまま動く。原典は兄弟にも `Terminate` を送るので、
  兄弟の `finishTerminate` が兄弟のインスタンスの `postStop` を回す。この差は、既定の decider のままでも出る（下の 11.13.15）
- 段 4b の形が原典より狭いのは、この 3 点（兄弟を止めない、`Recreate` の作り直しとフックが走らない、3 つ目のインスタンスの
  `postStop` が回らない）。いずれも #301 で見直す

`Kill` の生き残りの子の扱い（11.12.18）は、4 に含まれて消える。4 の `Recreate` を受けた子の側では、上の表のとおり、子を待つ子は
取っておき、作られていない子は先に `Create` を処理し、開始に失敗した子は `faultCreate` に落ちる。11.12.18 の「`Kill` の生き残りの
子」の行の 3 つの条件（`dying` にいる子、待っている子、作られていない子を外す）は、送り手の側の条件でなく、受け手の側の
振る舞いになる。

`Recreate` を受けたアクターは、必ず suspend されている（原典は `faultRecreate` と `faultCreate` で assert する）。どの `Recreate` も、
それより先に届いた suspend（自分の失敗、親の失敗の `Suspend`、失敗中の親のもう一度の失敗の `Suspend`（前の張本人の子にも届く。
11.13.3 の「失敗中にもう一度失敗したとき」）、親の `faultSuspend` の `Suspend`、all-for-one の `Suspend`、suspend された親の下で
作られたときの `Suspend`）と対になり、後半か `finishCreate` がそれを解く。最後の 1 つが無いと、suspend
された親の下で作られた子（親の `pre_restart` や子の終了のフックが作る子。11.13.7）が、suspend されないまま親の後半の `Recreate` を
受ける。Quint の `recreateWhileSuspended` で確かめる。実装は、原典と同じ位置（`faultRecreate` のインスタンスのある分岐と
`faultCreate`）で、メールボックスの `is_suspended`（11.13.8）を確かめる。

#### 11.13.7 `Suspend` と `Resume`（`faultSuspend`、`faultResume`）

| system message | すること（原典） |
|:---|:---|
| `Suspend` | 自分を suspend し、親の表の子のすべてに `Suspend` を送る（`faultSuspend`、`FaultHandling.scala:124-128`） |
| `Resume { caused_by_failure }` | インスタンスが無ければ `faultCreate`（原典「changing Resume into Create」）。あれば、suspend を 1 つ解き、失敗への答えなら張本人の記録を消し、子のすべてに `Resume` を送る。張本人の子には `caused_by_failure` をそのまま、ほかの子には偽で送る（`faultResume`、`FaultHandling.scala:136-153`、`Children.resumeChildren`。`:141-144` の `isFailedFatally` の枝は段 4b では届かない。11.13.15） |

fraktor には Resume の判断（`Directive::Resume`）が無いので、`Resume` を送るのは、メールボックスの無い親の decider の panic
（11.13.4）と、そこから広がる `faultResume` だけである。張本人の子に原因を渡さないと（原因なしの `Resume` を子のすべてに送ると）、
張本人の子の張本人の記録が消えず、その子の子が、答えの済んだ失敗の下で答えを待つ扱いのまま動き出す（Quint の負の対照
`ResumeWithoutCause`）。

**suspend された親の下での子の生成**（原典 `Children.makeChild`、`Children.scala:313-350`）：生成（11.12.2 の `spawn_at`）の順は、
原典と同じである。親が停止中（`isTerminating`）なら断る（`Children.scala:313-314`。`Termination` で待つ親はここで断られる）。
そのあと、子の名前を**予約する**（`:316` の `reserveChild`）。予約のあとで子を作り（`:318-329` の `provider.actorOf`。失敗すれば
`:332`／`:336` の `unreserveChild`）、そのあとに親がメールボックスを持っていれば、子の `Create` を積んだうしろに、その時点の親の
メールボックスの suspend の数（`Mailbox::suspend_count`。11.13.8）だけ `Suspend` を積み（`:340-347`。`Create` は `actorOf` が
先に積んでいる）、`initChild`（`:348`）と `start`（`:349`）で子を始める。つまり、**予約が先で、`Suspend` が後**である。ガーディアンと
function ref の下の子は積まない（原典も `mailbox ne null` のときだけ）。親が自分の実行の中で子を作る（`context.actor_of`）のは、suspend されていないときに限らない。親の `pre_restart`
（`faultRecreate` の前半。suspend は 1 以上）、自分の再起動や開始のやり直しで子を待つ間の子の終了のフック（`ChildTerminated`。
11.13.3）、開始のやり直しの `pre_start`（`finishCreate` は suspend を 1 つ解いてから作るので、ほかの suspend が残っていれば 1 以上）
は、どれも suspend された親の実行で子を作りうる。`WeakActorSystem::spawn_child` は外から作る。どの口も `spawn_at` を通るので、
同じ規則で守られる。積んだ `Suspend` は、親の失敗の `Suspend` や親の `faultSuspend` の `Suspend` と同じく、親の判断の効果
（親の後半からの `Recreate`、親の `faultResume` からの `Resume`、親の停止）で解かれる。親の suspend の 1 つ 1 つが、親の答えの
1 つ 1 つと対になり、親の答えが子へ 1 つずつ広がるからである。これが無いと、作られた子は親の失敗の判断の前に通常のメッセージを
処理し（`noReceiveUnderAFailedParent` が破れる）、親の後半の `Recreate` を suspend されないまま受ける（`recreateWhileSuspended`
が破れる。負の対照 `NoSuspendInheritance`）。

親が `Creation` で待つ間（開始のやり直しで、前の試みの子を待つ間）は、親にインスタンスが無いので親のコードは走らず、子を作れるのは
`WeakActorSystem::spawn_child` だけである。原典では、その子は `faultCreate` の停止の対象に入らず、`finishCreate` は子へ何も送らない
ので、積んだ `Suspend` のうち親の失敗の分が解かれずに残る（原典の `attachChild` の注記は、外からの生成をまれなものとして扱う）。
4b はこれも原典どおりに写す（`spawn_at` の規則を変えない）。Quint は、この生成を入れない（11.13.11）。

**失敗 1 回に suspend 1 回**（4a の 11.12.6 の決まりの、4b の形）：suspend を 1 つ足すのは、失敗（11.13.3 の 1）、`Suspend`、
`Terminate`（子を待つとき）の 3 つで、1 つ解くのは、`finishRecreate`、`finishCreate`、`faultResume` の 3 つである。どれも、その
アクターの実行の中で起きる（I4）。どの足しも、ちょうど 1 つの解きと対になる。

| 足す | 解く |
|:---|:---|
| 自分の失敗 | その `Failed` への判断の効果：Restart の `Recreate`（後半か `finishCreate`）。Stop は解かずに閉じる。decider の panic は、親の判断の効果（親の後半からの `Recreate`、親の停止、function ref の親の `Resume`。`/user` の decider の panic では、`/user` の停止の `Terminate` で閉じる。11.13.21） |
| 親の失敗の `Suspend`、親の `faultSuspend` の `Suspend` | 親の判断の効果：親の後半からの `Recreate`、親の `faultResume` からの `Resume`。親が止まれば閉じる |
| all-for-one の `Suspend` | 同じ判断の `Recreate` |
| suspend された親の下での生成の `Suspend`（親の suspend の数だけ） | 親の判断の効果：親の後半からの `Recreate`、親の `faultResume` からの `Resume`。親が止まれば閉じる |
| `Terminate`（子を待つ） | 解かずに閉じる |

4a の 11.12.6 の表の行は、次のとおり置き換わる。「`receive` の失敗、`Kill` の Restart」は同じ（後半）。「decider の panic」は、
親の後半からの `Recreate` になる（実行器の `Resume` は消える）。「開始の失敗の Restart」は、`Recreate` からの `finishCreate` になる。
「失敗していないのに再起動されるアクター」は、前半の始めに実行器が suspend する形をやめ、`Suspend` の system message にする。

#### 11.13.8 取り置き（`shouldStash`）

原典 `ActorCell.systemInvoke`（`ActorCell.scala:490-555`）の形を写す。違いは、`Termination` で待つアクターの状態の 1 点だけである
（下）。セルは、取っておいた system message の列（`system_stash`。原典 `sysMsgStash`）を持つ。セルの状態は 3 つである。

| 状態 | 条件 | 取っておくもの |
|:---|:---|:---|
| 既定 | 子を待っておらず、suspend されていない | なし |
| suspend されている | 子を待っておらず、suspend の数が 1 以上 | `Failed`（`StashWhenFailed`） |
| 子を待っている | 待つ理由がある（`Creation`、`Recreation`、`Termination`） | `Recreate`、`Suspend`、`Resume`、`Failed`（`StashWhenWaitingForChildren`） |

**`Termination` の状態。原典と違う。直すのは [#348](https://github.com/fraktor-io/fraktor-rs/issues/348)（PR #300 の設計の直し 2 回目の報告で運用担当に上げ、立った）。段 4c（[#255](https://github.com/fraktor-io/fraktor-rs/issues/255)）で外から `Recreate`、`Resume` を積む口ができると、届く筋書きが増える**：原典で `WaitingForChildren` を継承するのは `Creation` と `Recreation` だけで
（`ChildrenContainer.scala:58-59` の `Recreation` と `Creation`。`:60` は `Termination` で、継承しない側の行である）、
`waitingForChildrenOrNull`（`Children.scala:203-206`）は `Termination` で待つアクターに `null`
を返す。そのため原典では、`Termination` で待つアクター（`terminate` が suspend している）は状態 1 で、取っておくのは `Failed`
だけである。`Recreate` は `faultRecreate` の `isNormal` が偽の分岐（`faultResume(null)`）に、`Suspend` は `faultSuspend` に、
`Resume` は `faultResume` に届き、suspend の数を足し引きし、子へ `Suspend` や `Resume` を広げる。fraktor は、`Termination` で待つ
アクターも状態 2 にして、`Recreate`、`Suspend`、`Resume`、`Failed` を取っておき、閉じるときに捨てる（4a の、停止中のアクターは
再起動しない形を引き継ぐ。11.12.18）。インスタンスのあるアクターでは、外から見える違いは無い：止まるアクターは再起動せず、通常のメッセージも取らない（どちらも
suspend の数は 1 以上のまま）。子は先に `Terminate` を受けているので、広げられた `Suspend` と `Resume` は、止まる子の suspend の数を
足して引くだけである。違いが出るのは原典の次の筋書きである：`Termination` で待つ、インスタンスの無いアクター（開始に失敗して
止められ、前の試みの子を待つ）に `Recreate` か `Resume` が届くと、原典は `faultRecreate` の `actor eq null` の枝（`dungeon/FaultHandling.scala:92-95`）か
`faultResume` から `faultCreate`（`:158-169`）に落ちる。`terminate` が `setFailed(self)` を済ませている（`:205`）ので `:160` の assert は
通り、`:168` の `setChildrenTerminationReason(Creation())` が待つ理由の `Termination` を `Creation` で上書きする。最後の子の終わりで
`handleChildTerminated` が `finishCreate`（`:347`）に進み、止まるはずのアクターを作り直す。fraktor は `Recreate` を取っておき、閉じる
ときに捨てるので、アクターは止まる。11.13.6 の `post_restart` の失敗の停止も、この状態 2 に頼る（子がいれば `Termination` で待ち、
取っておいた列が戻らない）。

**この筋書きは段 4b で起きる**（前の版は「fraktor では起きない」と書いたが、誤り）：親の判断が、止まる途中の子にも `Recreate` を
送るからである。原典の判断は、止まる途中の子も表に残る間は判断し（`handleFailure` の `getChildByRef`）、all-for-one は表の子の
すべて（`getAllChildStats`。止まる途中の子を含む）に `Recreate` を送る（`actor/FaultHandling.scala:562-563`）。段 4b も同じく送る
（11.13.4 の 1、11.13.5 の「子のすべて」）。PR #300 の設計の直し 2 回目で、`actor_termination.qnt` の写しに run を足して到達を
確かめた（repo には入れていない）：all-for-one の p の下で、子 g を持つ c1 の開始が失敗し、c1 を `stop` し、c1 が `Termination` で
g を待つ間に、p が c1 の `Failed` を Restart と判断する。c1 の列に `Recreate` が積まれ、c1 はインスタンスの無いまま `Termination` で
それを取っておく（`stash == [Recreate]`、`invariant` は成り立つ）。one-for-one でも、p が c1 自身の開始の失敗に Restart を出せば同じで
ある。

**起きる条件**：既定の戦略では起きない。既定の decider は開始の失敗に Stop を返す（原典 `actor/FaultHandling.scala:218-223` の
`case _: ActorInitializationException => Stop`、fraktor の `SupervisorStrategy::decide` の `RestartAlways` と `OneForOne` の枝）ので、
p は c1 に `Recreate` を送らない。all-for-one で兄弟 c2 の普通の失敗から届く形も、既定の decider では c1 自身の開始の失敗が先に
全員の Stop になる。起きるのは、(1) p の戦略が開始の失敗に Restart を返すとき（fraktor の
`SupervisorStrategy::one_for_one_restarting_initialization_failures`、`supervisor_strategy.rs:166`、または decider。原典なら
`ActorInitializationException` に Restart を返す decider）と、(2) p が子を残す `pre_restart` で再起動し、後半が生き残りの c1 に
`Recreate` を送るとき（原典では、c1 を止めたのが p でなければ c1 は `toDie` に入らないので生き残りになる。fraktor は前提 3 の差で
c1 に印を付けて待つので、(2) は前提 3 の差と重なる）である。

**原典で作り直されたあと**（コードの読み）：`terminate` が足した suspend（`dungeon/FaultHandling.scala:203`）は、`finishCreate` の
`resumeNonRecursive` 1 回（`:172`）では解けない（開始の失敗の suspend と合わせて 2、all-for-one の `Suspend` があれば 3 で、解くのは
1 つ）。作り直された c1 はインスタンスを持ち、`preStart` がもう 1 回走るが、suspend されたまま残り、通常のメッセージを取らず、
止まりもしない。fraktor の c1 は止まる（`is_actor_terminated` が真）。見える差は「止めた、開始に失敗したアクターが止まるか」と
「`preStart` がもう 1 回走るか」である。原典の振る舞いのほうが止める要求を取り消す形だが、**Pekko の意味論が先**の決まりにより
原典と違うと書く。**根拠の強さ**：原典の側はコードの読み、fraktor の側は Quint のモデル（本番の形を写したもの）の `run` で、
どちらも走らせていない（本番の 644ba80 でも Pekko でも実測していない）。直すときは、原典どおり `Termination` で待つアクターを状態 1 にし、`faultRecreate` の `isNormal` が偽の枝
（`faultResume(null)`）と `faultCreate` の上書きを写す（11.13.6 の「届かない分岐は書かない」、Quint の `faultRecreate`、11.13.6 の
`post_restart` の失敗の停止が頼る状態 2 も一緒に見直す）。この差は main からある（段 4a も停止中のアクターを再起動しない。11.12.18）。#348 の設計（届く条件、直したあとの形、テスト、Quint）は
11.13.24 に書いた。

`Create`、`Terminate`、`ChildTerminated` はどの状態でも取っておかない。1 通を処理するたびに状態を求め直し、状態が下がったら
（子を待つから suspend へ、suspend から既定へ、子を待つから既定へ）、取っておいた列を、届いた順のまま、メールボックスの列の
残りより先に処理する。取っておいたものを処理する間にも、状態に応じて取っておく（原典の `invokeAll` の `rest.reversePrepend
(unstashAll())`）。閉じたら、取っておいた列は捨てる（原典は dead letters へ流す。11.12.3 と同じく段 4c）。

実装の形：取り置きの判定と列は、セルの型（`ActorCell` か、セルが持つ小さな型）の振る舞いにする（rich-domain-model）。
`MailboxCell::system_invoke` は、1 通を受け取り、手元の列（その 1 通と、状態が下がったときに戻した列）を空になるまで処理して
返す。メールボックスの側（`Mailbox`、`MailboxRun`、`mailbox_scheduling.qnt`）の遷移は変えない。メールボックスから見ると、1 通の
system message の処理が長くなるだけである。

状態を求めるには、suspend の数をメールボックスから読む（原典 `calculateState` の `mailbox.isSuspended`）。生成の引き継ぎ
（11.13.7）も数を読む（原典 `mailbox.suspendCount`）。今の本番の読み口は `is_open_and_suspended` だけで、`is_suspended` は
テストの補助（`mailbox_test.rs`、`mailbox_status_test.rs` の `#[cfg(test)]` の impl）にしかない。4b は、読み口を次の形にそろえる。
セルの側に suspend の数を別に持つことはしない（`MailboxStatus` と二重になる）。

| 読み口 | 形 | 使うところ |
|:---|:---|:---|
| `MailboxStatus::suspend_count`、`Mailbox::suspend_count` | 足す。`pub(crate)`。状態の語の suspend の数（原典 `suspendCount`） | 生成の引き継ぎ（11.13.7） |
| `MailboxStatus::is_suspended`、`Mailbox::is_suspended` | テストの補助から本番へ移す。`pub(crate)`。数が 1 以上か（原典 `isSuspended`） | 状態の計算（この節）、`faultRecreate` と `faultCreate` の確かめ（11.13.6）、テスト |
| `MailboxStatus::is_open_and_suspended`、`Mailbox::is_open_and_suspended` | 消す | 4a の取り置きの判定だけが使っていた |

状態を求めるのは、そのアクターの実行の中だけで、閉じたあとは求めない（閉じたら取っておいた列を捨てて返す）ので、閉じたかを
合わせて読む形は要らない。

4a の `ParentEntry.held` は、この取り置きの `Failed` になる。4a の「親が suspend されている間の子の失敗は取っておく」「親の
suspend が 0 に戻ったら届いた順に判断する」「親が閉じたら捨てる」「子が表に無ければ捨てる」（11.12.6）は、それぞれ、
`StashWhenFailed`、状態が下がったときの戻し、閉じるときの捨て、11.13.4 の 1 になる。原典と同じく、取り置きは親の
`Failed` の処理の中で起きるので、見回り（11.12.18 の「取り置きの解放の見回り」）は要らない。

**子を待つ間の `Recreate`**（#254 のコメントの 1）：4a は、停止中か子を待つアクターへの再起動を飛ばした（11.12.18）。4b は、
`Recreate` を取っておき、待ちのあとで処理する。待ちが `Recreation` なら、後半のあとにもう 1 回再起動し、再起動の回数が原典と
合う。`Creation` なら、作れたあとに再起動する（作るのがまた失敗すれば、取っておいた `Recreate` は `faultCreate` に落ちる）。
`Termination` なら、閉じるときに捨てられる（原典では `faultRecreate` の `isNormal` の検査が再起動を止める。fraktor は上の
`Termination` の状態で取っておく。インスタンスのある止まるアクターは、どちらでも再起動しない。インスタンスの無い止まるアクターは、
原典では `faultCreate` に落ちて作り直される。**原典と違う**。上の「この筋書きは段 4b で起きる」）。
入れ子にはならない：取っておいた `Recreate` を処理する時点で、前の再起動は後半まで終わっている（Quint の
`recoveryNotNested`。負の対照 `NoStashWhileWaiting`）。

#### 11.13.9 11.12.18 で 4b に回した差を消す

| 11.12.18 の行 | 4a の形 | 4b の形 |
|:---|:---|:---|
| decider の panic のあとの子の再開 | 親の `resume_after_restart` に記録し、後半の終わりに `Resume` | 消える。親の後半が、生き残りの子として `Recreate` を送る（11.13.6）。子は再開でなく再起動される（原典） |
| decider が panic した親の suspend | 親を失敗させる時点で実行器が suspend する | 親の実行の中の `handleInvokeFailure`（11.13.3）。I4 の例外が消える |
| 取り置きの解放の見回り | 取り置いた失敗の数を数え、実行のあとに親の表を見回る | 消える（11.13.8） |
| `Kill` の生き残りの子 | 後半が同期に再起動する子から、`dying` にいる子、待っている子、作られていない子を外す（下の直しを参照） | 消える。どの失敗でも、後半が生き残りの子のすべてに `Recreate` を送る（11.13.6） |
| 停止中か、子を待っているアクターの再起動 | 停止中のアクターは再起動しない。all-for-one と `Kill` の生き残りでは、子を待つ兄弟を飛ばす | `Recreate` を取っておく（11.13.8）。停止中のアクターでは閉じるときに捨てられ（開始に失敗した停止中のアクターでは原典と違う。11.13.8）、子を待つアクターでは待ちのあとに再起動する |
| all-for-one のインスタンスの無い兄弟 | 最初の `Create` を処理していない兄弟は、その `Create` に任せる。開始に失敗して判断の済んだ兄弟には `Create` | どの兄弟にも `Suspend` と `Recreate`（11.13.5） |
| セルの無い親の decider の panic | 子にすぐ `Resume` | function ref の親では同じ（11.13.4）。`Resume` は原因の有無を持つ。`/user` では `/user` の失敗になり、系が終わる（#335。11.13.21） |
| 失敗の記録 | `Failure` に、子の戦略と、それを受け継ぐかを入れる | 子の戦略は親の表の子の記録に置き、`Failure` からは外す（11.13.4） |
| メールボックスの読み口 `is_open_and_suspended` | 取り置きの判定に使う | 消える。読み口は `suspend_count` と `is_suspended` になる（11.13.8） |

**11.12.18 の `Kill` の行の直し**（#254 のコメントの 3）：4a の実装（`finish_recreate` の `survivors`）は、`dying` にいる子に
加えて、子を待っている子（`is_waiting`）と、作られていない子（`is_created` が偽）も外している。11.12.18 の行をそのとおりに
直した（この PR の 11.12.18 の差分）。4b では、この行の振る舞いそのものが上の表のとおり消える。

#### 11.13.10 回復の重なりの深さ 1（#251 の 2 件）

`run_recovery(failures = 3, max_retries = 3)`（`do_not_nest`）の流れ（D4b-1 の A）：

1. 親が `"go"` を処理し、子 `bob` を作る（名前を予約し、`Create` を積む）
2. `bob` の実行が `Create` を処理し、`pre_start` が失敗する。`bob` を suspend し、親の列に `Failed(bob)` を積む
3. 親の実行が `Failed(bob)` を処理する。decider が panic し、親の失敗になる。親を suspend し、`healthy` に `Suspend` を送り
   （`bob` は張本人なので送らない）、親の親（テストの `Guardian` アクター）の列に `Failed(parent)` を積む
4. 親の親の実行が `Failed(parent)` を処理し、親の生成のときに渡された戦略（`one_for_one(max_retries)`）の Restart で、親に
   `Recreate` を送る
5. 親の実行が `Recreate` を処理する。`pre_restart` が範囲を 1 にし、子を止めないので、その場で後半に進む。`post_restart` が
   深さ 1 を記録し、生き残りの `bob` と `healthy` に `Recreate` を送る。後半の終わりで古い振る舞いの枠が捨てられ、範囲は 0 に戻る
6. `bob` の実行が `Recreate` を処理する。インスタンスが無いので `faultCreate` から作り直し、`pre_start` がまた失敗する（2 に戻る）。
   `healthy` の実行は、`Suspend` のあとの `Recreate` で再起動される（D4b-1）
7. 2〜6 を 3 回繰り返し、4 回目の開始が成功する。試行 4、親の再起動 3、深さ 1

どの段も別の system message で、別の実行で進む。親の再起動（5）の中で `bob` の `pre_start` が走ることも、`bob` の失敗の判断
（3）が走ることも無い。`bob` の 2 回目の失敗の判断は、親の列の `Failed` で、親の後半が返ったあとの親の実行で行われる。深さ 1 は、
4a の「生成は `Create` を処理する子の実行でだけ」に加えて、「判断は親の実行でだけ、再起動は自分の実行でだけ」で保たれる。

`max_retries = 2`（`obey_parent_retry_limit`）では、3 回目の親の `Failed` で再起動の許しが出ず、親の親が親に `Terminate` を送る。
親の実行が T1 で `healthy` と `bob` に `Terminate` を送って待ち、両方の `ChildTerminated` のあとで閉じる。`bob` は suspend のまま
`Terminate` を処理する。試行 3、再起動 2、深さ 1、親と子が止まり、`bob` についての終了のフックは 1 回で、4a と同じである。

D4b-1 の A では、`healthy` が親の再起動のたびに作り直される。`run_recovery` のうち、`healthy_creations == 1` と、再起動のあとの
値が 1 であることの 2 つの assert（`:519-520`）は落ちるので、triage へ差し戻して原典の振る舞いを確かめる形に直す（オーナー決定、
2026-11-27。11.13 の冒頭）。深さ（`restart_depths`）、試行の数、再起動の数、停止、通知の数は変わらず、その assert は書き換えない。

#### 11.13.11 不変条件と Quint

**`mailbox_scheduling.qnt`**：遷移は変えない。1 つのメールボックスから見ると、取り置き（11.13.8）は 1 通の system message の
処理の中で起き、列と印の扱いは変わらない。I12（system message は失われない）は、取り置きの列を「処理済み」と「列の中」の間の
置き場所として含む。閉じるときに捨てる扱いは 11.12.3 のまま。

**`actor_termination.qnt`**：段 4a の実行器の判断（`decide` の動作）を消し、4b の形を書いた。`runSys` が処理する system message に
`Suspend`、`Resume(caused)`、`Recreate`、`Failed(子, 開始の失敗か)` を足し、各アクターに取っておいた列（`stash`）と張本人
（`failed`）を足した。判断は、親の `runSys` が `Failed` を処理するときに行い、決め方（Restart、Stop、decider の panic）は
`runSys` の引数で選ぶ。ガーディアン（ROOT）の下の子の失敗は、その場で判断する（引数 `rd`）。p の戦略は、始めに one-for-one か
all-for-one を選ぶ（`afo`）。`runSys` は、処理の前の状態で取っておくかを決め、処理のあとで状態が下がったら、取っておいた列を
列の先頭へ戻す。1 手で 1 通を処理するので、列の先頭へ戻すことは、原典の `invokeAll` が残りの前に処理することと同じ順になる。

| 動作 | 実装で当たるところ |
|:---|:---|
| `spawn` | 生成の手順（11.12.2）。子の列は `Create` と、親の suspend の数だけの `Suspend`（11.13.7）。親が suspend されていても、`Recreation` で待っていても作れる（`pre_restart`、子の終了のフック、外からの生成） |
| `runSys`（`runSysWith`） | 実行が system message を 1 件処理するか、取っておく。`Failed` は 11.13.4、`Recreate` は 11.13.6、`Suspend` と `Resume` は 11.13.7、取り置きは 11.13.8。`Recreate` の後半の `post_restart` は、引数 `ok` が偽なら失敗し、その場で止まる（11.13.6）。`Recreate` の前半の `pre_restart` は、`runSysWith` の引数 `preOk` が偽なら panic し、panic が無かったときと同じに進む（#336。11.13.20）。`runSys` は `preOk` を真にした形 |
| `receive` | 実行が通常のメッセージを 1 件処理する。失敗すれば 11.13.3 |
| ほか | 4a と同じ（`send`、`stop`、`tellRest`） |

足した不変条件：

| 不変条件 | 中身 | 何を表すか |
|:---|:---|:---|
| `noReceiveUnderAFailedParent` | 張本人の記録がある（親に失敗を知らせ、答えを待つ）アクターの子は、通常のメッセージを処理しない | 再帰の suspend（11.13.3、11.13.7。D4b-1 の A） |
| `decideWithInstance` | 親が `Failed` を判断するのは、親にインスタンスがあるときだけ | `StashWhenFailed`（11.13.4、11.13.8） |
| `recreateWhileSuspended` | `faultRecreate` と `faultCreate` が走るアクターは suspend されている | 原典の assert。suspend と `Recreate` の対（11.13.6） |
| `stashOnlyWhileSuspended` | 取っておいた列があるのは、suspend されているか子を待っているアクターだけ | 状態が下がったら戻す（11.13.8） |
| `aFailedRestartOnlyStops` | `post_restart` に失敗したアクターは、`Failed` を判断せず、`Recreate` を処理せず、通常のメッセージを処理しない（閉じるまで） | `post_restart` の失敗の、その場の停止（11.13.6） |

4a の不変条件は、`oneRetryPerDecision` を除いてすべて残した（`recoveryNotNested`、`settledMeansResumed`、`noReceiveWhileWaiting`
など）。`settledMeansResumed` は、何も進行中でない（system message の列が空で、通知が残っていない）ときに、インスタンスのある
（または作られる前の）アクターの suspend が 0 で、取っておいた列も空であることに強めた。ただし、開始に失敗したまま残された
アクター（function ref の親の decider の panic。11.13.4）の下のアクターは除く（#335 の前はガーディアンでも除いていた。11.13.21）。`oneRetryPerDecision` は、4a の「判断のまだの開始の
失敗に届いた 2 通目の `Create` は何もしない」（11.12.2）を表していた。4b では、失敗ごとに `Failed` が届き、親の失敗の `Suspend`
で数が合うので、原典どおり 2 通目の `Recreate` も作り直す（11.12.2 の「原典との関係」の形）。4a の決まりを 4b に残すと、2 通目が
答えるはずの `Suspend` が解かれずに残る（負の対照 `IgnoreUndecidedRecreate`）。そのため、この不変条件と、負の対照
`RetryUndecided` は消した。

負の対照（4b で足したもの。`initWith(<誤り>, afo)` から始める `run` が、毎回の `quint test` で確かめる）：

| モード | 誤り | 破れる不変条件 | 確かめる `run` |
|:---|:---|:---|:---|
| `NoSuspendChildren` | 失敗が、失敗した本人だけを suspend する（段 3、4a の形） | `noReceiveUnderAFailedParent` | `noSuspendChildrenLetsAChildReceiveUnderAFailedParentTest` |
| `NoStashWhenFailed` | suspend された親が、子の `Failed` をその場で判断する | `decideWithInstance` | `noStashWhenFailedDecidesWithoutAnInstanceTest` |
| `NoStashWhileWaiting` | 子を待つアクターが、`Recreate` などをその場で処理する | `recoveryNotNested` | `noStashWhileWaitingNestsTheRestartTest` |
| `DropRecreateWhileWaiting` | 子を待つアクターに届いた `Recreate` を捨てる（4a の飛ばし）。前の `Suspend` は取っておく | `settledMeansResumed` | `dropRecreateWhileWaitingLeavesTheActorSuspendedTest` |
| `IgnoreUndecidedRecreate` | 判断のまだの開始の失敗に届いた `Recreate` は何もしない（4a の 2 通目の決まり） | `settledMeansResumed` | `ignoreUndecidedRecreateLeavesTheChildSuspendedTest` |
| `NoSurvivorRecreate` | 後半が、残した子に `Recreate` を送らない（4a の、`Kill` 以外の形） | `settledMeansResumed` | `noSurvivorRecreateLeavesTheChildSuspendedTest` |
| `NoChildCheck` | 親が、`Failed` の世代を表と照らさずに判断する | `recreateWhileSuspended` | `noChildCheckRecreatesAnUnsuspendedChildTest` |
| `NoSuspendInheritance` | suspend された親の下で作られた子に、親の suspend の数の `Suspend` を積まない（`Children.scala:340` の抜け） | `noReceiveUnderAFailedParent` | `noSuspendInheritanceLetsANewChildReceiveUnderAFailedParentTest` |
| `ResumeWithoutCause` | `faultResume` が、張本人の子にも原因なしの `Resume` を送る（`resumeChildren` の原因の引き継ぎの抜け。設計の途中で仕様が一度踏んだ誤り。11.13.16） | `noReceiveUnderAFailedParent` | `resumeWithoutCauseLeavesThePerpetratorFailedTest` |
| `NoSuspendFirst` | all-for-one が、失敗していない兄弟に `Suspend` を送らずに `Recreate` を送る（`suspendFirst` の抜け） | `recreateWhileSuspended` | `noSuspendFirstRecreatesAnUnsuspendedSiblingTest` |
| `SuspendThePerpetrator` | 失敗（11.13.3 の 3）が、張本人に記録した子にも `Suspend` を送る（`exceptFor` の抜け） | `settledMeansResumed` | `suspendThePerpetratorLeavesItSuspendedTest` |
| `StopAtTheTail` | `post_restart` の失敗の停止が、列の末尾に `Terminate` を積むだけ（4a の `self.stop`） | `aFailedRestartOnlyStops`**（段 4b の仮の性質。原典の性質ではない。#301 で見直す。11.13.6、11.13.15）** | `stopAtTheTailDecidesAKeptFailedTest`（状態 1 で取っておいた `Failed`）、`stopAtTheTailRunsAKeptRecreateTest`（状態 2 で取っておいた `Recreate`。#254 のコメントの 1） |
| `HandleRecreateUnderCreation` | 子を待っているアクター（`Creation` の待ちを含む）が、`Recreate` を取っておかずにその場で処理する（`NoStashWhileWaiting` から `Creation` の待ちの `Recreate` だけを除いたもの。`Recreation` の待ちでは `NoStashWhileWaiting` と同じで、`recoveryNotNested` が破れる） | `retryWithoutTheAttemptsChildren`（`Creation` の待ち。この仕様では踏めない。11.13.11）、`recoveryNotNested`（`Recreation` の待ち） | `handleRecreateUnderCreationRunsInsideTheWaitTest` |
| `UntoldEscalation` | c6a52e7 の `tell_parent = false`（#319）。トップレベルの p（親のセルが無い）が、one-for-one で子の escalation でない失敗を判断し、その decider（子が自分の子に当てる戦略のもの、と読む。11.13.4 の「判断するのは親の戦略だけ」の Quint の段落）が panic したとき、p の失敗を誰にも知らせない。原典は親の戦略だけで判断し、どの失敗でも親に知らせる（`dungeon/FaultHandling.scala:313-314`、`:226-234`）。2026-11-28 に足し、同日の直し 2 回目で c6a52e7 の条件に絞った | `settledMeansResumed`（c1 が `receive` で失敗して g を suspend し、p が c1 の失敗の判断で失敗する。何も進まないまま、p、c1、g の 3 つが suspend の数 1 で残る。c6a52e7 で実測した `[1, 1, 1]` と同じ形） | `untoldEscalationLeavesTheParentSuspendedTest`。境：`untoldEscalationStillTellsAnEscalatedFailureTest`（c1 の escalation の失敗では、p の decider の panic はガーディアンに知らされ、p の列に `Recreate` が積まれる。誤りの run ではなく、モードの境を固定する run） |
| `PreRestartPanicAborts` | catcher の下で panic した `pre_restart` で再起動が終わる（子の待ちも後半も来ない）。原典は `PreRestartException` を publish して続ける（`dungeon/FaultHandling.scala:104-114`）。2026-11-29 に足した（#336、11.13.20） | `settledMeansResumed` | `preRestartPanicAbortsLeavesTheActorSuspendedTest` |
| `PreRestartPanicFatal` | panic した `pre_restart` が `FailedFatally`（`fatal`）を立てる。原典で立てるのは `:299` だけ。2026-11-29 に足した（#336、11.13.20） | `aFailedRestartOnlyStops`（段 4b の仮の性質。#301 で見直す） | `preRestartPanicFatalRunsALaterRecreateTest` |
| `GuardianIgnoresFailure` | ガーディアン自身の失敗で何もしない（#335 の前の main の形）。decider の panic は `Resume(true)`、開始の失敗はそのまま、`/user` への `Kill` は何もしない。2026-11-29 に足した（#335、11.13.21） | `aDownGuardianLeavesNoActor` | `guardianIgnoresFailureLeavesTheTopLevelActorTest` |
| `GuardianKeepsSpawning` | `/user` が倒れたあとも、トップレベルのアクターを作る（生成の拒否の抜け）。2026-11-29 に足した（#335、11.13.21） | `aDownGuardianLeavesNoActor` | `guardianKeepsSpawningStartsATopLevelActorTest` |
| `DecideUnderADownGuardian` | `/user` が倒れたあとも、トップレベルの失敗を判断する（原典は止まる途中の `/user` が `Failed` を取り置く。`ActorCell.scala:501-519`）。2026-11-29 の 2 回目の直しで足した（#335、11.13.21） | `guardianGoesDownOnce`、`noDecisionUnderADownGuardian` | `decideUnderADownGuardianGoesDownTwiceTest` |

4a の負の対照のうち、`ResumeAfterStartFailure`、`ResumeOnRestart`、`CreateInsideRestart`、`RetryUndecided` は消した。前の 3 つは
実行器の判断（判断のあとの `Resume`、判断の中の同期の作り直し）の誤りで、判断が親の `Failed` になると、その遷移そのものが
無くなる。`ResumeOnRestart` が表していた「待つ間に通常のメッセージを処理する」は `noReceiveWhileWaiting` に残り、4b では待つ間の
`Resume` は取っておかれる。`CreateInsideRestart` が表していた深さ 2 は、`NoStashWhileWaiting` が 4b の形で表す。残した 4a の
負の対照（11 個）は、`run` を 4b の動作で書き直した（`receive` の失敗と開始の失敗は、親の `Failed` か、ガーディアンのその場の
判断を経る）。

正しい形の `run` は 19 本である（4b の 18 本と、`Creation` の待ちを固定する `aRecreateWhileWaitingInCreationIsKeptTest`）。2026-11-29 に #335 の 4 本を足して 23 本、同日の 2 回目の直しで 1 本を足して 24 本になった（11.13.21）。
4a の 9 本のうち 7 本（`aStopBehindTheCreateRunsAfterPreStartTest` ほか）は残し、開始の失敗と
再起動を経るものは 4b の動作で書き直した。残りの 2 本は、`anEscalatedStartFailureIsRetriedAfterTheParentRestartTest` を 4b の
動作で書き直し、`twoQueuedCreatesRetryOncePerDecisionTest` を `twoRecreatesBehindAFailedStartAreBalancedTest` に置き換えた。
それに 9 本を足した。下の表は、書き直した 1 本、置き換えた 1 本、足した 9 本である。

| `run` | 確かめること |
|:---|:---|
| `anEscalatedStartFailureIsRetriedAfterTheParentRestartTest` | #251 の形。decider の panic で親が再起動され、親の後半の `Recreate` で、子の開始のやり直しが子の実行で走る（深さ 1） |
| `twoRecreatesBehindAFailedStartAreBalancedTest` | 4a の高 1 の重なりを原典の形で。子の列に `Recreate`、`Suspend`、`Recreate` が並び、1 通目がまた失敗し、2 通目が作り、2 回目の失敗の判断が再起動する。suspend が 0 に戻る |
| `aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest` | #254 の 1。子を待つ c1 に届いた `Suspend` と `Recreate` が取っておかれ、待ちのあとで処理され、c1 は 2 回再起動する |
| `anAllForOneRestartRestartsASiblingThatHasNotStartedTest` | #254 の 2。最初の `Create` の前の兄弟の列が `Create`、`Suspend`、`Recreate` になり、再起動が 1 回数えられる |
| `aParentsRestartRecreatesTheChildrenItKeepsTest` | D4b-1 の A。親の失敗が子を suspend し、親の後半の `Recreate` が子を再起動して解く |
| `aFailedFromAnOldChildIsDroppedTest` | インスタンスの無い親が子の `Failed` を取っておき、作り直したあとで戻す。その子が止まって同じ名前で作り直されていれば、古い世代の `Failed` は捨てられる |
| `aChildCreatedUnderASuspendedParentGetsItsSuspendsTest` | `Children.scala:340`。失敗の答えを待つ p の下で作った c2 の列が `Create`、`Suspend` になり、p の後半の `Recreate` で解かれる |
| `aChildCreatedWhileTheParentWaitsIsRecreatedSuspendedTest` | 同じく、p が自分の再起動で子を待つ間に、止まった c1 を同じ名前で作り直す（子の終了のフックの形）。新しい c1 は suspend されたまま、p の後半の `Recreate` を受ける |
| `aResumeAnswersThePerpetratorsFailureTest` | function ref の親（`rootIsAFunctionRef`。#335 の前はガーディアン）の decider の panic で p が `Resume(true)` を受け、張本人の c1 にだけ原因つきの `Resume` が届き、c1 の張本人の記録が消え、g が動き出す |
| `aFailedPostRestartStopsBeforeAKeptFailedTest` | c1 が g の `Failed` を取っておいた（状態 1）まま、再起動の `post_restart` に失敗する。c1 はその実行で `Termination` の待ちに入り、`Failed` を判断せずに閉じる。`post_stop` は回らない |
| `aFailedPostRestartStopsBeforeAKeptRecreateTest` | #254 の 1 の筋書きで、待ちのあとの後半の `post_restart` に失敗する。c1 は子が無いのでその実行で閉じ、取っておいた `Recreate` は回らない。段 4b の仮の振る舞い（原典では取っておいた `Recreate` が戻る。11.13.6） |

**`pre_restart` の panic と `isFailedFatally`（原典の行）**：原典で `FailedFatally` を立てるのは `dungeon/FaultHandling.scala:299`
（`finishRecreate` の `catch`）の 1 か所だけである。`faultRecreate` の `preRestart` の panic（`:102-108`）は
`PreRestartException` を publish し、`finally` で `clearActorFields(failedActor, recreate = true)` をする（`:109-111`）。**`FailedFatally` を
立てない**ので、そのあとの `:114` の `if (!setChildrenTerminationReason(ChildrenContainer.Recreation(cause))) finishRecreate(cause)` は、
panic のない `preRestart` のあとと同じに進む。`toDie` が空なら（子がいない、または `preRestart` が panic する前に子を 1 つも止めて
いない）、その場で `finishRecreate` へ進む。`toDie` が空でなければ（既定の `preRestart` が子を止めたあとで panic した、など）、
`Recreation` で子を待ち、最後の子の終わりで `finishRecreate` へ進む。その待ちの間に届く `Recreate` は取っておかれる（状態 2。
11.13.8）。`SupervisorSpec.scala:421-460` の筋書きは子の無いアクターなので、その場で進む。もし、この後にもう 1 回 `Recreate` が来れば、`:104` の
`if (!isFailedFatally)` は真で、`preRestart` は**もう 1 回走る**（同じく `postRestart` も走る）。一方、`post_restart` の失敗の筋書き
（`:298-302`）では `:299` で `FailedFatally` を立てるので、`:104` の条件が偽で、`preRestart` は走らない。**2 つを混ぜない**：
11.13.6 の「3 が失敗したとき」の (b) は `post_restart` の失敗の話で、`pre_restart` は飛ぶ。`pre_restart` の panic は `isFailedFatally`
を立てない。

**直した形（#336、2026-11-29。11.13.20）**：catcher のある系では、今のコードも `pre_restart` の panic を捕まえ、`FailedFatally` に
当たる `fatal` を立てずに `:114` と同じ道を進む（`executor_value.rs:3994-4008`）。原典と違うのは出すイベント（cause の名前が
`RuntimeException` になり、cause の文が無い）と、escalation と `Failed` の判断のあとの `sender()`（11.13.20 の「fraktor の今」）である。直した形では、原典どおり `PreRestartException` の `Error`（cause の文は
`<path>: exception in preRestart(<元の原因>, <メッセージ>)`、message は panic の文、source は失敗したアクター自身のパス）を publish
して再起動を続ける（`dungeon/FaultHandling.scala:104-114`、`Actor.scala:225-236`）。原典のテストはこれに頼っている
（`SupervisorSpec.scala:421-460`「attempt restart when exception during restart」。`EventFilter[PreRestartException]("Don't wanna!", occurrences = 1)`
のあとも `Ping` に `PongMessage` を返す。同じケースは `PostRestartException` の 1 回も数えるので、green になるには #301 の形も要る）。
`pre_restart` の panic は `FailedFatally` を立てない。Quint は `restartActor` の引数 `preOk` と負の対照 `PreRestartPanicAborts`、
`PreRestartPanicFatal` で、この前提を毎回確かめる（11.13.20）。std の `ActorSystem::new` は、`ChannelBoundary` が返す既定の `UnwindCatcher` を入れ、原典どおり
いつも捕まえる（オーナー決定、2026-11-29。11.13.20 の直した形の 1）。catcher の無い系は、catcher を返さない境界（`no_std` の核、
上書きしない自前の境界）と test-support の `ActorSystem::without_failure_catcher` だけになり、そこでは `pre_restart` に限らずどの panic も段 3 の巻き戻りで系を終わらせる。
`no_std` と `panic = "abort"` は環境の違い（std では原典どおり捕まえる）、catcher を外す公開の設定が無いことは原典と違い、直すのは
#393（`reference.conf:90`）。

`Creation` の待ちの間の取り置き：**正しい形の `run` では、`Creation` の待ちの間に `Recreate` を取っておく筋書きを、
`actor_termination.qnt` は持たない。この仕様では、その筋書きを作れない**。c1 が `Creation` で待つ間（開始のやり直しで、前の
試みの g を待つ間）に、c1 から p へ `Failed` が届かず、p が c1 に `Recreate` を送る手が無い（やり直しの `pre_start` は待ちの
あとに走る。`receive` はインスタンスが無いので走らない）。`Recreate` を送れるのは p だけだが、モデルに外から p に `Recreate` を
届かせる手が無い（`send`、`stop`、`spawn`、`runSys` のどれも、p の `Failed` の判断からしか `Recreate` を作らない）。原典では、
`Creation` も `WaitingForChildren` なので `Recreate` は `SuspendedWaitForChildrenState` で取っておかれる（`ChildrenContainer.scala:58-59`、
`ActorCell.scala:515-520`）。そのため、`Creation` の待ちの間の取り置きそのものは、**Quint でも単体テストでも段 4b では確かめない**
（外から `Recreate` を届かせる口が今のコードに無い。11.13.12）。**段 4c に回す**。取っておく筋書きの型は、`Recreation` の待ち
（`aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest`。#254 の 1）と、`suspend` された状態の `Failed`（11.13.8）で固定する。

待ちの間の扱いの誤りは、負の対照 `HandleRecreateUnderCreation`（待ちの `Recreate` を、`Creation` を含むどの待ちでも取って
おかない）で表す。この仕様では、この誤りが `Creation` の待ちで動く筋書きを作れないので、動くのは `Recreation` の待ちだけで
ある（`NoStashWhileWaiting` と同じ）。正しい形の `run`（`aRecreateWhileWaitingInCreationIsKeptTest`）は、c1 が `Creation` で
待ち、g がまだ子として残ることを固定する。このモードの `run`（`handleRecreateUnderCreationRunsInsideTheWaitTest`）は、同じ並びで
c1 が `Creation` で待ち、g がまだ子として残ることを固定する。この 2 つの `run` は、モード（`initWith` の引数）と、最後に
`sysStep("g", false)` を 1 手足して第 2 の `expect` を見る点が違う。**その差は `Creation` の待ちでの取り置きとその場での処理の差
ではない**（`Creation` の待ちの間に `Recreate` が来る筋書きを作れないので、どちらの `run` もその状態を通らない。11.13.16）。

現行の CI はこの仕様の `run` 74 本を実行する（#349 の内訳は 11.13.17 (b)）。#335・#336 の時点では 58 本だった（2026-11-29 に #336 の 4 本（正しい形 2 本、負の対照 2 本。11.13.20）と #335 の 8 本（正しい形 5 本、負の対照 3 本。11.13.21。1 回目の 6 本と、同日の 2 回目の直しの 2 本）を足した。内訳は正しい形 26 本、負の対照 31 本、負の対照のモードの境 1 本。それまでは 46 本で、正しい形 19 本、負の対照 26 本、負の対照のモードの境 1 本。46 本の版の正しい形は、`Creation` の待ちを固定する `aRecreateWhileWaitingInCreationIsKeptTest` を足した 19 本。負の対照は 4a の 11 本と 4b の 15 本で、`StopAtTheTail` が 2 本。境の 1 本は `untoldEscalationStillTellsAnEscalatedFailureTest` で、モードから始めるが、誤りの無い形でも通る。2026-11-28 に `UntoldEscalation` の 1 本を足し（45 本）、同日の直し 2 回目で境の 1 本を足した。それまでは 44 本、負の対照 25 本、4b の 14 本）。各 `run` の名前は `Test` で終わる（`scripts/quint-check-specs.sh` が確かめる）。

**探索の届く深さと、決まった筋書きの `run`**：CI の `quint run`（20 手・1 万本）は、筋書きの長い状態に届かないことがある。
**24 本の負の対照の検出率は、42 本の版では測っていない**（段 4a の 31 本の版の計測のまま残っていた）。44 本の版では測ったが、
**20 手・1 万本では、検出する本数（およそ 18/24）は同じでも、どのモードが落ちるかは実行ごとに違う**。seed は実行ごとに
ランダムなので、1 回の 3 連の計測で「そのモードが必ず見つかる／見つからない」を決めることはできない。次が、同じ `.qnt` に対する
3 組の独立した計測（各 3〜5 回）の実測である（11.13.16）。

| モード（20 手・1 万本） | 設計の前の計測（3 回） | 答え合わせの計測（3 回） | この版の計測（5 回 × 2 組） |
|:---|:---|:---|:---|
| `DropRecreateWhileWaiting` | 0/3 | 0/3 | 0/5・0/5 |
| `NoChildCheck` | 0/3 | 0/3 | 0/5・0/5 |
| `ResumeWithoutCause` | 0/3 | 0/3 | 0/5・0/5 |
| `IgnoreUndecidedRecreate` | 1/3 | 0/3 | 0/5・0/5 |
| `SuspendThePerpetrator` | 1/3 | 0/3 | 1/5・4/5 |
| `HandleRecreateUnderCreation` | 0/3 | 3/3 | 5/5・5/5 |
| `NoSuspendFirst` | 3/3 | 0/3 | 5/5・5/5 |
| ほかの 17 本 | 3/3 | 17 本のうち 16 本が 3/3 | 5/5・5/5 |

つまり、**「必ず見つかる」と言えるのは `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause` の 3 本が必ず
見つからない側で、あとは seed 次第**である（`HandleRecreateUnderCreation` と `NoSuspendFirst` は、前の 2 つの計測の片方ずつで
0/3 と出たが、この版の 10 回の計測では全部見つかった）。どの実行でも 18〜19/24 が 3 回中に少なくとも 1 回見つかる。24 本のうち
`DropRecreateWhileWaiting`、`IgnoreUndecidedRecreate`、`NoChildCheck`、`ResumeWithoutCause`、`SuspendThePerpetrator` は、
40 手・5 万本では 2 回とも見つかる（11.13.16）。あとから足した `UntoldEscalation` は、c6a52e7 の条件に絞ったあとも、20 手・1 万本で 3 回とも見つかった（11.13.17 の (a)。`scripts/quint_actor_termination_evidence.py modes`）。そのため、これらの状態と誤りは、決まった筋書きの `run`（上の表と負の対照の表）
で固定し、`scripts/quint-check-specs.sh` の `quint test` が毎回確かめる。乱数の探索は、それ以外の筋書きを広く当たるためのもので、
深い状態の回帰を探索だけに任せない。この段落の「見つからない」は探索の実測であって、`run` が落ちることを意味しない（`run` は
46 本とも通る。#335 と #336 のあとは 58 本とも通る。11.13.20・11.13.21）。

仕様の単純化（4a の 11.12.11 の一覧に足すもの、変わるもの）：

- 監督の判断は 3 つ（Restart、Stop、decider の panic）。再起動の許しは、子ごとの窓でなく、全体の回数（`RESTARTS`）で表す。
  all-for-one の許しも 1 回分として数える。`Kill` は入れない（`receive` の失敗と同じ口を通る）
- all-for-one にできるのは p だけ（兄弟は c1 と c2）。ほかは one-for-one
- ガーディアンの判断はその場で行い、decider の panic は、ガーディアンなら `/user` を止め（`stopGuardian`。#335、11.13.21）、
  function ref の親（`fnRoot`）なら、インスタンスのある子に `Resume(true)`、開始に失敗した子には何もしない（11.13.4）。4a の一覧の「監督の判断は 3 つで、all-for-one と `Kill` は入れない」は、この 3 行に置き換わる
- 失敗するのは `receive`、生成（`Create` と、やり直しの作成）、decider の panic、`post_restart`（その場で止まる。11.13.6）、
  catcher の下の `pre_restart` の panic（#336。状態は panic が無かったときと同じ。11.13.20）だけ。
  `post_stop`、子の終了のフックの失敗は入れない（11.13.15）。catcher の無い系（`no_std` の核と `without_failure_catcher`。11.13.20）の巻き戻りも入れない。`post_restart` の失敗は、原典どおりの親の判断（#301）で
  なく、段 4b の停止の形で書く
- `spawn` は、親が `Creation` で待つ間は行わない（親にインスタンスが無く、外からの生成だけが作りうる。その子の suspend は原典でも
  解かれずに残る。11.13.7）。`Termination` で待つ親の下では、原典と同じく作らない（停止中の親は生成を断る）
- 仕様は、`Creation` の待ちの間に `Recreate` が届く筋書きを作れない（上の段落）。この筋書きと、待ちの間の `Recreate` の取って
  おきは、11.13.12 の単体テストで確かめ、Quint では確かめていないと本文に書く（11.13.11、11.13.16）
- 4a の「判断の取り置きは `decide` の前提としてだけ表す」は消える。取り置きは状態（`stash`）に持ち、戻す順と捨てる条件を
  仕様が確かめる

#### 11.13.12 テスト（テストの担当に渡す面）

red のテストを書くのに使える面。観測の口は 2 種類ある：**今の公開 API か testkit**（`ActorRef::tell`、`ActorContext::stop`、
`ActorSystem::run_one`／`run_until_idle`、`SupervisorStrategy`、`EventSink`／`EventFilter`、`TestProbe`、`is_actor_terminated`）で
読めるか、**`pub(crate)` の読み口をテストから読む**かである。`pub(crate)` でしか読めないのは、次の表の `suspend` の行（`Mailbox` の
`is_suspended` と `suspend_count`）だけで、これは testkit ではなく `crates/actor/bundle` の `#[cfg(test)]` の単体テストで読む
（11.13.8 の表で `pub(crate)` にそろえる）。ほかの面は公開 API か testkit で読める：

| 面 | 何を読むか |
|:---|:---|
| フックの回数と順 | `pre_start`、`pre_restart`、`post_restart`、`post_stop` の各回数と順（テストのアクターが共有の記録に積む） |
| 再起動の回数 | 再起動の許しの上限（`SupervisorStrategy::one_for_one(max_retries)`、`all_for_one(max_retries, RestartWindow)`）に達した回で、Restart が停止に変わること（`is_actor_terminated`、`post_restart` の回数）。decider（`Decider = dyn Fn(&ActorRef, FailureKind) -> Directive`）は回数を受け取らないので、decider の引数では読めない |
| suspend | 子が通常のメッセージを処理しないこと（公開 API で読める。親の失敗のあと、判断の前に子へ送ったメッセージが、判断の効果のあとまで `receive` に届かない）。整合のための中を読む場合は、`pub(crate)` の `Mailbox` の `is_suspended` と `suspend_count`（4b で本番の読み口になる。11.13.8）を、`crates/actor/bundle` の `#[cfg(test)]` の単体テストから読む。testkit からは読めない |
| 失敗の publish | イベントの受け手（`EventSink`）が受ける失敗の数と、その子の path |
| 1 手ずつの順 | `run_one` は、通常のメッセージを 1 件渡すまで、system message だけの実行を続けて回す（`run_one_goes_past_a_run_that_handles_only_system_messages`）。そのため、親の `Failed` の処理と子の `Recreate` の処理（どちらも system message だけの実行）は、`run_one` の 1 回では分かれない。開始の失敗（`Create`）も同じ。分けて読むには、次のどちらかを使う。(1) 子の失敗を渡した `run_one` のあとで、親に通常のメッセージを 1 件送る。次の `run_one` は、親の実行が `Failed` を処理してからその通常のメッセージを渡した時点で返るので、そこで子の `pre_restart` がまだ記録されていないことを読む。(2) decider、親の `receive`、子の `pre_restart` が共有の記録に積む順を読む。どちらも、親はメールボックスを持つアクターにする（ガーディアンの下の子は、その場で判断される。11.13.4） |
| 停止と名前 | `is_actor_terminated`、同じ名前で作れるか |

新しい単体テスト（実装の PR で red から始める）：

- 失敗：`receive` の失敗のあと、判断の前に子へ送ったメッセージは、親の判断の効果まで処理されない（11.13.3 の 3）／decider の
  panic の張本人の子には `Suspend` が送られない（suspend が 2 にならず、親の後半の `Recreate` 1 通で動き出す）／1 つの実行で 2 度
  失敗すると、親は 2 回判断する／子の終了のフックの失敗が、親の失敗になって親の親が判断する
- 判断：`Failed` は親の実行で判断される（子の実行が返った時点では、まだ判断されていない。上の「1 手ずつの順」の (1) か (2) で
  確かめる）／suspend された
  親（自分の失敗、開始の失敗）への子の `Failed` は、親の作り直しや再起動のあとで判断される／止まって同じ名前で作り直された
  子の、古い世代の `Failed` は判断されない（decider が呼ばれない）／再起動の回数は、親の表の記録で数えられ、子が作り直されても
  引き継がれる（今と同じ値になること）
- all-for-one：最初の `Create` の前の兄弟は、`pre_start` 2 回、`post_restart` 1 回で、再起動が 1 回数えられる（#254 の 2）／子を
  待つ兄弟は、待ちのあとで再起動される（#254 の 1）／止まる途中の兄弟は再起動されない
- 子を待つ間の `Recreate`：自分の再起動で子を待つアクターに届いた `Recreate` は、後半のあとにもう 1 回の再起動になる（`post_restart`
  が 2 回）。`Creation` の待ちの間に届いた `Recreate` は、取っておかれ、作れたあとで再起動になる（`Recreate` はインスタンスが
  できたあとに届くので `faultCreate` に落ちない。作るのがまた失敗していればインスタンスが無く、`faultCreate` に落ちる）。
  **この筋書きは Quint では作れない**（`actor_termination.qnt` に外から `Recreate` を届かせる手が無い。11.13.11）。単体テストでも
  作れない：`Creation` の待ちの間に外から `Recreate` を届かせる口は、今のコードに無い（`WeakActorSystem` の口は `spawn_child`、
  `try_spawn_child`、`stop`、`run_until_idle`、`run_one`、`is_actor_terminated` だけで、`Recreate` を送るのは実行器の
  `finish_recreate` の `send_system`（`executor_value.rs:3319` の `Create`、`:3328` の `Resume`）だけである。`send_system`（`:572`）は
  `Executor` の私的なメソッドで、外から呼ぶ口は無い。`TestProbe::send`（`test_probe.rs:88`）は通常のメッセージだけである）。
  **そのため、この筋書きは段 4b の確かめ口から外し、段 4c に回す**。段 4c は閉じたメールボックスの system message を dead
  letters にする仕事（11.12.3）で、system message を外から積む口（`ActorRef::send_system_message` 相当）を入れる。その口と一緒に、
  この筋書きを単体テストで固定する。`Recreation` の待ちの間の取り置き（#254 の 1）は、今の口（`run_one` と `stop` の繰り返しと、
  共有の記録）で観測できるので、段 4b のままでよい
- `mark_dying`（前提 3）：親が自分の子を止めた、その親の実行で、親の表に印が付く（原典の `shallDie`）。観測は公開 API の記録で読む：
  子を残す `pre_restart` の中で子 `x` を `context.stop` した親 `g` は、`Recreation` で `x` を待ち、記録は `g:pre_restart`、`x:post_stop`、
  `g:post_restart` の順になる。原典も同じ（`Children.stop` の `shallDie` で `toDie` に入り、`faultRecreate` の `:114` の
  `setChildrenTerminationReason` が真になる）。644ba80 で、`executor_value_test.rs` の
  `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` の道具立て（`x` が子 `y` を持つ形も）で、この順を実測した。
  原典と違う形（親でない呼び手の停止にも印が付く。前提 3）は、直す issue の red として書く：`g` の子 `x` が子 `y` を持ち、`x` を
  `system.stop` で止めて（または `x` が自分を止めて）、`x` が `y` を待つ間に `g` が失敗し、子を残す `pre_restart` で再起動する。
  原典では `g:post_restart` が `g:pre_restart` の直後に来る（`x` を待たない）。644ba80 では `g:pre_restart`、`y:post_stop`、
  `x:post_stop`、`g:post_restart` の順で、`g` が `x` を待つ（`system.stop` の形で実測。自分を止める形は `ActorContext::stop` が同じ
  `Executor::stop` を呼ぶことからの読み）。この red は段 4b の PR では足さず、#347 で足す。**Quint では表さない**（`.qnt` の
  `toDie` は親の 1 手で書き、`stop` は書かない。前提 3）（あとで：#347 の red と Quint は 11.13.23 に書いた。自分を止める形も
  実測した）
- 生き残り（D4b-1 の A）：`pre_restart` で子を残した親が再起動すると、子も再起動される（`Kill` 以外の失敗でも）
- 生成（`Children.scala:340`）：親の失敗の判断の前に、親の `pre_restart`、子の終了のフック、`WeakActorSystem::spawn_child` で
  作った子は、親の判断の効果まで通常のメッセージを処理しない。親が再起動すれば、その子も再起動される（`post_restart` が 1 回）。
  親が止まれば止まる／ガーディアンと function ref の下で作った子は、`Suspend` を受けない
- `post_restart` の失敗：子の失敗の `Failed` を取っておいたまま `post_restart` に失敗したアクターは、その `Failed` を判断せずに
  止まる（decider が呼ばれない）／自分の再起動で子を待つ間に `Recreate` を受け、待ちのあとの `post_restart` に失敗したアクターは、
  2 回目の `pre_restart` を回さずに止まる（`is_actor_terminated`、`pre_restart` の回数）／どちらも `post_stop` は回らない（今と同じ）
- 子の終了のフックの失敗の publish：1 回目は `IllegalStateException` の「handleChildTerminated failed」、2 回目は元の失敗の名前と
  文（11.13.3）
- suspend の数：上のどの筋書きでも、終わったあとに通常のメッセージが届く（suspend が残らない）

#### 11.13.13 実装の最初の工程：洗い出し

#251 の一覧には、段 4b の行が無い（段 3 の 2 件と段 4a の 13 件だけ。回復の重なりの深さの 2 件は 4a と 4b の両方の完了条件）。
4a と同じく（11.12.12 の「一覧に無いテスト」）、実装の最初の工程として、4b で変わる順に頼る既存のテストを洗い出し、運用担当の判定を
受けてから red に入る。テストは書き換えずに上げる。

1. 写しは、11.13.1 の表の形をすべて入れた形で作る（`Failed`、`Suspend`、`Resume`、`Recreate` を system message にし、取り置きと、
   子の suspend と、生き残りの `Recreate` を入れる。D4b-1 は A に決まった）
2. その写しで、テストスイートの全体（testkit を含む `cargo test --workspace`）を流し、落ちたテストを、原典の振る舞いと判定つきで
   #254 に載せる
3. 落ちずに通るが意味が弱まるテストを目で読む。少なくとも、`pre_restart` を上書きして子を残すテスト（`ticket669_spec.rs`、
   `supervisor_misc_spec.rs`、`supervisor_tree_spec.rs`、`supervision_all_for_one_regression.rs`、`executor_value_test.rs` の
   `run_recovery` と `a_retained_child_handles_messages_with_a_fresh_behavior_after_kill_recovery`、`actor_system_value_test.rs`）と、
   段 3 の橋渡しの `Yield` を確かめたテスト（`executor_value_test.rs` の `a_failed_message_is_followed_by_the_restart_before_the_next_message`、
   `a_kill_ends_the_run_and_the_messages_behind_it_go_to_dead_letters` など、`with_catcher("YieldOn…")` の群）を読む。読んだ範囲と
   見つけたものも #254 に載せる

設計の時点で読んで見つけた例：

- `run_recovery` の `healthy` の 2 つの assert（D4b-1）
- `executor_value_test.rs` の `two_queued_creates_retry_a_failed_start_once_per_decision`（`c1_attempts == 4` を確かめる）。4b では、
  2 通目の `Recreate` が作られた `c1` を再起動し、既定の `post_restart` が `pre_start` を回すので、試行の数が増える見込みである
  （4a の「判断のまだの開始の失敗に届いた 2 通目は何もしない」が消える。11.13.11 の `oneRetryPerDecision`）
- `executor_value_test.rs` の `an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create`（記録が
  `["b:pre_start"]` であることを確かめる）。4b では `b` も再起動され、記録に `b` の `post_restart` と 2 回目の `pre_start` が加わる
  見込みである（#254 のコメントの 2。11.13.5）
- 子の終了のフックの失敗で、`IllegalStateException` の「handleChildTerminated failed」を 1 回と数えるテスト（`supervisor_misc_spec.rs`、
  `actor_system_value_test.rs`）。フックの失敗の動作は 11.13.3（2 回の publish の表）、判断の経路は 11.13.4（ガーディアンの
  `Restart` の効果。停止中でない親は再起動し、停止中の親は止まる）にある。この 2 つのテストの扱いは 11.13.13 の「判断が要る」の 6 件の表（2 と 3）にある
- 段 3 の `Yield` を確かめた群。`run_one` の戻りを数えるのは `run_one_goes_past_a_run_that_handles_only_system_messages`
  （`run_one` が system message だけの実行で止まらないことを読む）で、判断と再起動が親と子の別の実行になるので、`run_one` の回数と
  戻りが変わりうる（このテストのアクターはガーディアンの下なので、判断はその場で起き、`Recreate` が子の列に積まれる）。
  `a_failed_message_is_followed_by_the_restart_before_the_next_message` は `run_until_idle` だけを使い、記録の順（`boom`、
  `restarted`、`next`）を読む。この順は変わらない見込みである

**洗い出しの「判断が要る」6 件と「意味が弱まる」6 件の設計としての扱い**（段 4b の実装前の洗い出し。`issue-234-stage4b-survey.md` の
§1 の 2 つの表）。**弱めるのは不可**。意味が変わるテストは、設計の振る舞いに合わせて期待を書き換える（テストは実装の PR では
編集せず、triage へ差し戻して、テストだけのコミットで直す。11.12.9 の前例）。

「判断が要る」6 件：

| # | テスト | 設計としての扱い |
|:---|:---|:---|
| 1 | `executor_value_test.rs` の `a_held_failure_of_a_child_that_has_left_the_table_is_dropped`（`asked == 0`） | **期待は `asked == 0` の 1 つ**（PR #300 の設計の直し 2 回目で決めた。前の版の「1 と 0 の両方ありうる」は、このテストの順では誤り）。原典の順を追うと、テストの送る順（`g`、`p`、`c` に `boom`）では、`g` の失敗の `Suspend` が `p` に届き、`p` の `faultSuspend`（`dungeon/FaultHandling.scala:124-128`）が `c` に `Suspend` を送るので、`c` は自分の `boom` を取る前に suspend される（メールボックスの実行は system message を先に処理し（`dispatch/Mailbox.scala:262-272` の `run` が `:265` の `processAllSystemMessages` のあとで `:266` の `processMailbox`）、suspend されたメールボックスは通常のメッセージを取らない（`:283` の `shouldProcessMessage`、`:136`））。`c` は失敗せず、`Failed(c)` は作られない。`c` は `p` の再起動の既定の `pre_restart` で止まり、`boom` は dead letters に行く。decider は呼ばれず、`asked == 0`。`p` が `Failed(c)` を判断しうるのは、`p` が suspend されていない間に `Failed(c)` が届く順だけで、このテストの順では起きない。`Failed(c)` が取っておかれたとしても、`c` が表から外れたあとに戻れば、原典は「dropping Failed from unknown child」で捨てる（`dungeon/FaultHandling.scala:307-324`）ので 0 のままである。644ba80 で実測した：このテストの順で `asked == 0`、dead letters に `boom`（`c` が `boom` を取らなかった）、`p:post_restart` は 2 回。**このテストは名前の性質（取っておいた失敗が捨てられる）を確かめていない**（`c` が失敗しない）。直し方は 11.13.18 の 6 |
| 2 | `actor_system_value_test.rs` の `a_panicking_child_terminated_hook_leaves_the_parent_alive_and_logs_once` | **期待を書き換える**。親は停止中でない（11.13.4 の C7）。フックの失敗は親の失敗になり（11.13.3）、親の親（ガーディアン）が `Restart` を出す（親はガーディアンの子なので効果がある。11.13.4）。親は再起動され、`ping`/`pong` に答え続ける。`EventFilter` の 1 回はそのまま。親の再起動のフックの回数を記録に足す |
| 3 | `crates/actor/bundle/tests/supervisor_misc_spec.rs` の `be_able_to_create_a_similar_kid_in_the_fault_handling_strategy` | **期待は変えない（親は止まる）**。前の版はここに「2 と同じく親が再起動する」と書いたが、誤り（#334）。親は停止中で（`system.stop` の途中）、フックが子を作ろうとした失敗は親の失敗になって親の親に `Failed` が届くが、**親は再起動せずに止まる**（11.13.4 の C11。`dungeon/Children.scala:313-314`、`dungeon/FaultHandling.scala:205`・`:215-234`・`:345-348`）。本番も止まる。テストは原典（`SupervisorMiscSpec.scala:160` の `occurrences = 1`）と同じく 1 回目の publish を 1 回と数えるだけで、親の再起動を期待していない。`Robert` の作り直しを確かめる形に書き換えてはいけない（原典と違う振る舞い、停止中の親の再起動を固めることになる） |
| 4 | `actor_system_value_test.rs` の `a_child_whose_post_restart_fails_runs_post_stop_once`、`a_child_whose_factory_fails_on_restart_runs_post_stop_once` | **期待は変えない（読むだけ）**。設計の「`suppress_post_stop` で回さない」（11.13.6 の手順 1）は**2 度目**の `post_stop` を抑える意味で、既定の `pre_restart` が回す 1 回目は回る。テストの「`post_stop` は 1 回」と同じ。red の工程で確認する |
| 5 | `crates/actor/bundle/tests/supervision_all_for_one_regression.rs` の `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender`、`initialization_failure_stops_all_siblings_and_obeys_restart_permission` | **期待を書き換える**。設計は「`forall` の短絡で、最初に断られた子までに許しを求め（その子たちの回数は `requestRestartPermission` の枝のとおりに変わる）、そのあとの子は据え置き」（11.13.5）。兄弟の許しの回数は、この短絡と `requestRestartPermission` の枝で決まる値を期待する。`all_for_one(2)` で 2 人とも 2 世代目になるテストは、許しが 2 回出る限り通る（回数を別途記録して確かめるなら、短絡の値を書く）。短絡の順は原典では子の名前の順で、実装は挿入順（11.13.5 の「順の差」、#333）。この 2 つのテストは挿入順と名前の順が同じなので、どちらでも同じ値になる |
| 6 | `crates/actor/bundle/tests/uid_clash_test.rs` の `the_terminated_message_for_an_old_child_stopped_in_pre_restart_does_not_arrive_after_restart` | **期待は変えない（順だけ実装で決める）**。設計は、失敗の `Suspend` を子に送るのは判断の前（11.13.3 の 3）で、`pre_restart` で親が止めた子は `Termination` で止まる（`Suspend` を処理してから `Terminate`）。`Terminated` は来ない・`old` は止まっている、はそのまま。`Suspend` と `Terminate` の列の順は実装で決め、どちらでもテストの期待は変えない |

「意味が弱まる」6 件（落ちない見込み。**弱めたままにしない**。確かめる対象を設計の振る舞いに置き換える）：

| # | テスト | 設計としての扱い |
|:---|:---|:---|
| 1 | `actor_system_value_test.rs` の `a_child_follows_the_strategy_of_its_restarted_parent` | **元の形のまま、期待を 0 から 1 にする（差し替えは要らない。[#320](https://github.com/fraktor-io/fraktor-rs/issues/320)）**。前の版はここに「4b は親の `pre_restart` が子を止めるので、子への `boom` が dead letters に行く」と書き、cd788ad は子を止めて作り直す `RecreatesItsKidWithAStoppingStrategy` に差し替えたが、前提が誤り：元のテストの `ChangesStrategyOnRestart` の `pre_restart` は空で、子を残す。4b では、残った子は親の後半の生き残りの `Recreate` で 1 回再起動され（`dungeon/FaultHandling.scala:280`、`:293-294`）、そのあとの `boom` で新しい親の戦略（`Stop`）に止められる。元の形（main `ed9fba5` の `ChangesStrategyOnRestart`）に戻し、親の再起動のあとの `kid_post_restarts` の期待を `0` から `1` にするだけで、元の性質（再起動で残った子に、新しい親の戦略が効く）が残る。差し替えた形では、作り直した子に新しい個体の戦略が効くという当たり前のことしか確かめられない。PR #300 の設計の読み切りで、元の形を 890918a の本番で流して確かめた（親の再起動のあと `kid_term=false kid_post_restarts=1`、`boom` のあと `kid_term=true`） |
| 2 | `crates/actor/bundle/tests/supervisor_misc_spec.rs` の `be_able_to_create_named_children_in_its_constructor` | **確かめる対象を置き換える**。4b は親の後半が `bob` にも `Recreate` を送るので、`bob` の `pre_start` が 2 回目に回る。`pre_start` の回数だけを読む形から、`bob` の再起動を記録で確かめる形（`bob` の `pre_restart`/`post_restart`）に変える |
| 3 | `crates/actor/bundle/tests/receive_timeout_review_followup3_test.rs` の `hook_timeout_set_while_parent_stops_does_not_reach_dead_letters` | **期待は変えない（読むだけ）**。`Termination` で待つ親の状態が 4b では状態 2 になり、`Failed` を取っておくが、タイムアウトの配達の条件は変わらない（11.13.8 の `Termination` の状態）。red の工程で、取っておく `Failed` が無いことを確かめる |
| 4 | `crates/actor/bundle/tests/restart_strategy_spec.rs` の `stops_and_notifies_parent_with_only_time_range` | **期待は変えない（読むだけ）**。監視する親は `pre_restart` を上書きしないので子は残らない。4b で親に届くのは `Failed`（system message）で、`Terminated` の数は 1 のまま（11.13.2、11.13.4） |
| 5 | `crates/actor/bundle/tests/supervisor_tree_spec.rs` の `be_able_to_kill_the_middle_actor_and_see_itself_and_its_child_restarted` | **確かめる対象を置き換える**。4b は `last` が `Suspend` を先に受け、`middle` の後半の `Recreate` で再起動される。2 秒の `expect_no_message` は「`last` が suspend されたまま動かない」でも通ってしまうので、`last` の `pre_restart`/`post_restart` が記録に載ることを足す（suspend のまま残ったことを見逃さない） |
| 6 | `crates/actor/bundle/tests/g0f_review_a_no_duplicate_failure_delivery.rs` の `g0f_review_a_failure_reaches_the_stream_exactly_once` | **期待は変えない（読むだけ）**。4b でも `Kill` ごとに 1 回 publish し、`Failed` は publish しない（11.13.4 の 2 の `publish_child_failure` が 1 回）。回数が 2 にならないことを確かめる形のまま |

**表に無かった書き換え**（PR #300 の 890918a までのテストの差分を、main `ed9fba5` と比べて見直したもの。消えた・変わった assert を
すべて読んだ）：

| # | テスト | 中身と扱い |
|:---|:---|:---|
| 7 | `executor_value_test.rs` の `an_all_for_one_sibling_takes_no_message_while_its_restart_waits` | **弱めた。元の強さに戻す（[#321](https://github.com/fraktor-io/fraktor-rs/issues/321)）**。cd788ad が `position(b:post_restart) < position(b:m)` を `log.contains("b:m")` に変えた。この表に無く、承認の跡も無い。テストの名前の性質（兄弟は再起動を待つ間、メッセージを取らない）を確かめる assert が無くなった。弱まった理由は、4b では all-for-one の判断が、メールボックスを持つ親（テストの `guardian`、`Props::empty` のアクター）の実行で `Failed` を処理するときに出るので、先に積んだ `m` が、`b` に `Suspend` が届く前に `b` の実行で処理されることである。戻し方：`b` が `Suspend` を受けて再起動を待つ間（親の判断のあと、`b` の後半の前）に `m` を送り、`position(b:post_restart) < position(b:m)` を確かめる。原典：suspend されたメールボックスは通常のメッセージを取らず（`ActorCell.scala:501-504` の状態）、`finishRecreate` の `resumeNonRecursive`（`dungeon/FaultHandling.scala:283`）で解ける |
| 8 | `actor_system_value_test.rs` の `unlimited_one_for_one_restarts_do_not_spend_a_later_limit` | **弱めていない**。`kid_post_restarts` の期待が 2 から 3 になった（2 か所）。D4b-1 の A の帰結（親の再起動のたびに、残った子も生き残りの `Recreate` で再起動される。`dungeon/FaultHandling.scala:293-294`）。回数は強くなる向きの書き換えで、性質（後の上限を使い切らない）はそのまま |
| 9 | `actor_system_value_test.rs` の `an_empty_pre_restart_recovers_only_the_uninitialized_child_and_keeps_the_healthy_child_state`（`an_empty_pre_restart_keeps_the_children_but_the_survivors_are_recreated_after_the_restart` に改名） | **弱めていない**。D4b-1 の A の帰結（11.13 の冒頭の `run_recovery` と同じ形）。`healthy` の作り直しが 1 から 2、読む値が 1 から 0 になり、`attempts == 2` と `received == ["recovered"]` はそのまま |
| 10 | `executor_value_test.rs` の `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` の `p:post_restart` の数 | **弱めていない**。1 から 2 になった（`p` は `g` の再起動の生き残りで、もう 1 回再起動される。D4b-1 の A）。`asked == 0` は残し、`asked <= 1` を足した。期待は判断が要る 1 のとおり `asked == 0` の 1 つで、`asked <= 1` は `asked == 0` に含まれる、別の期待を書かない形にする（11.13.18 の 6） |

assert のメッセージが期待と逆のことを書いている 2 か所（[#322](https://github.com/fraktor-io/fraktor-rs/issues/322)）は、弱めではないが直す：
`an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create` の `"the sibling that had not started was not restarted"`
（期待は再起動されたこと）と、`two_queued_creates_retry_a_failed_start_once_per_decision` の `["post_stop", "hello"]` の
`"the retried child is still suspended"`（期待は再開して `hello` を受けたこと）。

**テストの直し方の決まり**：上で「期待を書き換える」「確かめる対象を置き換える」としたものは、テスト担当が設計の振る舞いに合わせて
直す（実装の PR ではテストを編集せず、triage へ差し戻し、テストだけのコミットにする）。**弱めるのは不可**：確かめる対象を
置き換えるときは、元のテストが確かめていた性質（新しい戦略が子に効く、子が作り直される、子が止まる）を、4b の振る舞いの中で
確かめられる形に移す。「落ちないからそのまま」で残すのは、「期待は変えない（読むだけ）」の 4 件と、原典どおりの期待を守る「判断が要る」の 3（親は止まる）だけである。

#### 11.13.14 壊しうる入力と影響

| 区分 | 入力 | 期待 |
|:---|:---|:---|
| 失敗 | 子のいるアクターが失敗し、判断の前に子へ送る | 子は判断の効果まで処理しない。Restart なら親の後半の `Recreate` のあと、Stop なら止まる |
| 失敗 | 1 つの実行で 2 度失敗する | `Failed` が 2 通、suspend 2 回。2 回の判断の効果で 0 に戻る |
| 判断 | 開始に失敗した親に、子の `Failed` が届く | 取っておかれ、親の作り直しのあとで判断される。子がその間に止まれば捨てられる |
| 判断 | 子が失敗して止まり、同じ名前で作り直されたあとに、古い `Failed` が判断される | 捨てられる（decider は呼ばれない） |
| 判断 | ガーディアンの下の子の decider が panic する | **直した形（#335。11.13.21）**：`/user` の失敗になり、`/user` がトップレベルのアクターのすべてを止めて、系が終わる（原典 `ActorSystemSpec.scala:376-392`）。function ref の親の下では 4a と同じ（インスタンスのある子は `Resume`、開始に失敗した子はそのまま、その子の子は suspend のまま残る。11.13.4） |
| all-for-one | 兄弟が作られる前、開始に失敗した、子を待つ、止まる途中、閉じた | 11.13.5 の表 |
| 再起動 | 自分の再起動で子を待つ間に、もう 1 回の `Recreate` が届く | 後半のあとにもう 1 回再起動する。入れ子にならない |
| 再起動 | 子を残す `pre_restart` で再起動する | 残した子も再起動される（D4b-1 の A） |
| 再起動 | 再起動の許しの上限を超える | 子に `Terminate`。all-for-one なら全員 |
| 生成 | suspend された親の下に子を作る（親の `pre_restart`、子を待つ間の子の終了のフック、開始のやり直しの `pre_start`、`WeakActorSystem::spawn_child`） | 子の列は `Create` と、親の suspend の数だけの `Suspend`。子は親の判断の効果まで通常のメッセージを処理せず、親の後半の `Recreate` を suspend されたまま受ける（11.13.7） |
| 生成 | 親が `Creation` で待つ間に、外から子を作る（`WeakActorSystem::spawn_child`） | 原典どおり、親の失敗の分の `Suspend` は解かれずに残る（11.13.7） |
| 再起動 | 子の `Failed` を取っておいたまま、または子を待つ間に `Recreate` を取っておいたまま、`post_restart` が失敗する | その実行の中で止まる。取っておいた `Failed` は判断されず、`Recreate` は回らず、閉じるときに捨てられる（11.13.6） |
| 停止 | 子を待つ間に `Terminate` が届く | 理由が `Termination` になり、取っておいた `Recreate` などは閉じるときに捨てられる。開始に失敗して止まる途中のアクターに親の判断の `Recreate` が届いた場合は、原典は作り直す（**原典と違う**。11.13.8） |
| 回復の深さ | #251 の 2 件 | 深さ 1（11.13.10） |
| panic | catcher の無い系（`no_std` の核と test-support の `without_failure_catcher`）の panic（decider、`pre_restart` を含むどれも） | 段 3 の巻き戻り。次の呼び出しでシステムが終わる（原典の fatal の道に当てる。`ActorSystem.scala:875-896`）。std の `ActorSystem::new` は、`ChannelBoundary` が返す既定の `UnwindCatcher` で原典どおり捕まえる。`no_std` と `panic = "abort"` は環境の違い。catcher を外す公開の設定が無いことは原典と違い、直すのは #393（11.13.20） |
| panic | catcher のある系（std の既定を含む）の `pre_restart` の panic | `PreRestartException` の `Error` を 1 回 publish し（cause の文は原典の文言と並び、型の名前は Rust の名前）、panic が無かったときと同じに再起動を続ける。止めた子がいれば `Recreation` で待つ。`FailedFatally` は立てない（`dungeon/FaultHandling.scala:104-114`、`:299`、`SupervisorSpec.scala:421-460`）。11.13.15 の (b)（`post_restart` の失敗）と混ぜない。直したのは #336（11.13.20） |
| 判断 | 失敗する親が、自分の子のために panic する（または `Stop` を返す）decider を持つ | その decider は、親自身の失敗の判断に加わらない。親の失敗は親の親の戦略（トップレベルなら `/user` の戦略。#335 の前は生成のときの `default_strategy`。11.13.21）が判断し、既定なら再起動する。decider の panic による失敗は、いつも親に知らせる（11.13.4 の「判断するのは親の戦略だけ」。#319・#332） |
| 速さ | 1 件ごとの送受信 | 経路は変わらない。失敗の無い実行では、`invoke` が `after_run` と `pending_decider_failures` を見なくなり、実行のあとの取り置きの見回りの比較も無くなる。§7.5 の S1〜S4 を測って報告する。止める基準ではない |

#### 11.13.15 選ばなかった形

- **判断を実行器に残し、`Recreate` だけを system message にする**：`after_run` の 1 枠と取り置きの見回りが残り、親の戦略を
  読む時点の前提（11.12.2）も残る。§6 の 4b の行（`Failed` を system message に）を満たさない
- **4a の「判断のまだの開始の失敗に届いた 2 通目は何もしない」を残す**：4b では、2 通目が答える `Suspend` が解かれずに残る
  （`IgnoreUndecidedRecreate`）。原典は失敗ごとの `Failed` と `Suspend` で数を合わせており、4b はその形になる
- **all-for-one の兄弟を状態で分けて送る（4a の形）**：送り手が兄弟の状態を読むと、段 5 で兄弟の実行と競合する。原典は状態で
  分けず、受け手の側の `systemInvoke` が振る舞いを決める
- **再起動の回数を子のセルに残す**：親の実行が子のセルを読むことになり、段 5 で競合する。原典は親の表に置く
- **`post_restart` の失敗を原典どおり親の判断にする**（`PostRestartException` で `handleInvokeFailure`、`setFailedFatally`）：
  既定の decider の答え（Stop）は今と同じである。**ただし、既定の decider のままでも、原典との違いは 3 つある**（11.13.6 の
  「原典で 3 が失敗したときに起きること」）。(a) all-for-one なら兄弟も止まる（`actor/FaultHandling.scala:561-566`）、
  (b) 状態 2 で取っておいた `Recreate` が `ActorCell.scala:545-548` で戻り、`preRestart` を飛ばした再起動で 3 つ目のインスタンスが
  作られ、`postRestart` がもう 1 回走る（`:104`、`:114`）、(c) その 3 つ目のインスタンスの `postStop` が回る（`newActor` が `_actor` を替えている。
  `ActorCell.scala:641-653`、`FaultHandling.scala:247-257`）。既定のままで違いが出ないのは「止まること」だけで、止まり方と
  止まるまでに何が走るかは違う。`FailureKind` に種類を足すと公開 API が変わり、`isFailedFatally` の扱い（次の `Resume` を
  `Recreate` に変える。`FaultHandling.scala:141-144`）も要る。#254 の範囲の外として残す。段 4b の間は、今と同じく止めるが、列の
  末尾に `Terminate` を積む今の手順は取り置き（11.13.8）と噛み合わないので、その実行の中で `Terminate` を処理する手順に変える
  （11.13.6）。**#301 の完了の条件は、この (a)〜(c) を原典に合わせることと、`aFailedRestartOnlyStops`（11.13.11）と負の対照
  `StopAtTheTail` を「段 4b の仮の性質」から原典の性質に置き換えることである**。そのとき、負の対照 `PreRestartPanicFatal`（#336。今は
  `aFailedRestartOnlyStops` で見つける）を見つける性質も原典の形に置き換える（11.13.20）
  - 運用担当が [Issue #301](https://github.com/fraktor-io/fraktor-rs/issues/301)（post_restart の失敗の扱いを原典どおりにする）に分けた（2026-11-27）
- **ガーディアンをアクターにして、原典どおり user guardian の失敗を root guardian に判断させる**：段 4b の PR ではしない。
  #335 でも採らず、ハンドルのまま原典の振る舞いを写した（11.13.21 の試作の案 3。トップレベルの子の判断が #350 の規則 1 に移る）

#### 11.13.16 動かしたコマンドと結果（設計の時点、2026-11-27、quint 0.32.0）

| 検査 | 結果 |
|:---|:---|
| `scripts/quint-check-specs.sh`（CI と同じ。typecheck、各仕様の `run`、`quint run` 20 手・1 万本。`npm ci` のあと、`quint 0.32.0`） | exit 0。`actor_termination.qnt` は 44 passing（正しい形 19 本、負の対照 25 本。`StopAtTheTail` が 2 本）。探索は違反なし（trace の長さの最大 21）。ほかの仕様は変えていない |
| 44 本の版で、24 の誤りのモードから始める `quint run`（20 手・1 万本。`init` の `initWith(Fixed, afo)` を `initWith(<モード>, afo)` に書き換えた写し）。モードごとに 5 回を 2 組、および前の 2 つの計測（3 回ずつ） | **検出する本数はおよそ 18〜19/24 で同じだが、どのモードが落ちるかは実行ごとに違う**。3 組の実測は 11.13.11 の表にある。`DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause` はどの計測でも 0/3〜0/5（必ず見つからない）。`IgnoreUndecidedRecreate` は 0/5・0/5・1/3・0/3。`SuspendThePerpetrator` は 1/5・4/5・1/3・0/3。`HandleRecreateUnderCreation` は 5/5・5/5・0/3・3/3。`NoSuspendFirst` は 5/5・5/5・3/3・0/3。ほかの 17 本は 3 組とも全部見つかった。決まった筋書きの `run` が毎回確かめる（11.13.11）。seed は実行ごとにランダムなので、1 回の計測で「必ず見つかる／見つからない」を決めない |
| 同（40 手・5 万本、2 回。20 手・1 万本で 0/3 だった 5 モード: `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、`IgnoreUndecidedRecreate`、`SuspendThePerpetrator`） | 5 モードとも 2 回とも違反を見つけた |
| 探索が届く状態（正しい形、20 手・1 万本。その状態を否定した式を不変条件にして流す） | アクターが `Creation` で待つ状態、`Recreation` で待つ状態、取り置きの列が空でない状態は、20 手・1 万本でも見つけた（前の版の「`Creation` の待ちの間に取っておいている」は、その待ちそのものであり、`Creation` の待ちの間に `Recreate` を取っておく状態ではなかった）。**`Creation` で待つアクターが `Recreate` を取っておいた状態は、20 手・1 万本では見つからない**。この仕様は、外から p に `Recreate` を届かせる手を持たないので、探索でも `run` でもこの状態を作れない（11.13.11）。 |
| `actor_termination.qnt` の `quint run --invariant=invariant`（正しい形、rust の backend、20 手・1 万本、3 回） | 3 回とも違反なし（最大 21、平均 20.99〜21.00） |
| 同（30 手・2 万本、1 回） | 違反なし（`--seed=0xfbfb888e247fbd91`） |
| 同（40 手・5 万本、1 回） | 違反なし（`--seed=0x9aff487ef4c3d928`、103 秒） |
| 44 本の版の同（40 手・5 万本、1 回） | 違反なし（最大 41、平均 33.95、43 秒。`--seed=0x4ec783fa5bfcb0c1`） |
| 4b で足した誤りのモードから始める `quint run`（20 手・1 万本。`init` を `initWith(<モード>, afo)` に書き換えた写し） | 31 本の版の計測（`NoSuspendInheritance`、`NoSuspendFirst`、`StopAtTheTail` は 3 回とも、`SuspendThePerpetrator` は 3 回中 1 回、`ResumeWithoutCause` は 3 回とも見つけなかった）。44 本の版の計測は上の 24 本の行にある |
| 新しい負の対照の `run` を正しい形で流す（モードの `initWith` を `Fixed` に書き換えた写しで `quint test`） | この版では測っていない（前の版の行の「6 本とも落ちる」は `PROBE_RESULT` のまま）。測るときは、`run` の途中の手が起きない（誤りが無いと、`Recreate` を待つ子が通常のメッセージを取らない）か、`expect` が偽になることを確かめる |
| `Creation` の待ちの間に `Recreate` を取っておく状態（設計の前の 9 状態の計測の 1 つ。31 本の版） | 31 本の版の計測が「`Creation` の待ちの間に取っておいている」を見つけた、と記録していた。この版で測り直したところ、見つけたのは**その待ちそのもの**（`Creation` で待つ状態）で、`Creation` の待ちの間に `Recreate` を取っておいた状態ではなかった（前の計測の解釈の誤り）。**この状態は、今の仕様では探索でも `run` でも作れない**（外から p に `Recreate` を届かせる手が無い）。確かめは段 4c に回す（11.13.12） |
| 以下の 5 行 | 生成の引き継ぎ（11.13.7）と `post_restart` の失敗（11.13.6）を仕様に入れる前の版で測った。`actor_termination.qnt` は 31 本（正しい形 13 本、負の対照 18 本） |
| `actor_termination.qnt` の `quint run --invariant=invariant`（正しい形、rust の backend、20 手・1 万本、5 回） | 5 回とも違反なし（trace の長さの最大 21、平均 20.7〜20.8） |
| 同（40 手・5 万本、3 回） | 3 回とも違反なし（最大 41、平均 31.9〜32.0） |
| 同（`--backend=typescript`、60 手・5,000 本） | 違反なし（最大 49、平均 31.0） |
| 18 の誤りのモードから始める `quint run`（20 手・1 万本、モードごとに 3 回。`init` の `initWith(Fixed, afo)` を `initWith(<モード>, afo)` に書き換えた写し） | 15 のモードは 3 回とも違反を見つけた。`IgnoreUndecidedRecreate` と `NoChildCheck` は 3 回中 1 回、`DropRecreateWhileWaiting` は 3 回とも見つけなかった（どれも、2 通の `Recreate` が並ぶか、子を待つ間に all-for-one の判断がもう 1 回届くか、止めた子を同じ名前で作り直すかが要り、筋書きが長い）。この 3 つは、40 手・5 万本では 2 回とも見つけた。CI が毎回確かめるのは、決まった筋書きの `run` である |
| 探索が届く状態（31 本の版。正しい形、20 手・1 万本。その状態を否定した式を不変条件にして流す） | 取り置きの列に `Recreate` がある、同じ列に `Recreate` が 2 通並ぶ、all-for-one で最初の `Create` の前の兄弟に `Recreate` が届いている、2 回再起動した、子の失敗を張本人に記録した（decider の panic）、開始に失敗した親が `Failed` を取っておいている、開始に失敗したまま残された親の下に子がいる、`Creation` の待ちの間に取っておいている、suspend の数が 2 以上の生きたアクター、の 9 つは見つけた。`Recreation` の待ちの間に `Recreate` を取っておいている状態（#254 の 1）は、20 手・1 万本では見つけず、40 手・5 万本で 2 回とも見つけた。44 本の版で測り直したのは、`Creation` で待つ状態、`Recreation` で待つ状態、取り置きのある状態の 3 つである（上の行） |
| 設計の途中で見つけたこと | 最初に書いた仕様は、`faultResume` が子のすべてに原因なしの `Resume` を送っていた。40 手・5 万本の探索が、張本人の子の失敗の記録が残り、その孫が親の失敗の間に通常のメッセージを処理する筋書き（`noReceiveUnderAFailedParent` の違反）を見つけた。原典の `resumeChildren` は、張本人の子にだけ原因を渡す（`child.resume(if (perp == child) causedByFailure else null)`）。仕様をそのとおりに直し、11.13.7 の表にも書いた。直したあと、違反を出した 2 つの seed はどちらも違反なしになった。また、ガーディアンの decider の panic で開始に失敗したまま残された子の下で、`settledMeansResumed` が破れることを見つけ、11.13.4 に書いて不変条件から外した |
| `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | errors 0 |
| `npm run check:aislop` | exit 0 |

Rust のコードは変えていないので、Rust のビルドとテストは流していない。

#### 11.13.17 PR #300 の設計の直し（2026-11-28）と `actor_termination.qnt` の見直し

PR #300 の設計の読み切り（890918a、Opus 5.5）と、DS41F の設計の点検（8〜11 番）に答えた直しである。直した所：

| issue | 直した所 |
|:---|:---|
| #319・#332 | 11.13.4 の 3 と「判断するのは親の戦略だけ」（c6a52e7 の `own_strategy` の枝と `tell_parent = false` が原典に反すること、正しい振る舞い、実装で直す関数と枝）。11.13.14 の判断の行 |
| #333 | 11.13.5 の「`forall` の短絡」（原典の順は名前の順）と「順の差」。11.13.13 の判断が要る 5 |
| #334 | 11.13.4 の「設計の帰結」の 3 つ目（C7 は再起動、C11 は止まる）。11.13.13 の判断が要る 3 |
| #335 | 11.13.4 の「設計の帰結」の 2 つ目（「原典のテストが頼りにしていない」を消し、原典と違う、直すのは #335）。11.13.14 と 11.13.15 のガーディアンの行 |
| #336 | 11.13.11 の「`pre_restart` の panic と `isFailedFatally`」（原典と違う、直すのは #336。「`:104` の条件が偽で」）。11.13.14 の panic の行 |
| #320・#321・#322 | 11.13.13 の弱まる 1（元の形のまま 0 から 1）と、表に無かった書き換え（7〜10）と #322 のメッセージ |

#333 と #335 の issue が「PR #300 のマージの前に直す」と言うのは**設計の文**である（#333 は「挿入順」の文、#335 は「原典のテストが
頼りにしていない」の文）。どちらも上の表の行で直した。コードの差は段 4b の PR では直さず、原典と違うまま残す（11.13.5 の「順の差」、
11.13.4 の「設計の帰結」）。差の一覧（`docs/pekko-differences.md`、`pekko-diff-list` ブランチ）の 2 行の「戻す段・入る PR」にある
「PR #300 のマージの前」は、この設計の文の直しのことで、コードを戻す段ではない。設計の側に食い違いは無い。一覧は #300 の外なので、
この PR では直さない（PR #300 のマージの前の読みの 4）。

`actor_termination.qnt` は #300 で触れた唯一の `.qnt` である（`git diff --name-only ed9fba5..890918a` の `.qnt` は、これだけ）。
直しで足したのは、負の対照 `UntoldEscalation` と、その `run`（`untoldEscalationLeavesTheParentSuspendedTest`）だけで、正しい形の
遷移と不変条件は変えていない。直し 2 回目（11.13.19）で、このモードを c6a52e7 の `tell_parent = false` の条件に絞り（`handleFailed` の
`untold`、`failActor` の引数 `told`。正しい形ではいつも真）、その `run` を c6a52e7 で実測した形（p、c1、g が suspend の数 1 で残る）に
直し、モードの境を固定する `untoldEscalationStillTellsAnEscalatedFailureTest` を足した。正しい形の遷移と不変条件は、このときも
変えていない。上の直しの中で振る舞いの理解が変わったのは #319・#332（判断する戦略）、#333（順）、#334（停止中の
親）だが、モデルはもともと原典の側にあった：判断の方向はいつも判断する親が選び（`handleFailed` の `d`、`rootDecide` の `rd`）、
`failActor` はいつも親に知らせ、子は集合で持ち、`Termination` で待つ親の下では `spawn` しない。#335（`rootDecide` の `DEscalate`）
と #336（`pre_restart` の panic を入れない）は、原典と違う今の形を写したまま残す（11.13.4、11.13.11）（あとで：#336 は 2026-11-29 に
入れた。11.13.20）。直したあと、設計の本文と
テストの面（11.13.12、11.13.13）を読み直し、モデルと食い違う記述が無いことを確かめた。

**(a) わざと壊した版で、各不変条件が違反を返すか**（`invariant` を作る 23 個。再現は `scripts/quint_actor_termination_evidence.py`。下の「再現の手順」）：

| 不変条件 | 壊した版 | 結果 |
|:---|:---|:---|
| `noCloseBeforeChildren`、`noLostChildTerminated` | 負の対照 `CloseWithChildren` | `run` が違反を固定（`quint test`） |
| `noticesAfterTheEnd` | `NotifyBeforePostStop` | 同 |
| `parentLearnsBeforeWatchers` | `WatchersFirst` | 同 |
| `namesHeldWhileLive` | `EarlyNameRelease` | 同 |
| `createBeforeTerminate` | `SyncStop` | 同 |
| `noTerminatedToAStoppingWatcher` | `KeepWatching` | 同 |
| `retryWithoutTheAttemptsChildren` | `NoCreationWait` | 同 |
| `restartAfterStoppedChildren` | `NoRecreationWait` | 同 |
| `waitsEnd` | `NoTerminateToChildren` | 同 |
| `noticesOnce` | `NotifyTwice` | 同 |
| `settledMeansResumed` | `KeepSuspended`、`DropRecreateWhileWaiting`、`IgnoreUndecidedRecreate`、`NoSurvivorRecreate`、`SuspendThePerpetrator`、`UntoldEscalation` | 同 |
| `noReceiveUnderAFailedParent` | `NoSuspendChildren`、`NoSuspendInheritance`、`ResumeWithoutCause` | 同 |
| `decideWithInstance` | `NoStashWhenFailed` | 同 |
| `recoveryNotNested` | `NoStashWhileWaiting` | 同。`HandleRecreateUnderCreation` の `run` は状態を固定するだけで、不変条件の違反は見ない（11.13.11） |
| `recreateWhileSuspended` | `NoChildCheck`、`NoSuspendFirst` | 同 |
| `aFailedRestartOnlyStops` | `StopAtTheTail`（2 本） | 同 |
| `heldNamesHaveActors` | `mutants` の写しで、`releaseName` が親の表から名前を消さずに枠だけ空ける | `quint run --invariant=heldNamesHaveActors`（20 手・1 万本、seed `0x1`）が違反 |
| `noReceiveWithoutInstance` | 同じく、`receive` の守り `a.suspend == 0` を外す | 同じ形で違反（seed `0x2`） |
| `noReceiveWhileWaiting` | 同じく、子を待つ `Terminate` が suspend を足さない | 違反（seed `0x3`） |
| `failedStartStaysSuspended` | 同じく、開始の失敗の `failActor` が suspend を足さない | 違反（seed `0x4`） |
| `stashOnlyWhileSuspended` | 同じく、`unstashIfDown` が戻さない | 違反（seed `0x5`） |
| `postStopOnce` | 同じく、閉じたメールボックスの守りを 2 つとも外す（`sendSys` が閉じた相手にも積み、`runSys` が閉じたアクターでも回す） | 違反（30 手・2 万本、seed `0x6`）。**1 か所だけの変更では破れなかった**：2 つの守りの片方ずつ、`finishTerminate` がインスタンスを落とさない変更、その変更と守りの片方の組 2 つ（5 通り）を 30 手・2 万本（seed `0x7`〜`0xb`）で流し、どれも違反しなかった。閉じたあとの 2 回目の `finishTerminate` を 2 つの守りが別々に止めているので、片方の抜けはこの不変条件では見えない（違反しなかったことは、その seed の 2 万本で反例を見なかったという意味） |

壊した写しは `scripts/quint_actor_termination_evidence.py` が一時ディレクトリに作り、仕様には入れない（正しい形の `run` と負の対照の `run` だけを置く方針のまま）。
スクリプトは、写しの書き換える所がちょうど 1 か所に当たることを確かめ、当たらなければ止まる（仕様が変わったときに、黙って元の
仕様を測らない）。

同じスクリプトで、負の対照の `run` が誤りに頼っていること（`controls`）と、誤りのモードからの探索（`modes`）も確かめた
（2026-11-28、quint 0.32.0、直し 2 回目の `.qnt`）：

- `controls`：負の対照の `run` 26 本の `initWith(<モード>, …)` を `initWith(Fixed, …)` に書き換えた写しで、それぞれの `run` を
  `quint test --match` で流した。25 本は落ちた（その `run` は誤りに頼る）。`handleRecreateUnderCreationRunsInsideTheWaitTest` は
  通った：この `run` は `Creation` の待ちを固定するだけで、モデルはその待ちに `Recreate` を届けられないので、誤りが動く状態を
  通らない（11.13.11）。境の `untoldEscalationStillTellsAnEscalatedFailureTest` は `Fixed` でも通った（境の `run` なので期待どおり）。
  `UntoldEscalation` を絞る前の広い形（escalation の失敗も知らせない）に戻した写しでは、境の `run` は落ちた（絞ったことを固定する）
- `modes`：25 のモードから始める `quint run --invariant=invariant`（20 手・1 万本、seed `0x1`、`0x2`、`0x3`）。21 のモードは 3 回とも
  違反を見つけた（`UntoldEscalation` も、絞ったあとで 3 回とも）。`DropRecreateWhileWaiting`、`IgnoreUndecidedRecreate`、`NoChildCheck`、
  `ResumeWithoutCause` は 3 回とも見つけなかった（11.13.11 の表と同じ側。決まった筋書きの `run` が毎回固定する）

**(b) 各 action が 1 回以上起きるか**（直し 2 回目で、repo から再現できる形で測り直した。`scripts/quint_actor_termination_evidence.py witnesses`）：
スクリプトは、仕様の写しに `var last: str` を足し、`step` の各 action と同時に、どの action と、`runSys` と `receive` ならどの枝を
通ったかを `last` に書く（枝の名前は、action を走らせる前の状態から純粋関数で決める。`labelRunSys` ほか）。`run` は写しから除く。
ラベルごとの `last == "<ラベル>"` と、action ごとのその和、深い状態の式を witness にして `quint run --invariant=invariant --witnesses …`
で数えた（2026-11-28、quint 0.32.0、seed `0x1`。どちらも `invariant` の違反なし）。前の版の数（6 action が 10〜100%、34 ラベルのうち
33 本）は、repo に無い写しで測ったもので、再現できない。ここでは使わない。

- 6 つの action（`spawn`、`send`、`stop`、`runSys`、`receive`、`tellRest`）：20 手・1 万本で 19.96〜100%、40 手・5 万本で 40.97〜100% の
  trace で起きた（いちばん少ないのは `receive`）
- `runSys`、`receive`、`spawn`、`send` の枝（38 のラベル）：20 手・1 万本でも 40 手・5 万本でも、35 本が 1 本以上の trace で起きた
  （20 手でいちばん少ないのは、捨てる `Failed` の 5 本、`Recreation` の待ちを終わらせる `ChildTerm` の 6 本、インスタンスの無い
  `Resume` の 37 本）
- **0 本だった 3 つ**（40 手・5 万本でも 0）：
  - `sys_createSkipped`（`handleCreate` の「もう `Create` を処理した、または `Termination` で待つ」枝）：段 4b では `Create` は生成の
    1 通だけで、`spawn` が列の先頭に積むので、この枝には届かない。#349 で防御ガードを残すと決めた（下の追試）。
  - `sys_failedRestartOverBudget` と `receive_failGuardianOverBudget`（Restart の許しを使い切って `Terminate` を送る枝。`handleFailed` と
    `rootDecide` の `x.b.restarts > 0` が偽の側）：**この定数では届かない**。判断は失敗 1 つにつき 1 回で、失敗の予算が `FAILS = 3`、
    許しの予算が `RESTARTS = 3` なので、4 回目の Restart の判断が起きない。前の版の (b) はこの枝を数えておらず、見落としていた。
    11.13.4 の表の「Restart（回数を超えた）」の行はこの時点では未検査だった。当時の写しで確かめたこと：
    `FAILS = 4` にすると 46 本の `run` はそのまま通るが、20 手・1 万本ではまだ 0 本だった。`RESTARTS = 2` にすると
    `twoRecreatesBehindAFailedStartAreBalancedTest` と `ignoreUndecidedRecreateLeavesTheChildSuspendedTest` が落ちる。#349 の追試では、専用の 2 本だけに許可 1 を与えた。
- 深い状態：`Recreation` の待ちの間に `Recreate` を取っておいた状態（#254 の 1）は 20 手・1 万本で 0 本、40 手・5 万本で 28 本。
  同じ個体の 2 回目の再起動は 1 本と 242 本（どちらも決まった筋書きの `run` が毎回固定する。11.13.11）。`Creation`、`Recreation`、
  `Termination` の待ち、`post_restart` の失敗（`fatal`）、escalation の張本人、suspend の数 2 以上は、20 手・1 万本で 0.81〜88.31%

**#349 追試（基点 4217dd25、Quint 0.32.0）**

通常の初期状態では失敗の予算も Restart の予算も 3。開始失敗と受信失敗は 1 回ずつ失敗の予算を使い、
それぞれが生む判断は最大 1 回。親への escalation も失敗の予算を別に 1 回使う。兄弟や生存した子へ
配る `Recreate` は新しい判断を生まない（そこで開始に失敗すれば、再び失敗の予算を使う）。
したがって最後の許可を使った後に 4 回目の判断は起こせない。既存の計測用コピーで
20 手・1,000 本、seed `0x349` を実行し、通常予算 3/3 の 3 ラベルはいずれも 0 本、不変条件違反は 0 件だった。
この計測用コピーは決定的な run を含まない。ガーディアン用のラベルは関数参照や停止済みのガーディアンを区別せず、親用のラベルも戦略を区別しない。以下の 2 分岐への到達は専用 run のキューで確認した。

専用の初期化では失敗の予算を 3 に保ち、Restart の許可を 1 にする。次の 2 本は通常の action で失敗を 2 回起こす。
1 回目に残り 0 と `[Recreate]` を確認し、そのメッセージを処理してから 2 回目の Restart を要求する。

| 決定的な run | 2 回目の判断で観測した状態 |
| --- | --- |
| `guardianRestartBudgetTest` | 稼働中のガーディアン（`fnRoot = false`）が p に `[Terminate]` を送り、処理後に p は Free、完了した再起動は 1 回。 |
| `parentRestartBudgetTest` | p が c1 の Failed を all-for-one で判断し、c1 と健全な c2 の両方を toDie に記録。両方のキューが `[Terminate]`。 |

原典の all-for-one は全員の許可がそろうと再起動し、拒否されると全員を stop する。
one-for-one は当該の子について判断する。このモデルの予算は世界全体で共有するため、検査対象は許可切れ後の処理まで。
親側の最終観測点は両子への停止要求で、両子の終了完了と通常の one-for-one 親の許可切れは観測範囲外。子別の再試行履歴と許可を調べる順序は #333 が扱う。[Pekko v2.0.0 FaultHandling.scala](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L554-L566)

`handleCreate` の防御ガードは残し、`sys_createSkipped` は到達数に含めない。各 incarnation の `spawn` は
fresh な状態に `Create` を 1 通だけ先頭に置く。継承した Suspend も、その後に届く Terminate も後ろに並ぶ。
`runSysWith` は先頭を取り、Create は stash の対象外。開始のやり直しは Recreate から faultCreate / finishCreate を通り、
新しい Create は送らない。終了待ちに入るには自分の Terminate を先に処理する必要がある。したがって予算が 3/3 でも 3/1 でも、Fixed の通常経路で処理済みまたは終了待ちの個体へ Create は届かない。
[Pekko v2.0.0 ActorCell.scala](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L661-L685)

再現はリポジトリのルートで行う。

```sh
spec=crates/actor/kernel/specs/impl/actor_termination_impl.qnt
quint typecheck "$spec"
quint test "$spec" --seed=0x349 --max-samples=1
python3 scripts/quint_actor_termination_evidence.py witnesses --steps 20 --samples 1000 --seed 0x349
```

既存 72 本と追加 2 本がすべて成功した。`controls` は初期化の第 1 引数からモードを読み、もともと Fixed の 36 本（通常予算 34 本、専用予算 2 本）は写しを作らずに通過する。残る 38 本を Fixed にした対照では 36 本が失敗し、Creation の待ちを固定する 1 本と UntoldEscalation の境界の 1 本は成功した。境界の run は escalation を広くした写しで失敗し、全 39 件が期待どおりだった。

`python3 scripts/quint_actor_termination_evidence.py all --seed 0x1` も終了コード 0。変異 12 件は期待どおりで、対照 39 件の結果は単独実行と一致した。20 手・1 万本の探索では、誤りの 35 モード中 28 モードで不変条件違反を観測した。通常予算の Fixed の探索は不変条件違反 0 件で、許可切れの 2 ラベルと `sys_createSkipped` はいずれも 0 本だった。

以下は仕様の写しを毎回元に戻し、上の test コマンドに
対象の `--match=guardianRestartBudgetTest` または `--match=parentRestartBudgetTest` を付けた結果。
4 件とも期待値違反 QNT508 で終了コード 1 になった。

| 写しに加えた変更 | 失敗した run |
| --- | --- |
| rootDecideNow の許可切れで Terminate を Recreate に変更 | guardianRestartBudgetTest |
| handleFailed の許可切れで stopAll を x0 に変更 | parentRestartBudgetTest |
| ガーディアンの許可切れ後の期待キューを [Recreate] に変更 | guardianRestartBudgetTest |
| 親の許可切れ後、健全な c2 の期待キューを [Recreate] に変更 | parentRestartBudgetTest |

**(c) 状態と action と本番の対応**（本番の行は 644ba80 の `crates/actor/bundle/src/kernel/executor/executor_value.rs`。別のファイルは名前を書く。`actor_cell.rs` と `dispatch/mailbox.rs` は 890918a から変わっていない）：

| モデル | 本番 |
|:---|:---|
| `Actor.phase`、`inst` | 実行器の表の項（`ActorEntry`）があるか、セルにインスタンスがあるか（`ActorCell::is_created`、`actor_cell.rs:124`）。`Closed` は閉じて親の `ChildTerminated` を待つ間、`Free` は名前が空いたあと |
| `children` | `ParentEntry.children: Vec<ChildRecord>`（`:192`）。モデルは集合で、順を持たない（#333） |
| `toDie` | `ParentEntry.dying`（`:195`）と `mark_dying`（`:250`）。モデルは親の 1 手（`Terminate`、`faultCreate`、子を止める `pre_restart`）で書き、`stop` の動作は書かない。親でない呼び手の停止については原典の `shallDie` の側だが、親が `receive` で子を止める形はモデルに無い。本番の `Executor::stop`（`:2215`）は呼び手を問わず書く（11.13 の前提 3。原典と違う）。（あとで：11.13.23 で、判断の Stop（`handleFailed`）も書く形に直した。本番は `stop_from_context` に当たる） |
| `wait` | `ParentEntry.waiting: Option<WaitReason>`（`:198`） |
| `sys`、`queue` | メールボックスの system message の列と通常のメッセージの列 |
| `stash` | `ActorEntry.system_stash`（`:154`） |
| `suspend` | `Mailbox::suspend_count`（`dispatch/mailbox.rs:323`） |
| `failed` | `ActorEntry.perpetrator`（`:151`） |
| `b.restarts`（全体の予算） | 子ごとの `ChildRecord.history`（`:216`）。トップレベルの子は `ActorEntry.restart_history`（`:159`）を `inline_decide` が読む。固定基点 4217dd25 の対応箇所は `executor_value.rs:4677–4692,4716–4738,4911–4953,4956–5013`。モデルは窓も子ごとの数も持たない。専用の許可 1 で観測する送信先は (b) の #349 追試表に示す |
| `fatal` | `finish_recreate`（`:3984`）の失敗の枝（`:4017-4026`）の `suppress_post_stop`（`actor_cell.rs:244`）と、その場の `handle_terminate` |
| `pending`、`notices`、`parentNotices` | `finish_terminate`（`:2254`）の親への `ChildTerminated` と、見張り手への `Terminated` |
| `spawn` | `spawn_at`（`:1566`。親の suspend の数の `Suspend` は `:1636`） |
| `send` | `ActorRef::tell` からメールボックスへ。閉じていれば dead letters |
| `stop` | `Executor::stop`（`:2205`） |
| `runSys` | `system_invoke`（`:2048`。取り置きは `should_stash` の `:2093` と `stash_state` の `:2082`、戻すのは `:2068`）から `handle_system`（`:2108`）。`Create` は `handle_create`（`:2126`）と `create_now`（`:2141`）、`Terminate` は `handle_terminate`（`:2229`）、`Resume` は `fault_resume`（`:3871`）、`Suspend` は `fault_suspend`（`:3856`）、`Recreate` は `fault_recreate`（`:3928`）、`fault_create`（`:3890`）、`finish_create`（`:3901`）、`finish_recreate`（`:3984`）、`Failed` は `handle_failed`（`:3535`）と `apply_directive`（`:3686`）、`ChildTerm` は `handle_child_terminated`（`:2319`） |
| `receive` | `invoke`（`:2967`）。catcher の下の失敗は `handle_invoke_failure` へ |
| `failActor`（純粋関数） | `handle_invoke_failure`（`:3489`）。引数 `told` は c6a52e7 の `tell_parent`（644ba80 で消えた）を写し、正しい形ではいつも真。偽にするのは `UntoldEscalation` だけ |
| `rootDecide`（純粋関数） | `inline_decide`（`:3565`） |
| `runSys` の引数 `d`、`rd` | `choose_decision`（`:3631`）の答え。モデルは、どの戦略の decider かを持たない（#319・#332 の 1 のずれと、生成のときの戦略と親の戦略の優先（#350、11.13.4）はモデルの外） |
| `runSys` の引数 `stopKids` | 利用者の `pre_restart`（既定は子をすべて止める） |
| `runSys` の引数 `ok` | `pre_start`、振る舞いを作る recipe、`post_restart` の成否 |
| `tellRest` | `finish_terminate` の 2 通目の通知（別の実行が間に入りうる） |

**(d) 検査の大きさと、見ていないもの**：

- 大きさ：木は 4 つの枠（p、c1、c2、g）とガーディアンで固定。予算は `SPAWNS = 6`、`STOPS = 2`、`FAILS = 3`、`MESSAGES = 2`、
  `RESTARTS = 3`。CI は通常予算 3/3 で `quint run` を 20 手・1 万本実行し、別に 74 本の `run`（うち #349 の 2 本は専用予算 3/1）を実行する（`scripts/quint-check-specs.sh`）。46 本だった当時の見直しでは、
  20 手・1 万本と 40 手・5 万本を流した（11.13.11 と 11.13.16 の深い計測は前のまま）
- 見ていないもの：どの戦略の decider が判断するか（#319・#332）、子の並び（#333）、子ごとの再起動の数と窓、`Kill`、`pre_restart`
  と `post_stop` と子の終了のフックの失敗（#334 の C11 の筋書き、#336）（あとで：catcher の下の `pre_restart` の panic は 2026-11-29 に入れた。
  11.13.20）、root guardian と `/user` の失敗（#335。2026-11-29 に `killGuardian` と `stopGuardian` で入れた。11.13.21）、`Creation` の待ちの
  間に外から届く `Recreate`（段 4c）、`Creation` で待つ親の下の外からの生成、通常の one-for-one 親の許可切れ、および all-for-one 親が許可切れで停止を要求した後の両子の終了完了（#349 の専用 run の範囲は上の (b)）、`mark_dying` をどの実行が書くか（前提 3。モデルは、
  親でない呼び手の停止については原典の側で `toDie` を書かない。親が `receive` で子を止める形はモデルに無い。あとで：誰の停止が印を
  付けるかは 11.13.23 で表した。どの実行が書くかは今も表さない）、生成のときの戦略と親の戦略の優先（`speaks` を含む。#350、11.13.4）、`Termination`
  で待つインスタンスの無いアクターの作り直し（原典の `faultCreate` の上書き。モデルは fraktor の形で、取っておいて捨てる。11.13.8）、
  dead letters の中身、段 5 の複数スレッド
- 探索は抜き取りで、違反が出なかったことは「流した範囲で反例を見なかった」であって、成り立つことの証明ではない

**再現の手順**（直し 2 回目で repo に置いた。前の版の写しは scratchpad の使い捨てで、repo から再現できなかった）：
repo の根で `npm ci` のあと、

```sh
python3 scripts/quint_actor_termination_evidence.py mutants --seed 0x1                       # (a) 壊した写し 11 通り
python3 scripts/quint_actor_termination_evidence.py controls                                 # (a) 負の対照の run を Fixed に
python3 scripts/quint_actor_termination_evidence.py modes --repeat 3 --seed 0x1              # (a) 29 のモードからの探索（#336 と #335 の 2 つずつを含む）
python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1                     # (b) 20 手・1 万本
python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1 --steps 40 --samples 50000  # (b) 40 手・5 万本
```

どれも、結果を Markdown の表で出す。`--seed` を付ければ、同じ seed で同じ結果になる（付けなければ毎回ランダムで、違反のときは
quint が再現の seed を出す）。期待と違う行があれば `UNEXPECTED` と書き、終了コード 1 で終わる。quint は 1 本ずつ順に回す。
所要は、この版で `mutants` が 9 分、`modes`（3 回）が 8 分、`controls` が 40 秒、`witnesses` が 20 手で 40 秒、40 手で数分だった。
(c) と (d) は表と本文のとおりで、スクリプトは無い（(c) の行は 644ba80 のファイルを開いて確かめる）。

**残り**（この直しでは決めない、または変えないもの）：

- `choose_decision` の `speaks`：直し 2 回目で照らし、「原典と違い、#300 で入った。新しい issue」としたが、読みの誤りだった。オーナー決定（2026-11-28）で、生成のときの戦略と親の戦略の優先を規則にした（11.13.4 の「生成のときの戦略と親の戦略の優先（#350）」）。規則を設計と rustdoc に書くのは #350。規則と今のコードの食い違い（トップレベルでない親の all-for-one と独自の decider が先に立つこと。読み、未実測）は、57ea251・d39b871 の規則の 1 の早い戻りで消えた（11.13.4 の「規則と今のコードの食い違いは、57ea251・d39b871 で消えた」）
- `ActorEntry.restart_history`（`:159`）と `ChildRecord.history`（`:216`）の 2 つの再起動の記録（11.13.4 の「再起動の回数を親の表に
  置く」との関係）を照らすこと
- 11.13.13 の表のうち、PR #300 でまだ手を付けていないもの：判断が要る 2（C7 の親の再起動のフックの回数を記録に足す）、
  判断が要る 5（回数を記録するなら短絡の値）、弱まる 2（C13 の `bob` の `pre_restart`/`post_restart`）、弱まる 5（`supervisor_tree_spec.rs`
  の `last` の `post_restart`）。PR #300 で行うか、別にするかは運用担当が決める
- 台帳：`ledger/nodes.yaml` の `ActorSystemSpec`（`:1004-1033`）は `status: unported`、移植は 1 件（`Scala's Using automatically
  terminates ActorSystem` だけ）で、#335 の 3 件は数えていない。`SupervisorSpec`（`:4745-4769`）は `status: unported`、件数は `null`
  で、#336 のケース（`attempt restart when exception during restart`）は数えていない。原典と違うまま「移植済み」と数えた行は無い

| 検査（2026-11-28、quint 0.32.0、890918a に直しを入れた木。直し 1 回目の記録で、`UntoldEscalation` は絞る前の広い形） | 結果 |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | exit 0。`actor_termination.qnt` は 45 passing、探索は違反なし（最大 21） |
| `UntoldEscalation` から始める `quint run --invariant=invariant`（20 手・1 万本、3 回） | 3 回とも違反 |
| `untoldEscalationLeavesTheParentSuspendedTest` を `initWith(Fixed, false)` に書き換えた写しで `quint test` | 落ちる（誤りが無ければ、p の `Failed` がガーディアンに届き、p の列に `Recreate` が積まれる） |
| 上の (a) の写し 6 つ（20 手・1 万本） | 6 つとも違反。`postStopOnce` の 1 か所の写し 3 つと 2 か所の組 3 つ（30 手・2 万本）は、2 つの守りの組だけが違反（repo に無い写しの計測。直し 2 回目でスクリプトから同じ結果を出し直した。下の表） |
| 上の (b) の写し（20 手・1 万本、40 手・5 万本） | 違反なし。witness の数は上のとおり（この行は直し 2 回目の前の、repo に無い写しの計測） |

| 検査（2026-11-28、quint 0.32.0、直し 2 回目。`.qnt` は直し 2 回目のもの） | 結果 |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | 下の 11.13.19 の検査の表 |
| `python3 scripts/quint_actor_termination_evidence.py mutants --seed 0x1` | 11 通りとも期待どおり（6 つの不変条件は違反、`postStopOnce` の 5 通りは違反なし）。9 分 |
| `python3 scripts/quint_actor_termination_evidence.py controls` | 負の対照 26 本のうち 25 本は `Fixed` で落ち、`handleRecreateUnderCreationRunsInsideTheWaitTest` は通る（状態を固定するだけ）。境の 1 本は `Fixed` で通り、広い `UntoldEscalation` で落ちる。40 秒 |
| `python3 scripts/quint_actor_termination_evidence.py modes --repeat 3 --seed 0x1` | 21 のモードは 3/3、`DropRecreateWhileWaiting`、`IgnoreUndecidedRecreate`、`NoChildCheck`、`ResumeWithoutCause` は 0/3。8 分 |
| `python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1`（20 手・1 万本と、`--steps 40 --samples 50000`） | 違反なし。上の (b) |

#### 11.13.18 テストの担当への申し送り（2026-11-28）

テストは本番の直しと別のコミットにする（11.13.13 の決まり）。どれも原典 v2.0.0 の振る舞いに合わせ、弱めない。

1. **#319・#332 の red（原典どおりの期待）**：本番の直し（11.13.4 の「判断するのは親の戦略だけ」の表）の前は落ち、直したあとに通る形にする
   - `stage4b_tests.rs` の `a_message_to_a_child_under_a_failed_parent_waits_for_the_decision`：失敗する `parent` の自分の戦略から panic
     する decider を外す（`parent` は既定の戦略を持つ）。そのうえで、親の失敗のあと、判断の前に `child` へ送った `ping` が、
     `parent:post_restart` と `child:post_restart` のあとで 1 回処理されることを、記録の順で確かめる（`run_until_idle()` のあとで
     `child:ping == 0` を確かめる今の形は、原典では成り立たない）
   - 新しい red（#319）：失敗する親が、自分の子のために panic する decider を持つ形（今のテストの道具立て）。原典では、その decider は
     親自身の失敗に加わらない。`run_until_idle()` のあとで、親が再起動し（`parent:pre_restart`、`parent:post_restart`）、子も再起動し、
     判断した側（テストのアクター）、親、子の suspend の数がすべて 0 であること（`stage4b_suspend_counts`）を確かめる
   - 新しい red（#332）：トップレベルのアクターに `one_for_one(3).with_decider(|_, _| Directive::Stop)` を自分の子のための戦略として
     持たせ、`"boom"` で失敗させる。原典では `/user` の `defaultStrategy` が判断するので、止まらずに再起動する
     （`is_actor_terminated == false`、記録は `pre_restart`、`post_restart`）。この期待は、原典の `guardian-supervisor-strategy` が既定の
     ときのものである（`StoppingSupervisorStrategy` なら止まる。11.13.4。設定の差は #335）。テストの doc にそう書く
2. **#320 を元の強さに戻す形**：`actor_system_value_test.rs` の `a_child_follows_the_strategy_of_its_restarted_parent` を main `ed9fba5` の
   形（`ChangesStrategyOnRestart`、`pre_restart` は空）に戻し、`RecreatesItsKidWithAStoppingStrategy` を消す。親の再起動のあとの
   `kid_post_restarts` の期待を `0` から `1` にする（残った子は生き残りの `Recreate` で 1 回再起動する。`dungeon/FaultHandling.scala:293-294`）。
   そのあと残った同じ子に `boom` を送り、新しい親の戦略（`Stop`）で止まること（`is_actor_terminated`）を確かめる
3. **#321 を元の強さに戻す形**：`executor_value_test.rs` の `an_all_for_one_sibling_takes_no_message_while_its_restart_waits` で、
   `assert!(position(&log, "b:post_restart") < position(&log, "b:m"))` を戻す。`m` は、`b` が `Suspend` を受けて再起動を待つ間
   （`guardian` の判断のあと、`b` の後半の前）に送る（11.13.13 の表に無かった書き換えの 7）。`a:post_restart` と
   `b-child:post_stop < b:post_restart` の assert はそのまま。同期点は次の形にする（f93b541 で入った形）：
   1. `a` に `boom` を送り、`run_one` を 1 回。`a` の失敗の実行が `boom` を渡したところで返り、`a` の `Failed` は `guardian` の列に残る
   2. `guardian` に通常のメッセージ（`tick`）を 1 通送り、`run_one` をもう 1 回。`run_one` は通常のメッセージを 1 件渡すまで
      system message だけの実行を続けて回す（11.13.12 の「1 手ずつの順」）。`guardian` の実行が `Failed` を処理して all-for-one の
      判断で `b` に `Suspend` と `Recreate` を送り、そのあと `tick` を渡した時点で返る。`b` はまだ処理していない
   3. ここで `b:post_restart` がまだ記録に無いことを確かめてから、`b` に `m` を送り、`run_until_idle`。`m` は `b` の列で `Suspend` の
      うしろにあり、`b` が suspend されている間は取られず、`b` の後半の `post_restart` のあとで処理される
   原典も同じ順になる：suspend されたメールボックスは通常のメッセージを取らず（`ActorCell.scala:501-504`）、`finishRecreate` の
   `resumeNonRecursive`（`dungeon/FaultHandling.scala:283`）で解ける。`guardian` は `Props::empty` の、メールボックスを持つ
   トップレベルのアクターなので、判断は `guardian` の実行で起きる（ガーディアンの下の子のようにその場では起きない）
4. **#322（メッセージ 2 つ）**：`an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create` の
   `"the sibling that had not started was not restarted"` を、期待（再起動された）と合う文にする。`two_queued_creates_retry_a_failed_start_once_per_decision`
   の `["post_stop", "hello"]` の `"the retried child is still suspended"` を、期待（再開して `hello` を受けた）と合う文にする。
   assert の中身は変えない
5. 判断が要る 3（C11、`be_able_to_create_a_similar_kid_in_the_fault_handling_strategy`）は書き換えない（親は止まる。#334）。
   親の再起動を期待する形にしてはいけない

直し 2 回目（11.13.19）で足した申し送り：

6. **`a_held_failure_of_a_child_that_has_left_the_table_is_dropped` の期待を 1 つにする**（11.13.13 の判断が要る 1 と、表に無かった
   書き換えの 10）：期待は `asked == 0` の 1 つ。`assert!(asked_count <= 1, …)` は `asked == 0` に含まれる別の期待なので消す。
   そのうえで、**このテストは名前の性質を確かめていない**：今の順（`g`、`p`、`c` に `boom`）では、`c` は自分の `boom` を取る前に
   `p` の `faultSuspend` の `Suspend` で suspend され、そのまま `p` の再起動で止まるので、`c` は失敗せず、`Failed(c)` は作られない（644ba80 で実測：dead letters に
   `boom`、`asked == 0`、`p:post_restart` は 2 回）。名前の性質を確かめる形の候補：`p` に `boom` を送らず、`g` と `c` にだけ送る。
   `g` の失敗の `Suspend` が `p` に届き、`c` は `p` の `Suspend` より先に自分の `boom` を取って失敗し、`Failed(c)` は suspend された `p` に
   取っておかれ、`p` の再起動で `c` が止まったあとに戻って捨てられる。644ba80 でこの順を流した観測では、`asked == 0`、dead letters は
   空（`c` が `boom` を取った）、`p:post_restart` は 1 回だった。「`Failed(c)` が取っておかれて捨てられた」は順からの読みで、
   中を直接は見ていないので、テストでは dead letters に `boom` が無いこと（`c` が失敗したこと）と `asked == 0` を併せて確かめる。
   原典も同じ順で捨てる（`dungeon/FaultHandling.scala:307-324`）。どちらの形にするかはテストの担当が決め、名前と doc を合わせる
7. **`mark_dying` の単体テスト**（11.13.12）：段 4b の PR で足すのは、原典と一致する形（親が自分の子を止めた実行で印が付き、親は
   `Recreation` で待つ：`g:pre_restart`、`x:post_stop`、`g:post_restart`）だけである。原典と違う形（`system.stop` で止めた子を、
   子を残して再起動する親が待つ）の red は、#347 で足す（前提 3。申し送りは 11.13.23）。今のテストに直しは要らない

#350 の扱い（オーナー決定、2026-11-28）で足した申し送り：

8. **#350 の red 3 本は入れない（#350 で規則を書く）**：`stage4b_tests.rs` の
   `a_child_started_with_a_strategy_is_decided_by_its_parents_strategy`（f31123e）、
   `a_child_started_with_a_restart_limit_is_restarted_by_its_parents_policy`、
   `a_child_started_with_an_all_for_one_strategy_does_not_restart_its_siblings`（どちらも d35ca6d）。3 本は「生成のときの戦略は
   判断に加わらない」を期待するが、規則の 1（生成のときに戦略を渡した子は、その戦略で判断する。11.13.4 の「生成のときの戦略と
   親の戦略の優先（#350）」）と逆で、main からある 19 本とも食い違う。3 本は d35ca6d の木にあり、そこで落ちる（2026-11-28 に `cargo test -p fraktor-actor --lib a_child_started_with` で実測。3 本とも落ち、`stage4b_tests.rs` の `:318`、`:351`、`:388` の assert で止まる）。PR #300 から外すのは
   テストの担当である。f31123e のほかの 2 つの直し（6 の `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` と、1 の #332 の
   red の doc）は残す。規則と今のコードの食い違い（11.13.4 の同じ節）は 57ea251・d39b871 で消え、規則の 1 はいまの
   `stage4b_tests.rs` の 3 本、`a_child_started_with_a_strategy_is_decided_by_it_under_a_parents_all_for_one`、
   `a_child_started_with_a_strategy_is_decided_by_it_over_the_parents_decider`、
   `a_child_started_with_a_strategy_without_a_decider_is_decided_by_it` が確かめる。早い戻りの all-for-one の範囲は
   `a_child_started_with_an_all_for_one_strategy_takes_its_siblings_along` が確かめる（9 の 3）

PR #300 のマージの前の読み（65c9ee1、Opus 5.5。記録は coordinator の memo `review-300-final.md`）で足した申し送り。1 と 2 は本番の直し（11.13.6、11.13.3）の前は落ち、直したあとに
通る red にした。3〜5 は、本番の処理を 1 か所外すと落ちるテストが無かったもの（読みが本番を 1 か所ずつ壊して流した表の m2、m4、
m6）である。いまは 3〜5 を次の試験が確かめる。

9. **マージの前の読みの 1・2 の red と、本番を外しても落ちないテストの穴（m2・m4・m6）**：
   1. **`pre_restart` で作った子が、親の再起動のあとに動く**（11.13.6 の「生き残りを控える時点」。原典
      `dungeon/FaultHandling.scala:280`、`:293-294`、`dungeon/Children.scala:340-347`）。読みの一時テストの形：トップレベルの `Plain` の
      下に `spawn_child(…, one_for_one(3))` で親を作り、親の `pre_restart` は `context.actor_of` で `late` を作って子を残す。親に `boom` を
      送り、再起動のあとで `late` に `ping` を送る。期待は、`late` が親の後半の `Recreate` で再起動し（`late:pre_restart`、
      `late:post_restart`）、そのあとで `late:ping` が 1 回あり、`run_until_idle()` のあとに `late` の suspend の数が 0 であること。
      65c9ee1 では `late:ping` が無い（読みの実測）。
      あわせて、`stage4b_tests.rs:808` の `a_child_created_under_a_suspended_parent_receives_the_parents_suspend` は、`run_until_idle()` の
      あとの `late` の suspend の数を `Some(1)` と期待していて（`:837-839`）、原典と違う終わりの状態を固めている。期待を原典どおり
      （親の再起動のあとは 0、`late` は再起動して通常のメッセージを処理する）にする。期待を 0 にしたあとも、このテストが
      suspend の受け継ぎ（`spawn_at` の `:1670-1682`。読みの m5）を外したときに落ちるかは確かめていない（受け継ぎが無いと `late` は
      suspend されないまま `Recreate` を受け、debug の `debug_assert`（`:3984`）に当たる見込み）。落ちなければ、親の後半より前に
      `late` へ送ったメッセージが `late:post_restart` のあとで処理される、という順でも確かめる
   2. **失敗中にもう一度失敗した親が、前の張本人の子も suspend する**（11.13.3 の「失敗中にもう一度失敗したとき」。原典
      `dungeon/FaultHandling.scala:220-225`）。読みの一時テストの形：トップレベルの下に `spawn_child(…, default)` で親 `p` を作る。
      `p` の `supervisor_strategy` は、panic する decider と、panic する `with_child_terminated` のフックを持つ。`p` は `pre_start` で
      `context.actor_of` を使い、受け継ぐ子 `c` と `d` を作る。`pre_restart` は子を残す。`c.tell("boom")` のあと `system.stop(&d)` で、
      `p` は `Failed(c)` で decider が panic し（1 度目）、失敗中に `ChildTerminated(d)` のフックも panic する（2 度目）。期待は、debug で
      panic しないこと、`c` が自分への最後の `Recreate` より前に通常のメッセージを処理しないこと、`run_until_idle()` のあとに `c` が
      `ping` を処理し、suspend の数がすべて 0 であること。65c9ee1 では `fault_recreate` の `debug_assert`（`:3984`）で panic する
      （読みの実測）。記録の全体の順は、原典の順を追って担当が決める。main の記録（`["c:pre_start", "d:pre_start", "p:pre_restart",
      "p:post_restart", "c:ping"]`）は、子の終了のフックの失敗が publish だけの 4a の形なので、そのまま期待にしない
   3. **生成のときの all-for-one の戦略は、トップレベルでない親の下で兄弟まで及ぶ**（読みの m2。11.13.4 の「規則と今のコードの
      食い違いは、57ea251・d39b871 で消えた」）。`stage4b_tests.rs` の
      `a_child_started_with_an_all_for_one_strategy_takes_its_siblings_along` が確かめる：トップレベルでない `middle` の下で
      `a` を all-for-one の戦略で作り、`b` を既定の戦略で作って `a` を失敗させ、`a` の decider だけが 1 回聞かれ、`a` と `b` の
      `pre_restart`・`post_restart` が 1 回ずつ記録され、`middle` の decider は 0 回で、どちらも止まらないこと（main の
      `strategy_for` → `apply_all_for_one` と同じ意味）
   4. **子を待つ間に作られた子が、親の再起動のあとに動く**（読みの m4。11.13.6 の後半の 1 の「待つ間に作られた子は含む」）。親が
      子を止める `pre_restart` で `Recreation` で待つ間に、子の終了のフックか `WeakActorSystem::spawn_child` で子を作り、親の再起動の
      あとでその子が再起動して（`post_restart` が 1 回）、通常のメッセージを処理し、suspend の数が 0 であることを確かめる。
      `stage4b_tests/recreate_test.rs` の `a_child_created_while_the_restart_waits_is_restarted_with_the_survivors` が外からの生成
      （`spawn_inheriting`）を、`a_child_created_in_the_child_terminated_hook_is_restarted_with_the_survivors` が子の終了のフックの
      生成を確かめる。後者は、フックを `finish_recreate` の後ろへ移す一時変異で落ちることを実測した（`y:post_restart` が 0 回で、
      記録は `parent:pre_restart`、`parent:post_restart`、`y:pre_start`）
   5. **`faultResume` は、張本人の子にだけ原因を渡す**（読みの m6。11.13.7 の `Resume` の行。原典 `dungeon/FaultHandling.scala:146-151`、
      `dungeon/Children.scala:216-222` の `child.resume(if (perp == child) causedByFailure else null)`）。
      `executor_value_test.rs` の `a_resume_after_a_failure_carries_the_cause_to_the_perpetrator_child_only` が確かめる：function ref の
      親の decider の panic で `k` が原因つきの `Resume` を受け、`k` の張本人の子 `x` には原因つき、兄弟 `y` には原因なしの
      `Resume` が 1 通ずつ届く（11.13.7 の「`Resume` を送るのは、メールボックスの無い親の decider の panic と、そこから広がる
      `faultResume` だけ」の経路）

#### 11.13.19 PR #300 の設計の直し 2 回目（2026-11-28、644ba80 に対して）

DS41F の敵対的な読み（a842f1a・be66057 に対して）と、前回の読み切りに答えた直しである。原典は Pekko v2.0.0、本番の行は 644ba80
（#319・#332 の本番の直し。その下に f93b541・84998b2 のテスト）。触ったのは、この文書と `actor_termination.qnt` と、Quint の証拠を
再現するスクリプト `scripts/quint_actor_termination_evidence.py` だけで、テストと本番のコードは書いていない。

| # | 指摘 | 扱い | 直した所 |
|:---|:---|:---|:---|
| 1 | `run` の本数（45 と 44） | 採った。直し 2 回目で境の 1 本を足して 46 本（正しい形 19、負の対照 26、境 1） | 11.13.11 の本数の段落と「`run` は 46 本とも通る」、11.13.17 の (d) |
| 2 | `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` の `asked` | 採った。原典の順を追うと、このテストの順では `asked == 0` の 1 つ（`c` は `boom` を取る前に suspend され、失敗しない）。644ba80 で実測した。テストが名前の性質を確かめていないことも見つけた | 11.13.13 の判断が要る 1 と表に無かった 10、11.13.18 の 6 |
| 3 | `mark_dying` を書く実行 | 採った。前提 3 を本番と原典で書き直した。原典は親の `shallDie` だけ。本番は `Executor::stop` が呼び手を問わず印を付け、`post_restart` の失敗でも子の実行で付ける。**原典と違う**：前者は新しい issue（あとで：#347 が立った）、後者は #301。親でない呼び手の停止の差は 644ba80 で実測した。§11.13.12 の単体テストは、原典と一致する観測（実測した順）に書き直した | 前提 3、11.13.4 の規則 2、11.13.6 の手順 2、11.13.12、11.13.17 の (c)(d)、11.13.18 の 7 |
| 4 | 「p が suspend した子」 | 採った。`run` を c6a52e7 で実測した形（c1 が `receive` で失敗して g を suspend する）にし、p、c1、g の 3 つの suspend を `expect` で見る。表の文も実行に合わせた | `.qnt` の `untoldEscalationLeavesTheParentSuspendedTest`、11.13.11 の負の対照の表 |
| 5 | `requestRestartPermission` の数え方 | 採った。回数を変えるのは `:59`、`:79`、`:82` の枝だけで、`:58`（上限 0）と `:61`（上限も窓も無し）は増やさない。3 通りを「許しを求める子」で書き直した | 11.13.5 の「`forall` の短絡」、11.13.4 の規則 2 の 1、11.13.13 の判断が要る 5 |
| 6 | `pre_restart` の panic のあとの `:114` | 採った。`toDie` が空ならその場で、空でなければ子を待ってから `finishRecreate` に進む、と条件つきにした | 11.13.11 の「`pre_restart` の panic と `isFailedFatally`」の 2 段落 |
| 7 | #332 の期待は既定の `guardian-supervisor-strategy` のときだけ | 採った。原典と違う（設定で変えられない）、直すのは #335 | 11.13.4 の「正しい振る舞い」、11.13.18 の 1 |
| 8 | `speaks` | 採った。原典は子ごとの戦略を持たず、`speaks` の 3 条件はどれも原典に無い。c6a52e7 で入った（#300 の差）。**原典と違う**、直すのは新しい issue。**（あとで訂正：#300 の差というのは読みの誤りで、実測で main でも同じと分かった。オーナー決定で優先を規則にし、#350 で設計と rustdoc に書く。11.13.4 の「生成のときの戦略と親の戦略の優先（#350）」と、その中の「読みの誤り」）** | 11.13.4 の 3 と「生成のときの戦略と親の戦略の優先（#350）」（元は「`speaks` を原典と照らす」）、11.13.17 の「残り」 |
| 9 | `own_strategy` の枝の `!escalation` | 採った。all-for-one の早い戻りと `!inputs.escalation` を、ずれの説明に足した | 11.13.4 の c6a52e7 のずれ 1 |
| 10 | `Termination` の状態の書き方 | 形を変えて採った。「原典と違う。直すのは #N」の形にしたが、「段 4c で外から積む口ができると差が出る」という前提は誤りだった：親の判断（one-for-one でも all-for-one でも）が、止まる途中の、開始に失敗したアクターに `Recreate` を送るので、段 4b の中で差が出る。Quint の写しで到達を確かめた。ただし既定の戦略では起きず、開始の失敗を再起動する戦略か、子を残す `pre_restart` と親でない呼び手の停止が要る。原典で作り直された c1 は suspend のまま残る（読み）。直すのは新しい issue（#255 で届く筋書きが増える。あとで：#348 が立った） | 11.13.8 の「`Termination` の状態」と「この筋書きは段 4b で起きる」、11.13.17 の (d) |
| 11 | #321 の `m` を送る時点 | 採った。f93b541 の同期点（`run_one`、`guardian` への `tick`、`run_one`）の形で書いた | 11.13.18 の 3 |
| 12 | `UntoldEscalation` は `tell_parent = false` を写していない | 形を変えて採った。読みの「ROOT はセルを持たないので表せない」は、判断する側の取り違え：`tell_parent = false` で判断するのはトップレベルのアクター（セルを持ち、親のセルを持たない。`cell.parent()` が無い）で、モデルの p がそれに当たる。「モードが広すぎる」は正しかったので、c6a52e7 の条件（one-for-one、escalation でない失敗）に絞り、モデルが持てない 2 つ（どの decider か）を読みとして書き、写していない残り（p 自身の decider の panic）も書いた。境の `run` を足した | `.qnt` の `handleFailed`、`failActor`、モードの説明、2 本の `run`、11.13.4 の Quint の段落、11.13.11 の表、11.13.17 |
| 13 | Quint の (a)(b) の再現 | 採った。`scripts/quint_actor_termination_evidence.py`（`mutants`、`controls`、`modes`、`witnesses`）を置き、11.13.17 に再現の手順を書いた。測り直した (b) で、前の版が見落としていた枝（Restart の許しを使い切る枝）が、この定数では届かないことを見つけた | 11.13.17 の (a)(b)(d) と再現の手順、検査の表 |

**新しい issue が要るもの**（運用担当が立てる。本文では「新しい issue（…番号は立ったあとで書き入れる）」と書いた。あとで：3 つとも立ち、
本文に番号を書き入れた）：

1. `mark_dying`：親でない呼び手（止まるアクター自身、ほかのアクター、実行の外）の停止にも、親の表に印が付く（前提 3）。main からある。**立ったのは #347**
2. `speaks`：戦略を渡して作った子の失敗を、親の戦略でない戦略が判断する（11.13.4）。c6a52e7 で入った（#300 の差）。**（あとで訂正：読みの誤り。#300 の差ではなく、原典と違う差でもない。生成のときの戦略は親の override の代わり。立ったのは [#350](https://github.com/fraktor-io/fraktor-rs/issues/350)「優先の規則を設計と rustdoc に書く件」。11.13.4）**
3. `Termination` の状態：止まる途中の、開始に失敗したアクターに親の `Recreate` が届くと、原典は作り直し（suspend のまま残る）、fraktor は止める（11.13.8）。開始の失敗を再起動する戦略か、子を残す `pre_restart` のときだけ起きる。原典の側はコードの読み、fraktor の側は Quint のモデルで、どちらも実測していない。main からある。**立ったのは #348**

**仕様の次の直しに回すもの**（新しい issue にするかは運用担当が決める）：Restart の許しを使い切る枝が、`FAILS = 3`、`RESTARTS = 3` では
届かない（11.13.17 の (b)）。`handleCreate` の届かない枝を消すか（同）。**（あとで：2 つとも [#349](https://github.com/fraktor-io/fraktor-rs/issues/349) に入った）**

**読み直し**：`.qnt` を直したあと、設計の本文（11.13.4、11.13.8、11.13.11、11.13.12、11.13.13、11.13.17、11.13.18）と、テストの
`stage4b_tests.rs` の #319・#332 の red と、`executor_value_test.rs` の `a_held_failure_of_a_child_that_has_left_the_table_is_dropped`、
`an_all_for_one_sibling_takes_no_message_while_its_restart_waits` を読み直した。`.qnt` の直しは負の対照のモードの中だけで、正しい形の
遷移と不変条件は変えていないので、テストの期待と食い違う所は増えていない。テストの直しが要るのは 11.13.18 の 1 の #332 の red の doc
（期待は既定の `guardian-supervisor-strategy` のときのもの、と書く）と、6（`asked` の期待を 1 つにし、名前の性質を確かめる形にする）の
2 つで、7（`mark_dying` の差の red）は新しい issue（#347）で足す。

| 検査（2026-11-28、quint 0.32.0、直し 2 回目の木） | 結果 |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | exit 0。`actor_termination.qnt` は 46 passing、探索は違反なし（最大 21） |
| `python3 scripts/quint_actor_termination_evidence.py`（`mutants`、`controls`、`modes`、`witnesses`） | 11.13.17 の (a)(b) と検査の表のとおり。期待と違う行なし |
| `untoldEscalationLeavesTheParentSuspendedTest` を `Fixed` に書き換えた写し（`controls`） | 落ちる（誤りが無ければ、p の失敗がガーディアンに届き、p の列に `Recreate` が積まれる） |
| `Termination` で待つ、インスタンスの無い c1 に親の判断の `Recreate` が届く筋書き（`.qnt` の写しに `run` を足した。repo に入れていない） | 届く。c1 は `Recreate` を取っておく（`stash == [Recreate]`、`invariant` は成り立つ） |
| 644ba80 に観測用のテストを足した使い捨ての木（`cargo test -p fraktor-actor --lib`。repo には入れていない） | `asked` のテストの順で `asked == 0`、dead letters に `boom`、`p:post_restart` 2 回。`p` に `boom` を送らない順で `asked == 0`、dead letters は空、`p:post_restart` 1 回。外から `system.stop` で止めた子を、子を残して再起動する親が待つ（`g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart`）。親が `pre_restart` で子を止める形も同じ順 |
| `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | errors 0 |
| `npm run check:aislop` | 指摘は `scripts/aislop-accepted.json` と一致 |

Rust のコードは変えていないので、repo の Rust のビルドとテストは流していない（観測用の木だけで流した）。

#### 11.13.20 #336：`pre_restart` の panic を原典どおりにする（2026-11-29）

[Issue #336](https://github.com/fraktor-io/fraktor-rs/issues/336)（点検の 8 番）の設計である。一時的なずれは、ほかの移植より先に戻す
（オーナー決定、2026-11-28）。fraktor の行は main（e683bd2）、原典の行は Apache Pekko v2.0.0 のもの。2026-11-29 に、オーナー決定
（同日の 2 回）、運用担当の決め、別の Opus の敵対的な読み（48 件）とその試作を入れて書き直した。

（追記 2026-11-29）この節の直しは PR #407 として main 4e56e0a に入った。この節の行は、直す前の形を書いた設計の時点の e683bd2 の
ものとして残す。失敗したメッセージの記録の書き込みと消しの main 4e56e0a での行は、書く所が `executor_value.rs:3109-3110`（`Kill`）・
`:3144-3145`（`receive` の失敗）・`:3640-3641`（`handle_failed` の頭）、消す所が `:3068-3069`（`invoke` の頭）・`:4134-4135`（後半の頭）、
`pre_restart` の送り手のフォールバックが `:4066` である。#311 の直し（11.13.22）がこれらを変える。

**原典の振る舞い**：`faultRecreate`（`dungeon/FaultHandling.scala:92-118`）は、`preRestart` をいつも `try` で囲む。捕まえるかどうかを
系で分けることはない。

1. 失敗したメッセージ（`currentMessage`）を `optionalMessage` にする。無ければ `None`（`:101`）
2. `if (!isFailedFatally) failedActor.aroundPreRestart(cause, optionalMessage)`（`:104`）
3. 投げた例外（`handleNonFatalOrInterruptedException`）を `PreRestartException(self, e, cause, optionalMessage)` に包み、
   `publish(Error(ex, self.path.toString, clazz(failedActor), e.getMessage))` で出す（`:105-108`）。親には送らない
   （`Actor.scala:213-217` の doc：「this exception is not propagated to the supervisor ... only visible as log entry on the event
   stream」）
4. `finally` で `clearActorFields(failedActor, recreate = true)`（`:109-111`）
5. `:113` の assert のあと、`setChildrenTerminationReason(ChildrenContainer.Recreation(cause))` が偽ならその場で `finishRecreate`、
   真なら止めた子を待つ（`:114`）。panic が無かったときと同じ道である

`FailedFatally` は立てない。立てるのは `:299`（`finishRecreate` の `catch`）だけである（11.13.11）。

`PreRestartException`（`Actor.scala:225-236`）は `ActorInitializationException` の下の型である。`getCause` は `preRestart` が投げた
例外で、`getMessage` は次の文になる。先頭の `<path>: ` は `enrichedMessage`（`:203-204`）が付ける。

```text
<path>: exception in preRestart(<originalCause.getClass>, <m.getClass または None>)
```

publish する `Error` は、cause が `PreRestartException`、log source が失敗したアクター自身のパス、message が `preRestart` の例外の
`getMessage`（`SupervisorSpec` では `Don't wanna!`）になる。`EventFilter[PreRestartException]("Don't wanna!")` が当たるのは、
`throwable.isInstance(cause)` のうえで `msg` か `cause.getMessage` が合うときである（`TestEventListener.scala:332-336`）。

**fraktor の今**（main e683bd2。#335 の直しの前）：

- 再起動の前半は `fault_recreate`（`executor_value.rs:3969-4014`）。`pre_restart` は catcher があれば catcher の下で、無ければ
  直接呼ぶ（`:3983-3992`）
- catcher のある系（`ActorSystem::with_failure_catcher`、移植テストの `FraktorSpec`）では、panic は `RunOutcome::Failed` になる。
  `:3994-3996` で `publish_child_failure(&target, RUNTIME_CAUSE, &message)` を 1 回出し（cause の名前は `RuntimeException`、
  cause の文は無い）、`:4000` 以降は panic が無かったときと同じに進む。再起動は続き、`fatal`（`FailedFatally` に当たる）も立たない
- catcher の無い系（`ActorSystem::new`、`actor_system_value.rs:103-105`。doc の `:153-158` が「has no catcher and lets a panic out」と
  書く）では、panic が `fault_recreate` から巻き戻る。`Lent::drop`（`:4209-4216`）が `mark_fatal`（`:3288`）を呼び、次の `lend`
  （`:3305-3309`）が `stop_all`（`:3241`）でシステムを終わらせる。`pre_restart` に限らず、`receive`、`pre_start`、recipe、decider、
  `post_stop` のどの panic でも同じである
- どちらの系にも `PreRestartException` に当たる型もイベントも無い
- decider の panic による escalation（`handle_failed` の `DeciderPanicked`、`:3575-3580`）と、子の `Failed` を判断したあとに通常の
  メッセージを受けずに再起動される親では、`failed_sender` が書かれない。`pre_restart` の `sender()` は自分自身になる（`:3982` の
  フォールバック）。原典は `handleFailure` の先頭で `currentMessage = Envelope(f, f.child, system)` にする
  （`dungeon/FaultHandling.scala:306`。子が表にあるかを確かめる `:307` より前）。そのため `optionalMessage` は `Some(Failed)`、
  `sender()` は子になる（`ActorCell.scala:615-618`）。`currentMessage` を `null` に戻すのは `invoke` の成功（`:578`）と
  `clearActorFields`（`:738`。`FaultHandling.scala:110` から）だけである
- `Kill` は `&str` の `"Kill"` で表している（`executor_value.rs:88`、`:3045`、`:1150`、`:1303`、`kernel/actor/dead_letters_shared.rs:114`）。
  原典は `case object Kill`（`Actor.scala:68`）で、受けると `ActorKilledException("Kill")` を投げる（`ActorCell.scala:594`、
  `Actor.scala:177`）

実測（2026-11-29。e683bd2 の使い捨ての worktree にテストを置いて実行し、worktree ごと消した）：

| 筋書き | 出た `Error`（順に。source はどれも子のパス） | そのあと |
|:---|:---|:---|
| catcher あり。`SupervisorSpec.scala:421-460` の写し（1 つ目の個体の `pre_restart` が panic、2 つ目の個体を作る recipe が panic） | `RuntimeException`「Expected」、`RuntimeException`「Don't wanna!」、`RuntimeException`「Don't wanna!」。cause の文はどれも無い | `Ping` に答えが無い（子は止まっている。#301）。作った個体は 2。システムは終わらない |
| catcher あり。上の写しで recipe が失敗しない形 | `RuntimeException`「Expected」、`RuntimeException`「Don't wanna!」 | `Ping` に `pong` が返る |
| catcher なし。all-for-one の子に `Kill`、子の `pre_restart` が panic | なし | `run_until_idle()` が巻き戻り、次の `is_terminated()` が真。`post_restart` は 0 回（下調べの 18f6690 と同じ） |

**直した形**（オーナー決定 2026-11-29 の 2 回と、運用担当の決め。行は main e683bd2）：

1. **std では原典どおりいつも捕まえる**（オーナー決定 1）。既定の catcher は **境界の port**（`ShardBoundary`、
   `kernel/executor/shard_boundary.rs:33`）から受け取る（下の比べの案 B）。`ShardBoundary` に既定つきのメソッド
   `fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> { None }` を足し、std の `ChannelBoundary`
   （`adaptor/channel_boundary.rs:79`）が `Some(Arc::new(UnwindCatcher))` を返す。`ActorSystem::with_setup`
   （`actor_system_value.rs:115-136`。`new`、`with_extensions`、`with_dead_letter_trampoline` もここを通る）は、渡された境界が
   catcher を返せば、それを入れる。`with_failure_catcher` と `with_setup_and_failure_catcher` は、その上に渡した catcher を入れ直す
   （`set_failure_catcher`、`executor_value.rs:886`）。kernel は std を知らず、`#[cfg(feature = "std")]` も書かない。std の利用者の
   ふつうの入口 `ActorSystem::new(name, Arc::new(ChannelBoundary::new()))`（repo の中で 52 か所）は、そのまま原典どおり既定で捕まえる
   （`dungeon/FaultHandling.scala:102-108`、`ActorCell.scala:579-581`）。境界の port が平台の力を運ぶのは前からの形である：
   `monotonic_time`（`shard_boundary.rs:46-48`。平台の時計）と `wake_signal`（`:66-68`）も既定 `None` で、`ChannelBoundary` が埋める。
   利用者が自分で書く境界（std の上でも）は、`failure_catcher` を上書きしなければ catcher の無い系になる。trait の doc にそう書き、
   std の境界は `UnwindCatcher` を返すよう勧める。kernel の `FunctionBoundary`（`function_boundary.rs:80`）は `None` のまま

   比べた案（2026-11-29、HEAD c2959bd（コードは e683bd2）の使い捨ての worktree で試作して比べ、worktree ごと消した）：

   | 案 | 形 | `ActorSystem::new(…, ChannelBoundary)` が既定で捕まえるか | syn checker（`cfg-std-forbid`・`port-adaptor-boundary` を含む 10 の決まり） | 公開 API | 全体のテスト | `no_std` の核 |
   |:---|:---|:---|:---|:---|:---|:---|
   | A | adaptor に std の入口を置く（`impl ActorSystem { pub fn on_std(name) }` を `adaptor/std_actor_system.rs` に。中身は `with_failure_catcher(name, ChannelBoundary, UnwindCatcher)`）。kernel の `new` は catcher なしのまま | **捕まえない**（実測：巻き戻り、系が終わる）。`on_std` は捕まえる。std の利用者が kernel の `new` を直接呼ぶと原典と違う形のまま残り、repo の 52 か所の `new` も直らない | clean | 構築子を 1 つ足すだけ | 足すだけなので変わらない（流していない） | 変わらない |
   | **B（採った）** | 境界の port に `failure_catcher()` を足し、`ChannelBoundary` が `UnwindCatcher` を返す。`with_setup` がそれを入れる | **捕まえる**（実測：巻き戻らず、系は終わらない）。`with_setup(…, ChannelBoundary, empty)` も同じ。上書きしない自前の境界と `without_failure_catcher` は捕まえない（実測） | clean | `ShardBoundary` に既定つきのメソッドを 1 つ足す（実装する人には破れない）。`ChannelBoundary` の振る舞いが変わる | 149 本の binary、1709 件が通り、落ちたのは 0 件（既存の 3 件を `without_failure_catcher` に付け替えた形） | `cargo check -p fraktor-actor --no-default-features` と `--target thumbv7em-none-eabihf` が通る。`no_std` の境界は `None` で、下の 2 の環境の違いの行と合う |
   | C | kernel の setup に `FailureCatcherSetup`（`Setup`）を置き、`with_setup` が読む。adaptor は `UnwindCatcher::setup()` を出す | **捕まえない**（実測：`new` と空の setup では巻き戻る）。`with_setup(…, ActorSystemSetup::empty().with_setup(UnwindCatcher::setup()))` と書いたときだけ捕まえる | clean | `FailureCatcherSetup` の型と `UnwindCatcher::setup` を足す | 足すだけなので変わらない（流していない） | 変わらない |

   A と C は、std の利用者のふつうの入口（`ActorSystem::new` に `ChannelBoundary` を渡す形）を既定で捕まえる形にできない。B だけが、
   抑制も kernel の `#[cfg]` も使わずにそれを満たす。B は「std に依存するコードを adaptor に移す」（`cfg-std-forbid` の決まりの文）
   の形でもある：`UnwindCatcher` を選ぶのは adaptor の `ChannelBoundary` で、kernel は port を読むだけである
2. **環境の違い（直さない）**：`no_std` の核は `catch_unwind` を持たず（`lib.rs:3`、`supervision/failure_catcher.rs:21-31`）、
   catcher を入れない系では、どの panic も呼び手まで巻き戻り、次の呼び出しで系が終わる。`panic = "abort"` で作ると、std でも
   panic は捕まえられずプロセスが終わる（repo の `Cargo.toml` に `panic = "abort"` は無い）。**どちらも、std で unwind のときは
   原典どおり捕まえる**。原典で捕まえないのは fatal（`VirtualMachineError` など）だけで、uncaught handler が
   `jvm-exit-on-fatal-error`（`reference.conf:90`、既定 `on`）なら `System.exit`、`off` なら `terminate()` する
   （`ActorSystem.scala:875-896`）。巻き戻りと次の呼び出しの `stop_all` は、この fatal の道に当てる
3. **catcher の無い系を作る口は test-support だけ**（オーナー決定 5）：`#[cfg(feature = "test-support")] pub fn
   ActorSystem::without_failure_catcher(name, boundary)`。中身は `new` のあとで `Executor::clear_failure_catcher`
   （新しい `pub(crate)`。`self.catcher = None`）を呼ぶ。**原典と違う**：原典の `jvm-exit-on-fatal-error` に当たる公開の設定が
   無い。直すのは [#393](https://github.com/fraktor-io/fraktor-rs/issues/393)、原典の行は `reference.conf:90`、
   `ActorSystem.scala:891-896`
4. **イベントを原典の `PreRestartException` の形にする**（下の表）。後半へ進む条件（`:4000-4008`）、`fatal` を立てないこと、stash を
   戻す位置（`:3976`）は今のまま
5. **原因の文は、文言と並びを原典と同じにする**（オーナー決定 2）。違ってよいのは、JVM のクラス名の所に Rust の型の名前
   （`core::any::type_name`）が入ることだけである
6. **型の名前を運ぶ**（オーナー決定 3）：`RunOutcome::Failed` に `cause_type: &'static str`（投げた値の Rust の型の名前）を足し、
   `Failure` と `RestartCause`（`dispatch/system_message.rs:32-60`）まで運ぶ。`cause_name`（`EventFilter` が照らす名前）は今のまま残す
7. **`Kill` と `ActorKilledException` を公開の型にする**（オーナー決定 4。#336 の中で入れる）：`pub struct Kill;`（原典
   `case object Kill`、`Actor.scala:68`）と `pub struct ActorKilledException`（原典 `final case class ActorKilledException(message)`、
   `Actor.scala:177`）。置き場は `kernel/actor/` の `identify.rs`、`invalid_actor_name_exception.rs` と同じ並び。受けた `Kill` は
   `ActorKilledException("Kill")` の失敗になる（`ActorCell.scala:594`）。**文字列の `"Kill"` は普通のメッセージになる**（原典で
   `"Kill"` という `String` が普通のメッセージであるのと同じ）。重さは、本番 4 か所（`executor_value.rs:1150`・`:1303`・`:3045`、
   `dead_letters_shared.rs:114`）とテスト 22 か所（11 ファイル）の付け替えで、#336 に入る大きさと見た
8. **escalation と、`Failed` を判断したあとの親**（運用担当の決め）：`handle_failed`（`:3563`）の頭、`is_child_in_table` の前で、
   `cell.set_failed_sender(Some(failure.child.clone()))` と型の欄 `type_name::<Failure>()` を書く（原典 `:306` と同じ場所、同じ寿命）。
   `pre_restart` は原典どおり `Some(Failed)` を受けた形の文になり、`sender()` は子になる。消す所は今のまま（実行の始め `:3008` と
   後半 `:4037`。main 4e56e0a では `:3068-3069` と `:4134-4135`。#311 で 11.13.22 の直した形の 4 に置き換わる）。副作用：子の `Failed` を判断したあと通常のメッセージを受けずに止まった親では、`post_stop` の `sender()` も子に
   なる（`finish_terminate` は `failed_sender` を渡す）。原典も `currentMessage` が `Envelope(Failed, child)` のままなので合う。この形を
   確かめるテストは無い
9. **`EventFilter` の上位型の照らしと数え方は #382**（オーナー決定 6）。#336 のテストは、#382 の前もあとも同じ意味になる形にする
   （下の申し送り）

| 欄 | 値 | 原典 |
|:---|:---|:---|
| cause の名前（`cause_name`） | `PreRestartException` | `FaultHandling.scala:106` |
| cause の文（`cause_message`） | `{失敗したアクターのパス}: exception in preRestart(class {原因の型}, {メッセージ})`。{メッセージ} は、失敗したメッセージがあれば `class {その型}`、無ければ `None` | `Actor.scala:203-204・232-235` |
| message | `pre_restart` の panic の文（`UnwindCatcher` が payload から読む文。`adaptor/unwind_catcher.rs:52-60`） | `FaultHandling.scala:107` の `e.getMessage` |
| log source | 失敗したアクター自身のパス | `:107` の `self.path.toString` |
| log class | `ACTOR_LOG_CLASS`（`executor_value.rs:91`。今の `failure_reason` と同じ） | `:107` の `clazz(failedActor)` |
| 届け先 | event stream と event sink に同じ 1 件（今の `publish_child_failure` と同じ道）。親には送らない | `:107`、`Actor.scala:213-217` |

{原因の型}（原典の `originalCause.getClass`。投げた値のクラス）は `RestartCause.cause_type` で、次のとおりにする。

| 再起動の原因 | {原因の型} | 原典 |
|:---|:---|:---|
| `receive`・子の終了のフック・decider の panic | payload の downcast：`&'static str` なら `type_name::<&str>()`（`&str`）、`String` なら `type_name::<String>()`（`alloc::string::String`）、ほかは `type_name::<Box<dyn Any + Send>>()`（`alloc::boxed::Box<dyn core::any::Any + core::marker::Send>`） | 投げた例外のクラス |
| `Kill` | `type_name::<ActorKilledException>()` | `ActorCell.scala:594` |
| 開始の失敗（all-for-one で巻き込まれた兄弟の原因になる） | crate の中の印の型 `ActorInitializationException`（`pub(crate)`。公開の型は足さない）の `type_name` | `ActorCell.scala:676-700`（`create` が `ActorInitializationException` に包む） |
| 子の終了のフックで停止中の親が子生成を拒否 | `type_name::<IllegalStateException>()`（`fraktor_actor::kernel::actor::IllegalStateException`、#410 で導入・#413 で統一） | `dungeon/Children.scala:313-314`、`dungeon/FaultHandling.scala:335-338` |

{メッセージ} の型は、`receive` の失敗なら受けたメッセージの `Message::payload_type_name`（`message/message_value.rs:227`）、`Kill` なら
`type_name::<Kill>()`、escalation と `Failed` の判断のあとなら `type_name::<Failure>()`（`fraktor_actor::kernel::dispatch::system_message::Failure`。
原典の `class org.apache.pekko.dispatch.sysmsg.Failed` に当たる）。失敗したメッセージの無い兄弟・生き残り（最後に処理したのが成功した
通常のメッセージ）は `None` で、原典の `currentMessage == null`（`ActorCell.scala:578`）と合う。自分も失敗していた生き残りは、自分の
失敗したメッセージの型を持ったままになり、原典もその子の `currentMessage` は失敗した envelope のままなので合う。

payload が `&str`・`String` でない panic（`std::panic::panic_any(T)`）は、型を知らない catcher からは `T` の名前を取れない
（`Box<dyn Any + Send>` から元の型の名前を取る口が Rust に無い）。原典の `getClass` はどの値にも答えるので、ここは Rust で同じ
振る舞いを作れない所である。名前は `Box<dyn Any + Send>` のものにし、message は今のとおり空になる（`UNKNOWN_FAILURE_MESSAGE`）。
報告した。

`docs/guides/porting-and-design.md` に足す 1 行（この PR で足す。オーナー決定 2）：

```text
| JVM のクラス名（`getClass`。`Class.toString` の `class <完全名>`） | `class ` の後ろに Rust の型の名前（`core::any::type_name`）を入れる。文言と並びは原典のまま。panic で投げた値の型は payload の downcast で取り、`&str` と `String` のほかは `Box<dyn Any + Send>` の名前になる。Rust の値の無い原因・メッセージ（`Kill`、`ActorKilledException`、開始の失敗）は port の型の名前を使う | `docs/design/issue-234-multithread-executor.md` の 11.13.20 | オーナー（2026-11-29 に決定） | `type_name` の文字列は std が安定を保証せず、置き場所（lib か `tests/`）でも変わるので、テストの期待は `type_name::<T>()` から組み立てる |
```

`docs/pekko-differences.md` の #336 の行は、コードが入ったら閉じ、次の 3 行に分ける（この PR で書き換える）：

```text
| 環境の違い（`no_std`。写していないのではない） | `no_std` の核の catcher の無い系 | `dungeon/FaultHandling.scala:102-108`、`ActorCell.scala:579-581` | std では原典どおり捕まえる（std の `ChannelBoundary` が既定の catcher `UnwindCatcher` を返すので、`ActorSystem::new` は既定で捕まえる）。`no_std` の核は `catch_unwind` を持たず、catcher を返さない境界の上で catcher を渡さない系ではどの panic も呼び手まで巻き戻り、次の呼び出しで系が終わる（原典の fatal の道に当てる。`ActorSystem.scala:875-896`） | #336 | 直さない（環境の違い） | — |
| 環境の違い（Rust の `panic = "abort"`。写していないのではない） | `panic = "abort"` で作ったとき | 同上 | std では原典どおり捕まえる。`panic = "abort"` で作ると panic は捕まえられず、プロセスが終わる | #336 | 直さない（環境の違い） | — |
| 一時的（原典どおりに戻す） | catcher を外す公開の設定 | `reference.conf:90`、`ActorSystem.scala:891-896` | catcher の無い系を作る口は test-support の `ActorSystem::without_failure_catcher` だけで、原典の `jvm-exit-on-fatal-error` に当たる公開の設定が無い | #393 | | open |
```

**Quint**：#336 の直しは、決定 1〜6 と運用担当の決めを入れても `actor_termination.qnt` の状態遷移を変えない（イベント、cause の文、
`sender()`、catcher の有無はモデルの外）。#335 の直し（11.13.21）を取り込んだ `.qnt`（`step` の `any` に `killGuardian` を足した形と、
`runSysWith` の `preOk`）で (a)〜(d) を確かめ直した。

- `restartActor` の引数 `preOk`（偽が、catcher の下で panic する `pre_restart`）、`runSysWith`、`step` での `d` の流用
  （`d == DEscalate` が panic する `pre_restart`。`fails` がある間だけ選べるが、`fails` は減らさない。`Fixed` では状態に効かないので、
  予算を減らすと他の失敗の探索だけが減る。読みの 1-5 は採らない）、負の対照のモード `PreRestartPanicAborts`・`PreRestartPanicFatal` は
  前の版のまま
- `run` は 56 本（正しい形 25 本、負の対照 30 本、境 1 本）。#336 の 4 本と #335 の 6 本を、46 本の版に足した数である

(a) わざと壊した版で違反するか（2026-11-29、quint 0.32.0、seed `0x1`。`scripts/quint_actor_termination_evidence.py`。マージした
`.qnt`）：

| 検査 | 結果 |
|:---|:---|
| `modes --repeat 3`（20 手・1 万本、29 のモード） | `PreRestartPanicAborts` 3/3、`PreRestartPanicFatal` 3/3（前の版と同じ）。0/3 は `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、`SuspendThePerpetrator`、`GuardianKeepsSpawning` の 5 つで、ほかは 3/3。`SuspendThePerpetrator` と `GuardianKeepsSpawning` の 0/3 は #335 の報告（11.13.21 の (a)）と同じ形である。`IgnoreUndecidedRecreate` は前の版の 0/3 から 3/3 になった（seed と `step` の形しだい。11.13.11 の「探索の届く深さ」） |
| 不変条件を 1 つずつ指定した `quint run`（`init` をそのモードにした写し、20 手・1 万本、seed `0x2`） | `PreRestartPanicAborts` は `settledMeansResumed` だけが違反し、`aFailedRestartOnlyStops`、`postStopOnce`、`waitsEnd`、`aDownGuardianLeavesNoActor` は成り立った。`PreRestartPanicFatal` は `aFailedRestartOnlyStops` だけが違反した |
| `controls` | 負の対照の `run` 30 本を `Fixed` に書き換えた写しで、#336 の 2 本も #335 の 2 本も落ちる。境の `run` は通り、広げた `UntoldEscalation` では落ちる。期待と違う行なし |
| 正しい形の `run` を誤りのモードから始めた写し（`quint test`） | `aPanickingPreRestartStillRestartsTest` は両方のモードで落ちる。`aPanickingPreRestartWaitsForTheChildrenItStoppedTest` は `PreRestartPanicAborts` で落ち、`PreRestartPanicFatal` では通る（その筋書きは `fatal` を読む手を含まない） |
| `mutants` | 11 通りとも期待どおり |
| `bash scripts/quint-check-specs.sh` | exit 0。`actor_termination.qnt` は 56 passing、探索は違反なし（跡の長さは最大 21、平均 20.89） |

(b) 各 action と枝が起きるか（`witnesses --seed 0x1`、20 手・1 万本）：`sys_recreatePreRestartPanicsAtOnce` 21 本、
`sys_recreatePreRestartPanicsWaits` 35 本、`sys_recreatePreRestartPanicsPostRestartFails` 31 本。panic の無い同じ枝は 111 本、114 本、
59 本。`killGuardian` は 1360 本（#335 の報告と同じ）。札は `runSysWith` に渡す `preOk` と同じ式（`d == DEscalate`）で決まり、
`Fixed` では panic の札の跡も panic の無い札の跡も同じ状態を通るので、この数は「その枝の入力が出た」ことだけを示す。

(c) 本番との対応：

| モデル | 本番 |
|:---|:---|
| `runSysWith` の引数 `preOk` | `fault_recreate` の catcher の答え（`executor_value.rs:3983-3992`）。偽が `RunOutcome::Failed`。直したあとは、この枝が `PreRestartException` を出す（直す関数と枝の 6） |
| `restartActor` の `preOk` が偽のときも `fatal` を立てないこと | `fault_recreate` が `suppress_post_stop` も後半の失敗の枝も通らずに `:4000` へ進むこと |
| `restartActor` の `preOk` が偽のときも子を待つこと | `:4000-4008`（`dying` が空でなければ `WaitReason::Recreation`、空ならその場で `finish_recreate`） |
| `PreRestartPanicAborts`、`PreRestartPanicFatal` | 本番に無い形（muse が踏みうる誤り。panic の枝で `return` する、`finish_recreate` の失敗の枝を流用する） |
| モデルが catcher のある系だけを書くこと | `ChannelBoundary` が返す既定の `UnwindCatcher`（直した形の 1）。catcher の無い系（`no_std`、`without_failure_catcher`）はモデルの外 |

(d) 検査の範囲と見られないもの：

- 範囲は 11.13.17 の (d) と 11.13.21 の (d) のとおり（木、予算、CI の 20 手・1 万本、`killGuardian` は予算を使い切ったあとだけ）。
  `run` は 56 本
- `preOk` を読むのは誤りの 2 つのモードだけで、`Fixed` では `preOk` は何もしない。そのため正しい形の 2 本の `run` は `runSys`
  と同じ世界を通り、(c) の「`fatal` を立てない」「子を待つ」はモデルでは作りによっていつも成り立つ。#336 の証拠の強さは、負の
  対照の 2 本と、そのモードからの探索（(a)）にある（読みの 4-1）
- 見られないもの：出るイベント（cause の名前、cause の文、数、順）、`cause_type` と型の欄の寿命、escalation の `sender()`、
  catcher の有無、`Kill` の型。モデルはどれも状態に持たないので、T2〜T8 のテストで確かめる。`PreRestartPanicFatal` を見つける
  `aFailedRestartOnlyStops` は段 4b の仮の性質（11.13.11）なので、#301 で置き換えるときに、このモードを見つける性質も置き換える
- 探索は抜き取りで、違反が出なかったことは「流した範囲で反例を見なかった」という意味である

**試作で比べたもの**：

| 比べたもの | 結果 | 採ったもの |
|:---|:---|:---|
| イベントの形（書き手の試作。`fault_recreate` の publish を上の表の形に替え、型の欄を足した） | 2 つ目の `Error` が `PreRestartException`、cause の文が付き、`Ping` に `pong` が返った。全体のテストは 1709 件が通った | この形 |
| 原因の欄（読み手の試作の案 A・1・2・3） | A（`cause_name`）は決定 2 に合わない。1（`type_name_of_val`）はどれも `dyn core::any::Any + core::marker::Send` になる。2（payload の downcast）は `&str`・`String` だけ名前が取れる。3 は 2 に `Kill`・`ActorKilledException` の型を足したもの | 案 3（オーナー決定 2・4） |
| escalation の形（読み手の試作の (1)） | `pre_restart` の `sender()` が子になり、文の末尾が `class …::Failure)` になった。全体のテストは 1717 件が通った | この形（運用担当の決め） |
| std の既定の catcher（読み手の試作の (8)） | kernel の `with_setup` に `#[cfg(feature = "std")]` で入れた形。付け替えなしでは 3 件が落ち、`without_failure_catcher` に付け替えると 1717 件が通った。ただし syn checker の `cfg-std-forbid` に当たる | 採らない（置き場） |
| 既定の catcher の置き場（案 A・B・C。直した形の 1 の表） | A（adaptor の入口）と C（setup の欄）は `ActorSystem::new` に `ChannelBoundary` を渡すふつうの入口が捕まえない。B（境界の port）は捕まえ、syn checker が clean、全体のテスト 1709 件が通り、`no_std` の check も通る | B（オーナー決定 1・5、運用担当の決め：抑制は使わない） |
| Quint：直さない／`preOk` に専用の `nondet`／`d` の流用 | 専用の `nondet` は 20 手・1 万本が 1.6〜2.2 倍遅い。`d` の流用は差が無い | `d` の流用（前の版のまま） |

**#301・#335・#311・#382・#392・#393 との境界**：

- **#301**：#336 は前半の panic の扱いだけを変え、後半の失敗の枝（`:4060-4069`）には触れない。#301 で `FailedFatally` が入ると、
  `:104` の `if (!isFailedFatally)` で `pre_restart` そのものを飛ばし、`PreRestartException` も出ない。そのため publish は
  「`pre_restart` を走らせて panic した」ときだけにしておく。T1 は #301 の red に入る。`PostRestartException` の cause の文も
  `cause_type` を使う（`Actor.scala:247-251`）。Quint の `PreRestartPanicFatal` を見つける性質は、#301 が `aFailedRestartOnlyStops` と
  `StopAtTheTail` を見直すときに一緒に直す（11.13.15）
- **#335**（11.13.21）：`/user` 宛の `Kill` と `PoisonPill` は panic を通らないので、catcher の有無で形が変わらない。トップレベルの
  `receive` の panic と `/user` の戦略の decider の panic は、std では既定の `UnwindCatcher` で捕まり、11.13.21 の直した形になる。
  巻き戻りの道を通るのは、`no_std` の核と `without_failure_catcher` の系だけである（上の 2・3）。`/user` 宛の `Kill` は 7 の `Kill`
  の型で照らす。`PreRestartException` は親に送らないので、誰が判断するかは変わらない
- **#311**：兄弟の「失敗したメッセージ」が無いことは、原典では `currentMessage` が `null` であることの一面で、`sender()` が dead
  letters になるのと同じ所から来る（`ActorCell.scala:615-618`）。#336 は兄弟の型の欄を `None` にし、escalation と `Failed` の判断の
  あとの `sender()` と型の欄を原典に合わせる（上の 8）。#311 は `currentMessage` の無い時のフックの sender を直す（兄弟と生き残りの `pre_restart`、`pre_start`、
  `post_restart`、子の終了のフック、`post_stop` の 3 つの道）。2 つの欄は 1 つの記録にまとめ、消す所を変える（11.13.22）
- **#382**：`EventFilter` の上位型の照らし（原典の `isInstance`、`TestEventListener.scala:332-336`）と数え方（原典は最初に当たった
  filter 1 つだけが数える。`:593-597`。fraktor は当たったものをすべて数える。`event_sink_registry.rs:101-108`）。#336 のテストは
  filter を原典にあるものだけにし、否定の数え方を event stream で読む形にしたので、#382 の前もあとも同じ意味になる
- **#392**：既定の系での再入（上の付け替えの 3 つ目）
- **#393**：catcher を外す公開の設定（上の 3）

**読み（`review-336-design.md`、48 件）の採否**：

| 項目 | 採否 | 入れた所、または採らない理由 |
|:---|:---|:---|
| 1-1 escalation と `Failed` の判断のあとの親 | 採る | 直した形の 8、T8 |
| 1-2 catcher の無い系の「直すのは #336」 | 採る | 直した形の 1〜3（決定 1）。11.13.11・11.13.14 も直した |
| 1-3 T6 の「既定の decider」 | 採る | T6 を `ActorLifeCycleSpec.scala:53` の `one_for_one(3)` にし、既定の戦略の対照を足した |
| 1-4 原因の欄が `cause_name` | 採る | {原因の型} の表（決定 2） |
| 1-5 panic する `pre_restart` が `fails` を減らさない | 採らない | `Fixed` で状態に効かず、減らすと他の失敗の探索だけが減る。Quint の段落に書いた |
| 1-6 行番号の照らし | 確かめのみ | 直す所なし |
| 1-7 「今のテストへの影響：無い」 | 確かめのみ | 試作の全体のテストで裏付け（1717 件） |
| 1-8 既定の `pre_restart` が unwatch しない | 採らない（#336 の外） | 原典と違う（`Actor.scala:628-631`）。issue が無いので報告した。T5 は公開の口で unwatch してから止める形にし、この差を隠さない |
| 2 catcher のある系の実測 | 確かめのみ | 「fraktor の今」と合う |
| 3-1 (a) 原因の欄 | 採る | 決定 2 |
| 3-1 (b) `originalCause eq null` の `"null"` | 採らない | fraktor の再起動はいつも原因を持ち、起きない |
| 3-1 (c) path | 確かめのみ | `target.path()` のまま |
| 3-2 message が空・null | 採らない | `UNKNOWN_FAILURE_MESSAGE` はどの失敗にも共通の今の扱いで、#336 の外。payload が文字でない panic の所に書いた |
| 3-3 source・log class | 確かめのみ | 表のとおり |
| 3-4 cause に実体が無い | 採らない（#336 の外） | `EventFilter` は `cause_message` で照らすので #336 の試験に差が出ない。7-7 と同じく報告した |
| 3-5 型の欄の寿命 | 採る | escalation の 2 行は直した形の 8。「生き残りには `None`」の言い過ぎは直した（自分も失敗していた生き残り） |
| 4-1 `preOk` の証拠の強さ | 採る | (d) に書いた |
| 4-2 witness の札の意味 | 採る | (b) に書いた |
| 4-3 予算 | 採らない | 1-5 と同じ |
| 4-4 #301 の申し送り | 確かめのみ | 境界の #301 |
| 5-1 `DieReply` の型と期待の文 | 採る | `type_name::<T>()` から組み立てる（決定 2）。`DieReply` は unit struct |
| 5-2 T2 の 0 回 | 採る | filter は原典の 2 つだけ、否定は event stream（運用担当の決め） |
| 5-3 `PreRestartException` の照らし | 確かめのみ | `final case class` なので完全一致と `isInstance` が同じ |
| 5-4 T4 の決まっていないこと | 採る | T4 に書いた |
| 5-5 T5 の `stop_children` | 採る | 公開の口だけで書く（運用担当の決め） |
| 5-6 T6 の戦略 | 採る | T6 |
| 5-7 T7 の型と子 | 採る | T7（子を持たない） |
| 5-8 親に送らないこと | 採る | T2 に decider の呼ばれた数 |
| 5-9 既定の `new` の確かめ | 採る | T7 を明示の catcher の無い `ActorSystem::new` で書く |
| 6-1 決定 1 で書き直す所 | 採る | この節と 11.13.6・11.13.11・11.13.14・11.13.21 |
| 6-2 落ちる 3 件 | 採る | 既存のテストの付け替え |
| 6-3 catcher を外す口 | 採る | 直した形の 3（決定 5） |
| 6-4 kernel から adaptor | 採る | kernel に `#[cfg(feature = "std")]` を書く形は `cfg-std-forbid` に当たる（試作の木で syn checker を流して確かめた）。抑制は使わず（運用担当の決め）、境界の port から既定の catcher を受け取る形にした（直した形の 1 の案 B） |
| 6-5 文が変わる所 | 採る（rustdoc） | 直す関数と枝の 9。ほかの設計文書（`issue-193-specs.md:156・228・355`、`issue-150` ほか）は当時の記録なので書き換えない |
| 6-6 `panic = "abort"` | 採る | 直した形の 2、差の一覧の行 |
| 6-7 原因の欄の名前 | 採る | 決定 2 |
| 6-8 Kill の型 | 採る | 直した形の 7（決定 4） |
| 6-9 `Failed` の型の名前 | 採る | `type_name::<Failure>()` |
| 6-10 環境の違いの箇条 | 採る | 対応表の 1 行に替えた |
| 6-11 filter の差 | 採る | #382 |
| 7-1 escalation の sender と message | 採る | 直した形の 8（一覧の行は要らない） |
| 7-2 原因の欄 | 採る | 決定 2 |
| 7-3 Kill が `&str` | 採る | 決定 4 |
| 7-4 panic に型が無く、`cause_name` がいつも `RuntimeException` | 一部採る | 文の原因の欄は payload の型（決定 2）。`EventFilter` が照らす `cause_name` が投げた値で分かれないこと（原典 `EventFilter[IllegalStateException]` は当たる）は #336 の外で、一覧に無いので報告した |
| 7-5 catcher の無い系のどの panic でも終わる | 採る | 直した形の 2、差の一覧の 2 行 |
| 7-6 `EventFilter` の完全一致 | 採る | #382 |
| 7-7 `Error` の cause に実体が無い | 採らない（#336 の外） | 報告した |
| 7-8 既定の `pre_restart` の unwatch | 採らない（#336 の外） | 1-8 と同じ。報告した |
| 7-9 `pre_restart` に message の引数が無い | 採らない（#336 の外） | 公開の trait の署名の変更で、新しい判断が要る。型の欄はイベントの文のためだけに持つ。報告した |
| 7-10 `class ` の後ろが port の名前 | 採る | 決定 2 の対応表の 1 行 |

ほかに読み手の試作で見つかった差：`EventFilter` の数え方（最初の 1 つだけ数える。#382 に入る）。`PoisonPill` は `&str` のまま
（原典は `case object PoisonPill`）で、決定 4 は `Kill` だけを型にする。一覧に行が無いので報告した。

**テストの担当（Sonnet）への申し送り**：#336 は T2〜T7 と T8（escalation）で閉じる。T1（原典 `SupervisorSpec.scala:421-460` の写し）は
#301 の red に入れる（運用担当の決め。2 つ目の個体の recipe の失敗を親の判断にする #301 が要る。今の red の出力は上の実測の 1 行目）。
期待の文は字で書かず、`core::any::type_name::<T>()` から組み立てる（`type_name` の文字列は std が安定を保証せず、lib と `tests/` で
`DieReply` の名前が変わることを試作で確かめた）。`panic!("Expected")` の payload は `&'static str`、`panic!("{}", x)` は `String` である。
`EventFilter` は #382 の前もあとも同じ意味になる形にする：filter は原典にあるものだけを張り、「ほかに無い」は filter で言わず、event
stream に `Error` を subscribe して読む。

| # | 置き場と系 | 入力 | 期待 | 今（e683bd2） |
|:---|:---|:---|:---|:---|
| T2 | `tests/`、`FraktorSpec` | T1 から recipe の panic だけを除いた形。one-for-one（3 回、10 秒。decider は呼ばれた数を数えて Restart）の親の下の子。個体の番号 `init` を recipe で数える。`init % 3 == 0` の個体の `pre_restart` が「Don't wanna!」で panic。`receive` は `DieReply`（unit struct）に答えてから「Expected」で panic、`Ping` に `Pong` を返す | `filter_events` は原典の 2 つだけ：`typed("RuntimeException").with_message("Expected")` 1 回、`typed("PreRestartException").with_message("Don't wanna!")` 1 回。event stream で読んだ `Error` のうち message が `Don't wanna!` のものがちょうど 1 件で、その `cause_name()` が `PreRestartException`。そのあと `Ping` に `Pong`、`inits == 2`、decider は 1 回だけ呼ばれる（`PreRestartException` は親に届かない。`Actor.scala:213-217`）、系は終わらない。decider は親のアクターの `supervisor_strategy()` に置く（トップレベルの親の下で `spawn_child` に渡した戦略は判断に使われない。#350 の規則。11.13.4）。試作の木で実測：decider 1 回、`inits == 2`、`Don't wanna!` の `Error` 1 件 | red（`Don't wanna!` の `Error` が `RuntimeException`） |
| T3 | T2 と同じ | T2 の `PreRestartException` の `Error` の中身を読む | `cause_message() == format!("{}: exception in preRestart(class {}, class {})", 子のパス, type_name::<&str>(), type_name::<DieReply>())`、log source が子のパス、message が `Don't wanna!`。stream での順は「Expected」が先 | red（cause の文が無い） |
| T4 | `tests/`、`FraktorSpec` | `all_for_one(3, RestartWindow::Unbounded)` の親の下に子 `a`（張本人。`receive` で「Expected」と panic、`pre_restart` は panic しない）と `b`（兄弟。通常のメッセージだけを処理済みで、`pre_restart` が「Don't wanna!」で panic）。`a` に失敗させる | `PreRestartException` はちょうど 1 件（`b` から）。cause の文は `format!("{}: exception in preRestart(class {}, None)", bのパス, type_name::<&str>())`。`b` の `post_restart` は 1 回、そのあと `b` は `Ping` に答える | red |
| T5 | `tests/`、`FraktorSpec`、公開の口だけ（運用担当の決め） | 親は `pre_start` で `context.actor_of(props, "kid")` を呼ぶ。`pre_restart` は `context.child("kid")` で子を取り、`context.unwatch(&kid)`、`context.stop(&kid)` のあとで「Don't wanna!」と panic する（原典の既定の本体 `Actor.scala:628-631` を 1 つの子について写した形） | `kid` の `post_stop` のあとで親の `post_restart`（`Recreation` で待つ。`FaultHandling.scala:114`）。`PreRestartException` は 1 件 | `PreRestartException` の所だけ red |
| T6 | `tests/`、`FraktorSpec` | 原典 `ActorLifeCycleSpec.scala:53` の `OneForOneStrategy(maxNrOfRetries = 3)(List(classOf[Exception]))` に当たる `one_for_one(3)` の下の子に `Kill` を送る。子の `pre_restart` が「Don't wanna!」で panic | cause の文は `format!("{}: exception in preRestart(class {}, class {})", 子のパス, type_name::<ActorKilledException>(), type_name::<Kill>())`。再起動は続き、次のメッセージに答える。**対照**：`default_strategy()` の下では `Kill` で止まり、`PreRestartException` は 0 件、`ActorKilledException` が 1 件、子は止まる（`actor/FaultHandling.scala:218-223`） | red（`Kill` の型が無い） |
| T7 | `tests/`、**明示の catcher の無い `ActorSystem::new`**（決定 1 の確かめ。event stream に `Error` を subscribe して読む） | `pre_restart` を上書きせず、子を持たず、`post_stop` が「Don't wanna!」で panic する子を、`receive` の失敗（`DieReply`）で再起動する（既定の `pre_restart` が `post_stop_with_context` を呼ぶ。`actor_trait.rs:76-79`） | `cause_name()` が `PreRestartException` の `Error` が 1 件、message `Don't wanna!`、cause の文は `format!("{}: exception in preRestart(class {}, class {})", 子のパス, type_name::<&str>(), type_name::<DieReply>())`。再起動は続き（`post_restart` が走る）、系は終わらない（`is_terminated()` が偽）。試作の木（`review-336-proto.patch` に足した使い捨てのテスト）で実測：`post_stop`、`post_restart` の順、`PreRestartException` 1 件、系は終わらない | red（巻き戻って系が終わる） |
| T8 | crate の中（`Failure` が `pub(crate)` なので `type_name::<Failure>()` を書けるユニットテスト。`stage4b_tests.rs` の並び）、catcher のある系 | escalation：p の decider が子 c の失敗で「Parent won't」と panic し、p が自分の親の判断で再起動する。p の `pre_restart` は `context.sender()` を記録してから「Don't wanna!」と panic する | p の `PreRestartException` の cause の文は `format!("{}: exception in preRestart(class {}, class {})", pのパス, type_name::<&str>(), type_name::<Failure>())`。`pre_restart` の `sender()` は c（原典 `:306`、`ActorCell.scala:615-618`） | red（`sender()` が p 自身、型が無い） |

**入れる順（運用担当の決め、2 段）**：

段 1（Sonnet の red。muse の本番より先）：

- 上の T2〜T8 を書く。T2〜T7 は `tests/` に置く。T8 は `Failure` が `pub(crate)` なので crate の中のユニットテスト
  （`stage4b_tests.rs` の並び）に置く。T8 は今ある型だけで書けるので、lib のテストの binary は壊れない
- red の形：T2〜T5・T7・T8 は今の main でコンパイルでき、実行で落ちる（T7 は巻き戻って系が終わる。ほかはイベントの形、cause の文、
  `sender()`）。T6 は公開の型 `Kill`・`ActorKilledException` を使うので、型が無いためのコンパイルの誤りで落ちる。それでよい
  （`tests/` の binary はファイルごとに分かれるので、T6 のファイルだけが落ちる。T6 は T2〜T5・T7 と別のファイルに置く）
- この段では、lib のテストの binary 全体を壊す付け替え（`executor_value_test.rs:1678`・`:1713` の 2 件）を入れない。
  `tests/actor_system_send_stage1.rs` の付け替えと `"Kill"` の 22 か所も入れない（段 2）

段 2（muse の本番のあと。Sonnet）：

- `executor_value_test.rs:1678` `a_panic_without_a_catcher_reaches_the_caller_and_the_next_call_terminates` と `:1713`
  `a_panic_in_pre_start_without_a_catcher_terminates_on_the_next_call`：期待は変えない。系を `ActorSystem::without_failure_catcher` で
  作る（原典の fatal の道。直した形の 2）。今の `system()`（`:1051`）は `ChannelBoundary` の `new` なので、直したあとは catcher を持つ
- `tests/actor_system_send_stage1.rs:70-79` `reentering_the_system_from_receive_panics_instead_of_hanging`：`without_failure_catcher` の系に
  付け替えて今の期待（`should_panic("already borrowed")`）を残す。既定の系では再入の panic が catcher に捕まり、アクターの失敗になる
  （試作で確かめた）。**原典と違う**：原典はアクターの中から `ActorSystem` を呼べる。直すのは
  [#392](https://github.com/fraktor-io/fraktor-rs/issues/392)
- `"Kill"` を送るテストの 22 か所（11 ファイル。`actor_life_cycle_spec.rs`、`supervisor_tree_spec.rs` ほか。`"Kill"` の 25 件の
  ヒットのうち 3 件は本番の `executor_value.rs`・`dead_letters_shared.rs`）を `Kill` を送る形にする。期待は変えない
- 段 1 の T2〜T8 が green になることを確かめる

段 2 の 3 件は、muse の本番だけを入れた時点では落ちる（1678・1713 は巻き戻らず、stage1 の再入は panic しない）。境界の port の試作で
実測した（直した形の 1 の比べ）。`"Kill"` の 22 か所は、本番で文字列の `"Kill"` が普通のメッセージになった時点で落ちる。そのため
muse の本番と段 2 は、同じ PR の続きのコミットにするか、本番の PR で 3 件と 22 か所を落ちる red として明示するかを運用担当が決める。

試作（読み手のもの。`review-336-proto.patch`）で、段 2 の付け替えと escalation の形とイベントの直しを当てた全体のテストは 1717 件が
通り、落ちたのは 0 件だった（150 本の test binary。もとの 1709 件と試作の 8 件）。境界の port の試作（案 B）でも、段 2 の 3 件の
付け替えを入れた形で 1709 件が通り、落ちたのは 0 件だった。

**muse への申し送り：直す関数と枝**（本番は muse が直す。行は main e683bd2）：

1. `RunOutcome`（`supervision/run_outcome.rs:28-36`）：`Failed { message, cause_type: &'static str }`。`FailureCatcher` の doc
   （`failure_catcher.rs:21-31`）に、`cause_type` は投げた値の型の名前だと書く
2. `UnwindCatcher::run`（`adaptor/unwind_catcher.rs:42-49`）：`panic_message` と同じ downcast で `cause_type` を決める（上の表）
3. `RunOutcome::Failed` を照らす所を直す：`executor_value.rs` の 10 か所、`weak_actor_system.rs:157`（doc）、
   `fraktor-testkit/src/test_actor_ref/test_actor_ref_value.rs:413`（`Failed { message, .. }`）
4. `Failure`・`RestartCause`（`dispatch/system_message.rs:32-60`）に `cause_type` を足す。`Failure` を作る 5 か所（`:2192` 開始の失敗、
   `:2360` 子の終了のフック、`:3049` Kill、`:3087` receive、`:3578` decider の panic）で埋める。`run_child_terminated_hook`（`:2380`）と
   `decide_catching`（`:3873-3891`）の戻り値と `Decision::DeciderPanicked`（`:308`）も型の名前を運ぶ
5. `ActorCell`（`actor_cell.rs:40-52`）に失敗したメッセージの型の欄（`Option<&'static str>`）を足す。`failed_sender`（`:273-280`）と
   並べ、同じ時に書き、同じ時に消す。書く：`invoke` の Kill（`executor_value.rs:3048`。`type_name::<Kill>()`）と receive の失敗
   （`:3080`。`:3073` の `cell.receive` が `message` を受け取る前に `payload_type_name` を取っておく）と `handle_failed` の頭（上の 8）。
   消す：`:3008` と `:4037`（main 4e56e0a では `:3068-3069` と `:4134-4135`。#311 で 11.13.22 の直した形の 4 に置き換わる）
6. `fault_recreate` の `:3994-3996`：`publish_child_failure(&target, RUNTIME_CAUSE, &message)` をやめ、上の表の `Error` を
   `Error::with_cause_and_message`（`Logging/error.rs:122`）で作って出す。cause の名前の定数は `:71-91` の並びに足す。出す道は
   `publish_child_failure`（`:4099-4108`）と分け合う。この枝には、上書きした `pre_restart` の panic のほか、既定の `pre_restart` が呼ぶ
   `post_stop` の panic も来る。分けない（原典も `aroundPreRestart` の中の例外をすべて `PreRestartException` にする）
7. `Kill`・`ActorKilledException` の型を足し、`KILL`（`:88`）との比べ（`:1150`・`:1303`・`:3045`、`dead_letters_shared.rs:114`）を
   `message.is::<Kill>()` に替える。`ACTOR_KILLED_MESSAGE`（`:83`。`ActorKilledException` の文 `Kill`）は比べには使っておらず、文は
   そのまま残す。#335 の直し（11.13.21 の `deliver`・`deliver_selection` の
   `/user` 宛の `Kill`）も同じ型で照らす
8. 境界の port（直した形の 1）：`ShardBoundary`（`kernel/executor/shard_boundary.rs:33-78`）に既定つきの
   `failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>>` を足し（doc に「std の境界は `UnwindCatcher` を返す。返さない境界の系は
   catcher を渡さない限り捕まえない」と書く）、`ChannelBoundary`（`adaptor/channel_boundary.rs:79-117`）で `Some(Arc::new(UnwindCatcher))`
   を返す。`ActorSystem::with_setup`（`actor_system_value.rs:115-136`）は、`Executor::new` に境界を渡す前に `boundary.failure_catcher()` を
   読み、`Some` なら `set_failure_catcher` で入れる。`ActorSystem::without_failure_catcher`（test-support）と
   `Executor::clear_failure_catcher`（test-support）を足す。直したあとは `cargo check -p fraktor-actor --no-default-features`（CI は
   `--target thumbv7em-none-eabihf` も。`.github/workflows/ci.yml:100`）と `tools/syn-check` を流す（試作ではどちらも通った）
9. doc の文を直す：`actor_system_value.rs:153-158`（「A system created with `new` has no catcher」）、`executor_value.rs:3866-3872`
   （`decide_catching` の「A system without a catcher keeps the existing contract」）、`:3286-3299`（`mark_fatal`・`lend`。catcher の無い系は
   catcher を返さない境界（`no_std` の境界、上書きしない自前の境界）・`panic = "abort"`・`without_failure_catcher` だけだと書く）
10. 変えない所：`fault_recreate` の catcher の無い枝（`:3987-3990`。no_std と `without_failure_catcher` で通る）、`:4000-4008`

**公開 API の変更**：

| 変更 | 種類 |
|:---|:---|
| `RunOutcome::Failed` に `cause_type: &'static str` を足す | **破れる**（`FailureCatcher` を外で実装する人、`Failed { message }` で照らす人） |
| `Kill`、`ActorKilledException` を足す | 追加 |
| 文字列の `"Kill"` が `Kill` でなくなる | **振る舞いが変わる**（`Kill` を送る） |
| `ShardBoundary` に既定つきの `failure_catcher()` を足し、`ChannelBoundary` が `UnwindCatcher` を返す。`ActorSystem::new` などは境界の catcher を入れる | 追加（trait のメソッドは既定つきで、実装する人には破れない）。**振る舞いが変わる**（`ChannelBoundary` の上の系では、panic は呼び手に届かず監督に渡る） |
| `ActorSystem::without_failure_catcher`（test-support） | 追加（test-support だけ） |
| `pre_restart` の panic の `Error` が `PreRestartException` になり、cause の文が付く | 振る舞いが変わる |

PR の本文に入れる文：

```text
破れる変更：
- `RunOutcome::Failed` に `cause_type: &'static str`（panic で投げた値の Rust の型の名前）を足した。`FailureCatcher` を外で実装している場合は `RunOutcome::Failed { message, cause_type }` を返すように直す。`RunOutcome::Failed { message }` で照らしている所は `{ message, .. }` にする。
- `Kill` を公開の型にした。文字列の `"Kill"` は普通のメッセージになったので、アクターを殺すには `Kill` を送る。
- `ShardBoundary` に `failure_catcher()`（既定 `None`）を足し、std の `ChannelBoundary` は `UnwindCatcher` を返す。`ActorSystem::new`（`with_setup`、`with_extensions`、`with_dead_letter_trampoline` も）は境界の catcher を入れるので、`ChannelBoundary` の上ではアクターの panic は呼び手まで巻き戻らず、監督に渡る（原典どおり）。自前の境界で捕まえるには `failure_catcher()` で catcher を返す。catcher の無い系は test-support の `ActorSystem::without_failure_catcher` で作る（公開の設定は #393）。
```

#### 11.13.21 #335：ガーディアン自身の失敗と `/user` の停止を原典どおりにする（2026-11-29、2 回目の直しは同日）

[#335](https://github.com/fraktor-io/fraktor-rs/issues/335) では、ガーディアンをセルのないハンドルのままにし、`/user` の失敗からトップレベルの子を通常の停止処理で止める案を採った。
最後の子が止まってから系を終える。この設計で残した差のうち、終了結果、枝の停止順、生成拒否の型、`Kill` の抑制は後続の変更で解消した。

##### 現行 main の挙動

実装とリポジトリ内の試験への行リンクは、2026-12-03 の公開 main `74ebe2fcd` を指す。
[Pekko との差異表](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L91-L94)

- `ActorSystem::when_terminated()` と `terminate()` は、同じ**終了結果**を参照する `TerminationFuture` を返す。
  通常終了と `/user`・`/system` 自身の失敗や停止では、root を指す `Terminated` で完了する。
  この `Terminated` の `existence_confirmed` と `address_terminated` はともに真である。
  通常の終了処理では、系の終了コールバックの実行後に Future が完了する。
  root 自身が失敗したあと（root 宛ての `Kill` など）は、Pekko と同じく、Future は完了せず、終了コールバックも走らない。
  失敗が `causeOfTermination` を失敗で終わらせ、そのあとに来る root の終わりを bubble walker が無視するためである
  （`ActorRefProvider.scala:462`、`:483-491`）。この動作は `system_termination.qnt` が表す。
  [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688) より前は、ここにリンクした版も含めて、Future が失敗で完了していた。
  [#408](https://github.com/fraktor-io/fraktor-rs/issues/408) [公開 API](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L820-L867)
  [終了結果の組み立て](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6524-L6537)
  [終了コールバックと完了処理](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7791-L7810)
  [成功・失敗と再呼び出しの試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/when_terminated_test.rs#L94-L261)
- **枝の停止順**は、通常終了と `/user` の失敗・停止では `/user` → `/system` → root になる。枝を止めるたびに `Terminated` を通知する。
  `/user` の停止開始前に root または `/system` が失敗・停止したときは、`/system` → `/user` → root の順になる。
  `/user` の停止が始まっていれば、後続のガーディアン失敗があっても進行中の順を保つ。
  通常終了では、登録済みの `TerminationHook` の完了を待ってから `/system` の枝を止める。
  root または `/system` 自身の失敗・停止で `/system` が停止扱いになると、フックの登録を破棄して応答待ちを打ち切る。
  [#409](https://github.com/fraktor-io/fraktor-rs/issues/409) [枝の停止と進捗判定](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2975-L3064)
  [終了フックと各枝の完了](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3353-L3410)
  [終了時の枝の駆動](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6232-L6313)
  [post_stop と Terminated の順序の試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L638-L735)

  Pekko の root 起点の停止では、root が子の名前順で `/system`、`/user` に停止を要求し、両方の完了を待つ。
  fraktor の試験が観測する枝の完了・通知順は、Pekko での停止要求の発行順に対応する。
  [Pekko の停止要求](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L180-L212)
  [Pekko の子の名前順](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala#L79-L122)
- 停止中の `/user` は**子の生成を拒否する**。`ActorSystem::try_actor_of`、`WeakActorSystem::try_spawn_child`、TestActor の生成は
  `ActorCreationError::IllegalState(IllegalStateException::terminating())` を返す。文面は
  `cannot create children while terminating or terminated`。名前と設定の誤りはそれぞれ `InvalidName` と `Configuration` で判別できる。
  T6 は `/user` の最初の `Kill` を処理したあと、系が終了する前に通常のトップレベル生成を試す。
  [#410](https://github.com/fraktor-io/fraktor-rs/issues/410) [エラー型](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/actor_creation_error.rs#L35-L43)
  [トップレベル生成](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3439-L3453)
  [weak の子生成](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4033-L4056)
  [TestActor の生成](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4102-L4124)
  [T6](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L294-L319)
- 停止扱いのガーディアンに届いた **`Kill` は `DeadLetter` になる**。イベントは元の送信者と宛先を保持する。
  T11 では、`/user` への 2 通目の `Kill` で `DeadLetter` が 1 件発行され、`Error` は最初の失敗の 2 件にとどまる。
  `PoisonPill` は #403 で公開型になった。`PoisonPill` と `Terminated` は、未達時に dead letters の参照を宛先とする
  `SuppressedDeadLetter` になる。
  [#411](https://github.com/fraktor-io/fraktor-rs/issues/411) [停止中の配送分岐](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3178-L3211)
  [抑制型の初期登録](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/dead_letters_shared.rs#L62-L79)
  [未達メッセージの分類](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/dead_letters_shared.rs#L132-L166)
  [T11](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L345-L458)

#219 の差は PR #581 で解消した。監視側が `Terminated` を `ActorContext::unhandled` に渡すと `DeathPactException` で失敗し、
既定の `/user` の戦略は `FailureKind::DeathPact` に `Stop` を返す。トップレベルの監視側を使う R7 がこの経路を通る。
[PR #581](https://github.com/fraktor-io/fraktor-rs/pull/581) [差異表の #219](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L29)
[トップレベル監視側の試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/death_pact_spec.rs#L510-L535)

`ActorSystem::with_setup` は `GuardianSupervisorStrategy` を読み、系ごとに戦略を作る。`inline_decide` は停止中の `/user` の下の失敗を
判断せずに戻る。稼働中に `Directive::Escalate` を選んだ場合は子の元の失敗で、decider 自身が panic した場合はその panic で
`/user` を失敗させる。#271 は通常の終了で各枝の `post_stop` を駆動する経路を追加した。#396 の子終了フックと #397 の `Identify`
への応答も実装済みである。
[戦略の初期化](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L155-L163)
[失敗の判断](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6857-L6926)
[通常の終了処理](issue-271-terminate-hooks.ja.md)
[監督と Identify の差異表](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L81-L85)

##### #417 の試験が確かめた範囲

は `640bd1f73` 上のローカルコミット `55770b63b` で、`guardian_failure_test` 35 件と
`guardian_supervisor_strategy_test` 10 件の合格を記録した。停止中の子生成を追加した `6bb062602` は、この候補に適用した
3 パッチのうちの 1 つである。45 件はこの固定版の 2 スイートの結果である。 [#417](https://github.com/fraktor-io/fraktor-rs/issues/417)

| #417 の項目 | 試験で観測したこと |
|:---|:---|
| M1 | main の試験が `/user` の `ActorRef` に直接 `Kill` を送り、子の停止と終了フックの `sender` を確かめる。直接配送の分岐を外した負対照では子が停止しなかった。 [直接送信の試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/user_guardian_child_terminated_spec.rs#L961-L976) |
| M2 | 固定版では `/user` に `PoisonPill`、root に `Kill`、`/system` に `Kill` の順に届ける。root の失敗の `Error` 1 件で終わる。root の分岐で `/system` を停止扱いにする処理を外した負対照では、`/system` の `Error` がさらに 2 件出た。 |
| M3・M4 | `/user` が子の終了を待つ間に、`/user` を指定した weak の子生成と、既定親・自動名の TestActor 生成が `IllegalState` を返した。各チェックを外した負対照では生成に成功した。名前を指定した M4 では後段のチェックでも拒否できるため、対象の分岐を自動名で確かめた。 |
| M5 | 有限の再起動窓を使うと、weak と TestActor の両方の生成で時計がなければ panic し、時計を設定すると生成できた。負対照では両方の時計検査を同時に外した。各検査を単独で外す試験は未実施。 |
| M14 | 固定版は、停止扱いの root に送った 2 通目の `Kill` の `DeadLetter` を別の系から購読し、1 件の送信者と宛先を確認した。root 宛ての dead-letter 配送を外した負対照では 0 件だった。停止中の `/system` の既存試験で購読しているのは `StopChild` の `DeadLetter` である。`/system` への 2 通目の `Kill` で確かめるのは `Error` の件数までで、その `DeadLetter` の件数と宛先は未検証。 [StopChild の試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/system_termination_test.rs#L955-L984) [/system への 2 通目の Kill](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L499-L516) |

M6 はの別試験 `is_terminated_finishes_shutdown_after_last_child_stops_in_direct_receive` で確かめた。
CallingThread の `TestActorRef::receive` が `run_task` の外で保留中の `Terminate` を処理し、最後の子の停止で系の終了を予約する。
基点 `6acfe38ea` 上の正常版 `50eb51e9b` と負対照 `c9fcf7306` の両方で、直接受信の後に子の `post_stop` が 1 回記録され、
`TerminationFuture::is_completed()` は偽だった。次の `ActorSystem::is_terminated()` は正常版で真を返して試験が通った。
`with_guard` の終了予約処理だけを外した負対照は、その照会が偽を返して失敗した。
[直接受信でのシステムメッセージ処理](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4265-L4278)
[最後の子の停止による予約](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2975-L2995)
[終了照会と貸し出し](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L869-L872)
[貸し出し前の予約処理](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7755-L7784)

M6 で実行したのは `lend` 経由である。`try_lend` もロックを取得できれば同じ `with_guard` を呼ぶが、この入力で予約を消費する
最初の貸し出しを `try_lend` にした試験は未実施。既存のネストした `run_task` の試験は最外の `run_task` の終了を観測する。
現行 main `74ebe2fcd` については、実装と試験コードを照合した。
ロック競合時の貸し出しや、並行する配送・監督判断・watch 通知と終了フックが重なったときの順序は、これらの試験では未検証である。
[ネストした run_task の試験](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value_test.rs#L8434-L8484)

#417 の実装整理には二つの課題が残る。`user_guardian_down` は受信と外向きの watch を閉じ、`user_guardian_stopping` は子の停止処理の
開始を記録する。root が先に `/system` 配下の終了を待つ間は前者だけが立つ。`apply_directive` の all-for-one は、`/user` の戦略では
トップレベル全体を、もう一方の分岐では親の表に載る子を対象にする。両分岐の整理には、兄弟の範囲、子ごとの再起動履歴の参照先、
最初に許可が下りなかった子で検査を打ち切る順序を保つ必要がある。
トップレベルの失敗を `/user` 自身の番で判断することは #488 が扱う。
[watch の閉鎖](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L1756-L1768)
[停止の開始と二重実行の防止](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2951-L3004)
[all-for-one の二つの分岐](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7032-L7126)
[#488](https://github.com/fraktor-io/fraktor-rs/issues/488)

##### #335 の設計記録

以下は #335 を設計・試作した時点の記録である。実装前の観測、当時残した差、試験の期待値には、その時点の fraktor の挙動を記す。

一時的なずれは、ほかの移植より先に戻す
（オーナー決定、2026-11-28）。原典の行は Apache Pekko v2.0.0 のもの、fraktor の行は main（379a2df）のものである。1 回目
（ba127f2・fdfbbd7）は 87910e2 の行で書いたが、#385（FSM のタイマーの直し）で `executor_value.rs` の行がずれた（:1100 の
あたりまでは +12、そこから先は +41）ので、2 回目で引き直した。節の番号 11.13.20 は #336 の設計が使っているので、この節は
11.13.21 にした。2 回目の直しは、別の会話の Opus による敵対的な読み（coordinator の memo `review-335-design.md`）を受けた
もので、採否は下の「読みの採否」にまとめた。

**原典の振る舞い**：

1. **`/user` の作り方と戦略**：`/user` はセルとインスタンスを持つアクターで、root guardian の子である（`ActorRefProvider.scala:565-591`
   の `lazy val guardian`、`:588` の `initChild`）。`Props` は `Props(classOf[LocalActorRefProvider.Guardian], guardianStrategy)`（`:580`）。
   `guardianStrategy`（`:534`）は `guardianSupervisorStrategyConfigurator`（`:517-520`）の `create()` で、`/user` を作るときに
   1 回作る。configurator のクラスは config の `pekko.actor.guardian-supervisor-strategy`（`ActorSystem.scala:423`、既定は
   `reference.conf:123` の `DefaultSupervisorStrategy`。`:120-122` はその注釈）から作る。組み込みは `DefaultSupervisorStrategy`
   （`SupervisorStrategy.defaultStrategy`）と `StoppingSupervisorStrategy`（`SupervisorStrategy.stoppingStrategy`）の 2 つ
   （`actor/FaultHandling.scala:94-104`）。`Guardian` の `receive` は `Terminated(_)` で自分を止め、`StopChild(child)` で子を
   止めるだけで（`ActorRefProvider.scala:322-333`）、ほかのメッセージは unhandled になる。`preRestart` は子を止めない（`:331-332`）
2. **トップレベルのアクター（`/user` の子）の失敗**：子の `handleInvokeFailure` が `/user` に `Failed` を送り
   （`dungeon/FaultHandling.scala:215-234`）、`/user` の `handleFailure`（`:305-325`）が `guardianStrategy.handleFailure` を回す
   （`actor/FaultHandling.scala:365-389`）。`Restart` と `Stop` は `logFailure` で `Error` を 1 件出し（source は子のパス、
   `:404-422`）、`Escalate` は何も出さずに（`:385-387`、`:415`）偽を返し、`/user` が子の原因をそのまま投げ直して失敗する
   （`dungeon/FaultHandling.scala:314`）。回数は子ごとに 1 つの帳簿（`/user` の `ChildRestartStats`）で数える。all-for-one は
   `/user` の子のすべて（名前の順。`dungeon/ChildrenContainer.scala`）を兄弟とし、全員の許しが通れば全員を再起動し、1 人でも
   断られれば全員を止める（`actor/FaultHandling.scala:561-565`）
3. **`/user` 自身の失敗**：`/user` の失敗（`Kill` なら `ActorCell.scala:594` の `throw ActorKilledException("Kill")`、Escalate なら
   上の 2）は、`Failed` で root guardian に届く。root guardian の戦略は `rootGuardianStrategy`（`ActorRefProvider.scala:525-529`）で、
   decider がまず `log.error(ex, "guardian failed, shutting down system")` を出し（source は `LocalActorRefProvider`。
   `Logging.scala:362` の `simpleName`、`ActorRefProvider.scala:411-412`）、`Stop` を返す。続けて `logFailure` が
   `Error(ex, "<system>/user", …, ex.getMessage)` を出し（`actor/FaultHandling.scala:381-383`、`:416-418`）、`/user` を止める
4. **`/user` 宛の `PoisonPill`**：`self.stop()`（`ActorCell.scala:595`）で、`/user` がイベントを出さずに止まる。`terminate()` も
   `finalTerminate` の `guardian.stop()`（`ActorSystem.scala:1143-1148`）で、同じ道を通る
5. **`/user` が止まると系が終わる**：`/user` の `terminate`（`dungeon/FaultHandling.scala:180-212`）が子のすべてを止め（`:188`）、
   子がそろって止まってから `finishTerminate`（`:247-276`）で `postStop` を回し、親と watcher に知らせる。トップレベルの
   アクターは普通の停止の道を通るので、`postStop` は深い方から走る。`init`（`ActorRefProvider.scala:620-627`）が「`/system` が
   `/user` を watch し、root が `/system` を watch する」鎖を作るので、`/system` が `Terminated(guardian)` を受けて終了のフックを
   回して止まり（`:346-352`、`:373-377`）、root の `Guardian` が `Terminated(systemGuardian)` で止まり（`:327`）、root の親の
   bubble walker が `DeathWatchNotification` で `stop()` して（`:483-493`、`:464-468`）`terminationPromise`（`:428-430`）を満たす。
   `whenTerminated` は、登録した終了のコールバックを回してから満たされる（`ActorSystem.scala:1031-1033`）
6. **止まる途中の `/user`**：`/user` のメールボックスは、失敗の `handleInvokeFailure`（`dungeon/FaultHandling.scala:218`）と
   `terminate` の `suspendNonRecursive`（`:203`）で suspend されている。そのため `calculateState` は `SuspendedState` になり
   （`ActorCell.scala:501-504`）、トップレベルから届く `Failed`（`StashWhenFailed`、`SystemMessage.scala:274-277`）は取り置かれて
   （`ActorCell.scala:515-519`、`:529`）判断されず、`/user` が閉じるときに捨てられる。`logFailure` の `Error` も、再起動も、
   2 回目の `guardian failed, shutting down system` も起きない。2 回目の `Kill` などの普通のメッセージも、suspend された `/user`
   は処理せず、閉じるときに dead letters へ渡す（`Mailbox.scala:354-369` の `cleanUp`）。失敗したトップレベルは suspend の
   まま、`/user` の止めの `Terminate` で止まる（system message は suspend されていても処理される）
7. **root と `/system` 宛の `Kill`・`PoisonPill`**：root の失敗は bubble walker が受け、`log.error(ex, "guardian {} failed, shutting
   down!", child)` を出して root を止める（`ActorRefProvider.scala:485-488`。`{}` は `ActorRef.toString` で、root の uid は未定義
   なので `Actor[pekko://<name>/]`。`ActorRef.scala:186-188`）。`causeOfTermination` が失敗で終わる（`:487`）ので、
   `whenTerminated` は完了しない（`:462`、`:483`）。`/system` の失敗は
   root の戦略が止め（上の 3 と同じ 2 件。2 件目の source は `/system`）、root が `Terminated(systemGuardian)` で止まり、その子の
   `/user` も止まる。root と `/system` 宛の `PoisonPill` は、イベントを出さずに止まる（`ActorCell.scala:595`）。どれも、すべての
   アクターが止まる（`ActorSystemSpec` に、このケースは無い）。root と `/system` は `/user` が止まる途中も suspend されていない
8. **止まる途中の `/user` の下の生成**：`cannot create children while terminating or terminated` の `IllegalStateException`
   （`dungeon/Children.scala:313-314`）

原典の出力（コードを追ったもの。原典のテストは走らせていない）：

| 筋書き | 出るイベント（順に） | そのあと |
|:---|:---|:---|
| `/user` に `Kill`（`ActorSystemSpec.scala:331-337`） | 1. `Error`、cause `ActorKilledException("Kill")`、source `LocalActorRefProvider`、message `guardian failed, shutting down system`。2. `Error`、cause 同じ、source `pekko://Stop/user`、message `Kill` | 系が終わる。`EventFilter[ActorKilledException]()` は件数を見ない（`occurrences` の既定は `Int.MaxValue`、`TestEventListener.scala:199`。0 件でも通る、`:107-110`） |
| `guardian-supervisor-strategy = StoppingSupervisorStrategy` で、トップレベルの `a` が `"die"` で `Exception("hello")` を投げる（`:353-374`） | `Error`、cause `Exception("hello")`、source `a` のパス、message `hello` が 1 件（`occurrences = 1`） | probe が `Terminated(a)(existenceConfirmed = true, addressTerminated = false)` を受ける。系は終わらない |
| Escalate する `guardian-supervisor-strategy`（`ActorSystemSpec$Strategy`、`:74-78`）で、`a` が `Exception("hello")` を投げる（`:376-392`） | `/user` では何も出ない。1. `Error`、cause `hello`、source `LocalActorRefProvider`、message `guardian failed, shutting down system`。2. `Error`、cause `hello`、source `pekko://Stop/user`、message `hello`。`EventFilter[Exception]("hello")` は件数を見ず、`cause.getMessage` でも当たるので 2 件とも消す | 系が終わる。`a` の `postStop` が走る |

**設計時の `ActorSystemSpec`（`actor-tests/.../ActorSystemSpec.scala`）の 20 件**：

| ケース（行） | ガーディアンの失敗・停止に頼るか |
|:---|:---|
| 「shut down when /user fails」（`:331-337`）、「allow configuration of guardian supervisor strategy」（`:353-374`）、「shut down when /user escalates」（`:376-392`） | 頼る。#335 で移せる（下のテストの申し送りの T1〜T3） |
| 「return isTerminated status correctly」（`:253-264`） | 終わりの鎖（上の 5）の `Terminated(rootGuardian)` に頼る。fraktor には `whenTerminated` の値が無く、`terminate()` は鎖を通らない（`stop_all`）。#335 では移せない。`terminate()` の形は #271（終了のフック）と段 6 の T6（§4.3） |
| 「reliable deny creation of actors while shutting down」（`:303-329`） | `terminate()` が時間をかけて `/user` を止める間の生成の拒否に頼る。#335 で `/user` の停止中の拒否は入るが、`terminate()` は `stop_all` のままなので、この筋は起きない。#271・T6 |
| 「run termination callbacks in order」（`:215-235`）、「awaitTermination after termination callbacks」（`:237-251`）、「throw RejectedExecutionException when shutdown」（`:266-273`）、「…or run termination callback when shutting down」（`:275-289`）、「close method terminates ActorSystem」（`:339-343`） | 頼らない（`registerOnTermination` と `close` に頼る。#335 の外） |
| 「not allow top-level actor creation with custom guardian」（`:394-411`） | 頼らない（`guardianProps` の差し替えに頼る。#335 の外） |
| 「Scala's Using automatically terminates ActorSystem」（`:345-351`） | 頼らない。移植済み（台帳の carried） |
| ほかの 9 件（名前の検査 3、dead letters の記録 2、`reliably create waves of actors`、`find actors that just have been created`、`not include username in toString`） | 頼らない |

現行の台帳でも、`actor-tests:ActorSystemSpec` は `status: unported`、`triage.kind: pending`、`cases.total: 20`、
`ported: 1`、`passing: 1` である。計上済みは carried の「Scala's Using …」だけで、T1〜T3 に対応する実装済みの試験は
`tests_not_counted` の `deferred` に載っている。
[ActorSystemSpec の台帳行](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/ledger/nodes.yaml#L1144-L1197)

**#335 実装前の fraktor**（main 379a2df。行は `executor_value.rs`）：

- ガーディアンはセルを持たないハンドルである（`:474-482`）。トップレベルの名前は `user_children`（`:411`）に置く
- トップレベルの生成は `spawn_at(head_props, path, None, SupervisorStrategy::default_strategy(), false)`（`try_spawn_user`、
  `:1606`。テストの口は `try_spawn_test_actor` の `:1955`）。親のセルが無いので、トップレベルの失敗は `handle_invoke_failure`
  （`:3583-3592`）から `inline_decide(cell, failure, None)` に進み、`spawn_strategy` にセルの戦略（いつも `default_strategy`）を
  入れて判断する（`:3638-3644`）。`guardian-supervisor-strategy` に当たる設定は無い
- `inline_decide` の decider の panic（`:3651-3656`）は、もう 1 回 publish して、インスタンスのある子に
  `Resume { caused_by_failure: true }` を送るだけで、系は終わらない。この枝は function ref の親（testkit の `child_actor_of`）と
  ガーディアンで分け合っている
- `/user`（と root、`/system`）宛のメッセージは、`Kill` と `PoisonPill` も含めて unhandled になる（`deliver_selection` の
  `:3433-3437`、`deliver` の `:3532-3539`）
- `WeakActorSystem::spawn_child(&user_guardian, …)` で `/user` を親として渡した子は、親のセルが無いので `inline_decide(…,
  Some(user_guardian))` に進む。`decision_inputs`（`:3676-3684`）の `governing` は `/user` の親の表（`ParentEntry`）の戦略だが、
  その表は最初の子を作るときに、その子に渡した戦略で作られる（`reserve_name` の `:1725-1727`、`spawn_named_child_with_strategy` の
  `:1788-1793`）。回数は、この子では親の表の `ChildRecord`（`request_permission_for` の `:3853-3866`）、`try_spawn_user` の子では
  `ActorEntry` の `restart_history`（`:3867-3874`）で数える
- 系の終わりは `stop_all`（`:3282`）だけで、`post_stop` を走らせずにセルを捨てる（`ActorSystem::terminate`、
  `actor_system_value.rs:610-614`。**原典と違う。直すのは #271**、原典の行は `ActorRefProvider.scala:346-377`）

実測（87910e2 と、2 回目は main 379a2df の使い捨ての worktree に、`actor_system_value_test.rs` から読む観測用のテストを置いて
流し、worktree ごと消した。系は `with_failure_catcher(…, UnwindCatcher)`、トップレベルの `a` とその子 `b` が `post_stop` を記録する）：

| 筋書き | 出たイベント | そのあと |
|:---|:---|:---|
| `actor_selection(/user)` に `"Kill"` | `Warning`、source `pekko://Stop/user`、`unhandled message from pekko://Stop/deadLetters: "Kill"` | `is_terminated() == false`（2 回目の `run_until_idle` のあとも）。`post_stop` は 0 回 |
| `/user` に `"PoisonPill"`、`/` と `/system` に `"Kill"` | どれも unhandled の `Warning` が 1 件 | 系は終わらない |
| `a` が `"die"` で panic（既定の戦略） | `Error`、`RuntimeException`、source `a`、`hello` | `a` は再起動する（`a:post_stop`、`b:post_stop` のあとで `a:after` を処理） |

**試作で比べたもの（1 回目）**（87910e2 の使い捨ての worktree。repo には入れず、worktree ごと消した）。どの案にも、上の観測用の
テストと、`cargo test -p fraktor-actor -p fraktor-testkit --no-fail-fast` を当てた：

| 案 | 中身 | 原典の 3 件 | トップレベルの `post_stop` | 終わる所 | 全体のテスト |
|:---|:---|:---|:---|:---|:---|
| 1. ハンドルのまま、すぐ終える | ガーディアンの失敗で、`stop_all` の予約だけをする | 3 件とも通る | 走らない（`log == []`） | `run_task` の終わり | 1716 通る、0 落ちる |
| 2. ハンドルのまま、順に止めてから終える（**採った**） | ガーディアンの失敗で、トップレベルのすべてに `Executor::stop` を送り、最後のトップレベルが止まった実行の後で `stop_all` | 3 件とも通る | 深い方から走る（`b:post_stop`、`a:post_stop`） | 同じ | 1718 通る、0 落ちる（観測用のテスト 9 本を含む） |
| 3. `/user` をセルを持つアクターにする | トップレベルの親を `/user` のセルにする | 作っていない（時間を区切った） | — | — | 測った所：トップレベルの子の判断が #350 の規則 1 の側に移る（`handle_failed` の `parent_not_top` を真にした写しで 2 本落ちた：`stage4b_tests` の `an_all_for_one_restart_restarts_a_sibling_that_has_not_started` と `an_actor_whose_post_restart_fails_stops_before_deciding_a_kept_failed`） |

- 案 1 は、原典の 3 件は通すが、`/user` の停止が普通の停止の道を通るという原典の形（上の 5）を写さない
- 案 3 は、トップレベルのアクターに親のセルができるので、#350 の規則 3（判断する親がトップレベルのときの形。オーナー決定、
  2026-11-28）が当たる親が無くなり、規則 1 に移る。これは #350 の決定を変えることになるので採らない
- 終わる所：`stop_all` は `run_task`（`:2992-3005`）の終わりで、`in_run` を下ろしたあと（`:3003`）に回した。トップレベルの
  decider の panic は、失敗したアクター自身の実行の中（セルがメールボックスの外にある）で起きるので、その場で `stop_all` を
  呼ばない

**試作で比べたもの（2 回目）**（main 379a2df の使い捨ての worktree。案 2 に下の「テストの前に決めること」の形を足した。
worktree ごと消した）：

| 比べたもの | 結果 | 採ったもの |
|:---|:---|:---|
| 止まる途中に届くトップレベルの失敗。筋：トップレベル `t` が `context.try_spawn_test_actor(None, …)` で開始に失敗するトップレベル `x` を作ってから panic し、`/user` の戦略の decider も panic する（`x` の列は `Create`、`Terminate`） | 取り置く形：`x` のイベントは出ず、`x` は止まり、系が終わる。イベントは 3 件（`t` のパスの `hello`、`guardian failed…`、`/user` の `hello`）。判断する形（1 回目の設計のまま）：さらに `x` の `ActorInitializationException`「start failure」と、2 回目の `guardian failed…` と `/user` の `hello` の 3 件が出る | 取り置く形（原典の 6） |
| 止まる途中の `/user` に 2 回目の `Kill`（`run_one` で 1 件ずつ届けた） | dead letters に渡す形：`Error` は 2 件のまま。系は、`b`、`a` の `post_stop` のあとで終わる | dead letters に渡す形（原典の 6） |
| all-for-one の `/user` の戦略（`all_for_one(1, Unbounded)`）。トップレベル `a`、`c` と、`spawn_child(&user_guardian, …)` で名前なしに作った `e` | 1 回目の `a` の失敗で 3 人とも再起動した（`a`、`c`、`e` の `pre_restart`・`post_restart`）。2 回目に `e` が失敗すると、帳簿が 1 つずつなので、`a` の許しで断られ、3 人とも止まった | 子ごとに 1 つの帳簿（下の決め 3） |
| 時間の窓のある `/user` の戦略で、clock を入れずにトップレベルを作る | 作るときに `a finite restart window needs a monotonic clock` で panic した（系を作るときではない） | 作るときに確かめる（下の決め 4） |
| `/` に `Kill`、`/` と `/system` に `PoisonPill`、`/system` に `Kill` | `/` の `Kill`：`Error` 1 件、`guardian Actor[pekko://Stop/] failed, shutting down!`、source `LocalActorRefProvider`。`PoisonPill` は `Error` 0 件。`/system` の `Kill` は 2 件（2 件目の source `pekko://Stop/system`）。どれも `a:post_stop` のあとで系が終わる | この形 |
| 止まる途中に `try_actor_of`（`run_one` で `Kill` だけを届け、子のいるトップレベルが止まりきる前） | `Err`、`cannot create children while terminating or terminated`。そのとき `is_terminated()` は偽 | この形 |
| 全体のテスト（`cargo test -p fraktor-actor -p fraktor-testkit --features fraktor-actor/test-support --no-fail-fast`） | 1764 通る、0 落ちる（ignored 2。観測用のテスト 5 本を含む） | — |

**テストの前に決めること 7 つ**（読みの最後の節。どれも原典の行で決め、1〜4 と 6 は上の 2 回目の試作で確かめた）：

1. **止まる途中に来た 2 回目の失敗でイベントを出すか**：出さない。印をガーディアンごとに持ち、倒れた（suspend された）
   ガーディアン宛のメッセージ（2 回目の `Kill`・`PoisonPill` を含む）は、失敗にも停止にもせず、dead letters に渡す
   （`route_undeliverable`、`:784-790`。原典の 6、`Mailbox.scala:354-369`）。どのガーディアンが倒れたかは、原典の suspend を
   追って決める：
   - 原典で、ガーディアンのメールボックスが suspend されるのは、自分の失敗（`dungeon/FaultHandling.scala:218`）と、自分の
     `terminate`（`:203`）のときである
   - root が倒れる（root 宛の `Kill`・`PoisonPill`）と、root の `terminate` が子を止める（`:188`）ので、`/user` と `/system` も
     倒れる。3 つとも倒れた印を立てる
   - `/system` が倒れる（`/system` 宛の `Kill`・`PoisonPill`）と、`/system` が倒れる。原典の `/user` は、root が
     `Terminated(systemGuardian)` で止まってから止まる（上の 7）が、fraktor はここで `/user` も止める（下の「原典と違うまま残る
     もの」の止まる順）ので、`/user` の印も立てる
   - `/user` が倒れる（`/user` の失敗、`/user` 宛の `PoisonPill`）と、`/user` だけの印を立てる。原典の root と `/system` は、
     `/user` が止まりきるまで suspend されない（`/system` が止まり始めるのは `Terminated(guardian)` を受けてから、上の 5）。そのため、
     `/user` が止まる途中の root 宛の `Kill` は、原典どおり bubble walker の 1 件を出し、root と `/system` の印を立てる。止める処理は
     1 回目のまま進む（冪等）
   止まる途中のトップレベルの失敗は、下の 2 のとおり判断しない。そのため「ガーディアンの失敗」は、倒れたガーディアンには
   呼ばれない（直す関数と枝の 6 の守りは念のため）。dead letters に渡すときの形は、原典では `PoisonPill` が `DeadLetterSuppression`
   を持ち（`Actor.scala:47`）、`Kill` は持たない（`:61`）ので、`PoisonPill` は `SuppressedDeadLetter`、`Kill` は `DeadLetter` になる。
   当時の fraktor は main でも #336 でも `Kill` を抑制する（main 4e56e0a の `dead_letters_shared.rs:115-125`）。
   `Kill` を `SuppressedDeadLetter` に分類する差は #335 の外として報告し、後続の #411 で解消した。
2. **止まる途中のトップレベルの失敗（今届くのは `Create` の失敗、#301 のあとは `post_restart` の失敗も）**：取り置いて判断しない。
   `inline_decide` は、判断する親が `/user`（`parent` が `None` か `Some(user_guardian)`）で `/user` が止まる途中なら、publish も
   判断もせずに戻る。失敗したアクターは suspend のまま、`/user` の止めの `Terminate` で止まる（インスタンスがあれば `post_stop`
   が走る）。原典の 6（`ActorCell.scala:501-504`、`:515-519`、`SystemMessage.scala:274-277`、`dungeon/FaultHandling.scala:203`、
   `:218`）。function ref の親の下では今のまま判断する
3. **all-for-one で使う回数**：子ごとに 1 つの帳簿にする。`/user` の親の表に `ChildRecord` がある子（`spawn_child(&user_guardian,
   …)` で作った子）はその記録、無い子（`try_spawn_user` の子）は `ActorEntry` の `restart_history` で、one-for-one と all-for-one
   の両方で同じものを読む。`decision_inputs` の回数（`:3678-3682`）と `request_permission_for(Some(user_guardian))` は前者を、
   `inline_decide` の親の無い入力の回数（`:3641`）と `request_permission_for(None)` は後者を、もう読んでいる。all-for-one の枝
   （直す関数と枝の 4）も、兄弟ごとに同じ選び方をする。原典は子ごとに 1 つ（`/user` の `ChildRestartStats`）。2 つの帳簿を 1 つの
   表にまとめる形（すべてのトップレベルを `/user` の親の表に入れる）は、`user_children` と名前の検査の作り直しになるので採らない
4. **`require_restart_clock` を回す時点**：系を作るときでなく、トップレベルを作るとき（`try_spawn_user`、`/user` を親にした
   `try_spawn_child_from_weak`、`/user` の下の `try_spawn_test_actor`）に、`/user` の戦略について回す。ほかの戦略も、子を作るとき
   （`spawn_child_with_origin` の `:1636`、`register_parent_strategy` の `:1745`）に確かめるので、`set_clock`
   （`actor_system_value.rs:207-209`）を系を作ったあと・アクターを作る前に呼べば通る、という今の決まり（`set_clock` の doc）と
   同じになる。原典に当たる制約は無い（JVM には時計がいつもある）
5. **T2・T3 で `EventFilter` を付ける系の作り方**：公開の口だけで、`FraktorSpec` の作り方（`fraktor_spec.rs:124-138`）と同じ手順で
   作る。#336 が入ったので、系は `ActorSystem::with_setup(<name>, Arc::new(ChannelBoundary::new()), <setup>)` で作る
   （`ChannelBoundary` が返す既定の `UnwindCatcher` が入る。`actor_system_value.rs:116`。setup が要らなければ `ActorSystem::new`）。
   そのうえで `system.set_event_sink(Arc::new(EventSinkRegistry::new()))`、`fraktor_actor::adaptor::attach_wait_driver(&system)`、
   `TestKit::new(system)`（同じ形の前例は `actor_with_bounded_stash_spec.rs:69-77`）。`with_setup_and_failure_catcher(…,
   Arc::new(UnwindCatcher))` でも同じ系になる。利用者が書く境界（T7b の時刻を持たない境界）は、`failure_catcher` を上書きしなければ
   catcher の無い系になる（11.13.20 の直した形の 1）ので、`failure_catcher` で内側の `ChannelBoundary` に任せるか、
   `with_setup_and_failure_catcher` で作る。原典も、spec の系とは別の `ActorSystem("Stop", config)` を作って、その系で
   `EventFilter.intercept` を回す。testkit に入口は足さない。件数を見ない原典の filter は `intercept_any`
   （`fraktor-testkit/src/event_filter.rs:58`）で、`occurrences = 1` の filter は `intercept` で写す
6. **T6 の入力、T5 の root の文と `PoisonPill`、T10 の「名前の順」**：
   - T6：子のいるトップレベル（`a` とその子 `b`）を作ってから、`/user` に `Kill` を送り、`run_one()` で `Kill` だけを届ける。
     そのとき `is_terminated()` が偽であることを先に確かめてから `try_actor_of` を呼ぶ（トップレベルが無いと、`Kill` の
     `run_task` の終わりで系が終わり、印が無くても同じ `Err` になる）
   - T5：root の文は `guardian Actor[pekko://<name>/] failed, shutting down!`。muse は `alloc::format!("guardian Actor[{}] failed,
     shutting down!", root.path())` で作る（`ActorRef` に `Display` は無いので、原典の `Actor[$path]` の形を、パスから組む。
     `ActorPath` の `Display` は `actor_path_value.rs:174-178`）。root と `/system` 宛の `PoisonPill` は `Error` が 0 件で、系が終わる
   - T10：回る順は確かめない。原典の再起動は兄弟ごとの dispatcher の上で走るので、`pre_restart` の順は原典でも決まらない。
     名前の順が効くのは許しの短絡（最初に断られた兄弟までしか数えない）だけで、それは #333 の範囲である。T10 は、3 人とも
     1 回ずつ再起動すること（`e` を含む）と、2 回目の失敗で 3 人とも止まること（帳簿が 1 つずつ）を確かめる
7. **差の一覧との食い違いと番号**：1 回目に「issue が無い」「差の一覧に行が無い」と書いた 5 か所は、main の差の一覧にもう行が
   ある（#271 の `:26`、#395 の `:66`、#396 の `:67`、#397 の `:68`、#398 の `:69`）。下の「#335 時点で残した差」を、その番号で
   書き直した。「3 の all-for-one」は、直す関数と枝の 4 の下の項目のことで、番号を 4 に直した

**直した形**（案 2 に、上の 7 つの決めを入れたもの）：

| 入口 | 直したあと | 原典 |
|:---|:---|:---|
| トップレベルのアクターの失敗 | `/user` の戦略（下の公開 API。既定は `default_strategy`）で判断する。トップレベルのセルの生成のときの戦略は使わない | `ActorRefProvider.scala:580`、`:534` |
| `/user` の戦略の decider の panic（原典の Escalate） | `/user` の失敗にする。イベントを 2 件出し（下）、`/user` を止める | `dungeon/FaultHandling.scala:314`、`ActorRefProvider.scala:525-529` |
| `/user` 宛の `Kill`（公開の型 `Kill`。#336 で入った。文字列の `"Kill"` は普通のメッセージ） | 同じく `/user` の失敗。cause は `ActorKilledException`、message は `Kill` | `ActorCell.scala:594` |
| `/user` 宛の `PoisonPill` | `/user` を止める。イベントは出さない | `ActorCell.scala:595` |
| root 宛の `Kill` | `Error` 1 件（`guardian Actor[pekko://<name>/] failed, shutting down!`、source `LocalActorRefProvider`）。`/user` を止める（系が終わる） | `ActorRefProvider.scala:485-488`、`ActorRef.scala:186-188` |
| `/system` 宛の `Kill` | `/user` の失敗と同じ 2 件（2 件目の source は `pekko://<name>/system`）。`/user` を止める | `ActorRefProvider.scala:525-529`、`:327` |
| root と `/system` 宛の `PoisonPill` | イベントを出さずに `/user` を止める | `ActorCell.scala:595`、`ActorRefProvider.scala:327` |
| ガーディアン宛のほかのメッセージ | 今と同じ unhandled。ただし原典は `Identify` に `ActorIdentity(id, Some(self))` で答える。**原典と違う。直すのは #397**、原典の行は `ActorCell.scala:597` | `ActorRefProvider.scala:326-329`、`ActorCell.scala:591-597` |
| `/user` を止める | 止まる途中の印を立て、トップレベルの集まり（直す関数と枝の 7）のすべてに `Executor::stop` を送る。1 つも無ければ、すぐに系の終わりを予約する。2 回目は何もしない | `dungeon/FaultHandling.scala:180-212` |
| 倒れたガーディアン宛のメッセージ（2 回目の `Kill` を含む。root が倒れたら 3 つとも、`/system` が倒れたら `/system` と `/user`、`/user` が倒れたら `/user` だけ） | dead letters に渡す。イベントは出さない（決め 1） | `Mailbox.scala:354-369`、`ActorCell.scala:501-519`、`dungeon/FaultHandling.scala:188`・`:203`・`:218` |
| 止まる途中のトップレベルの失敗 | 取り置いて判断せず、publish もしない。失敗したアクターは `Terminate` で止まる（決め 2） | `ActorCell.scala:501-519`、`SystemMessage.scala:274-277` |
| all-for-one の `/user` の戦略 | トップレベルの集まりを兄弟として、子ごとの帳簿（決め 3）で許しを数え、すべてを再起動するか、すべてを止める | `actor/FaultHandling.scala:561-565` |
| 最後のトップレベルが止まる | 系の終わりを予約し、その実行の後で `stop_all` を回す | 上の 5 |
| `/user` が止まる途中のトップレベルの生成 | 断る（`InvalidActorNameException::terminating()`、`cannot create children while terminating or terminated`） | `dungeon/Children.scala:313-314` |
| function ref の親の decider の panic | 今と同じ（`Resume { caused_by_failure: true }`、開始に失敗した子はそのまま） | 原典に当たるものは無い（testkit の `childActorOf` は親の `supervisorStrategy` に代入する。11.13.4 の #350 の節） |

出すイベント（`/user` と `/system` の失敗。`Error` を 2 件、この順）：

| # | cause の名前 | log source | message | 原典 |
|:---|:---|:---|:---|:---|
| 1 | 失敗の cause の名前（`Kill` なら `ActorKilledException`、decider の panic なら `RuntimeException`） | `LocalActorRefProvider` | `guardian failed, shutting down system` | `ActorRefProvider.scala:527` |
| 2 | 同じ | 失敗したガーディアンのパス（`pekko://<name>/user`、`/system` なら `pekko://<name>/system`） | 失敗の message（`Kill`、decider の panic の文） | `actor/FaultHandling.scala:381-383`、`:416-418` |

log class は `ACTOR_LOG_CLASS`（`:91`）、出す道は `publish_child_failure`（`:4142-4151`）と同じ（stream と sink に同じ 1 件）。

**公開 API**（足すもの。変えるものは無い）：原典の config の `guardian-supervisor-strategy` を、`ActorSystemSetup` の値として
足す。repo の決まり（HOCON の文を型つきの値に置き換える。`deploy.rs:21`、`dispatch_settings_value.rs:35`）と、`DispatchSettings` を
setup から読む今の形（`actor_system_value.rs:122-127`）に合わせる。2 回目で、戦略の値でなく **戦略を作る関数** を持つ形に直した。
原典の configurator は `/user` を作るときに `create()` で系ごとに新しい戦略を作る（`ActorRefProvider.scala:517-520`、`:534`）ので、
同じ setup を 2 つの系に渡しても、decider の closure の状態を分け合わない。

```rust
/// Creates the strategy the user guardian applies to the top-level actors.
///
/// Mirrors `pekko.actor.guardian-supervisor-strategy`: Pekko names a
/// `SupervisorStrategyConfigurator` class, whose `create()` gives each
/// system its own strategy when it builds `/user`; the port takes the
/// function itself. A system whose setup holds none uses
/// `SupervisorStrategy::default_strategy()`, as Pekko's default
/// `DefaultSupervisorStrategy` does.
#[derive(Clone)]
pub struct GuardianSupervisorStrategy { create: Arc<dyn Fn() -> SupervisorStrategy + Send + Sync> }

impl GuardianSupervisorStrategy {
  pub fn new<F>(create: F) -> Self where F: Fn() -> SupervisorStrategy + Send + Sync + 'static;
  pub fn create(&self) -> SupervisorStrategy;
}

impl Setup for GuardianSupervisorStrategy {}
```

`StoppingSupervisorStrategy` は `GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy)` になる。系は
`ActorSystem::with_setup` で 1 回だけ `create()` を呼ぶ。置き場所（`kernel::supervision` か `kernel::setup`）は muse が決める。
原典の `LocalActorRefProvider` の `protected def guardianStrategy` を上書きする道（`:531-534`）は写さない（fraktor に provider の型が
無い）。公開の振る舞いで変わるのは、上の表の入口（`/user` の失敗で系が終わること、ガーディアン宛の `Kill` と `PoisonPill` が
unhandled でなくなること、`/user` が止まる途中の生成を断ること、止まる途中の `/user` 宛のメッセージが dead letters に行くこと）
である。

**直す関数と枝**（本番は muse が直す。行は #336 が入ったあとの main 4e56e0a の `executor_value.rs`。上の「#335 実装前の fraktor」は 379a2df の
行のまま残した。#336 で行はずれたが、ここに挙げた関数の中身は変わっていない。変わったのは `Kill` の照らし方（文字列から公開の型へ）
と、`Failure` の `cause_type` の欄である）：

1. 公開の型：上の `GuardianSupervisorStrategy` を足し、`ActorSystem::with_setup`（`actor_system_value.rs:115-140`）で
   `setup.get::<GuardianSupervisorStrategy>()` があれば、`create()` の戻り値を実行器に入れる（`DispatchSettings` と `Dispatchers` を
   読む `:126-131` の並び）。ここでは `require_restart_clock` を回さない（決め 4）。`with_setup` は #336 で境界の catcher を入れる
   ようになった（`:116`）が、戦略の読み込みはその前でも後でもよい
2. `Executor` の欄（`:381-423`）：`/user` の戦略（既定 `default_strategy()`）、ガーディアンごとの倒れた印（決め 1。root、`/system`、
   `/user` の 3 つ。`/user` の印が「止まる途中の印」）、系の終わりの予約。`Executor::new`（`:473-536`）で初期化し、戦略を入れる口
   （`set_dispatch_settings` の `:1553` と並べる）を足す
3. `inline_decide`（`:3675-3699`）：
   - 頭で、判断する親が `/user`（`parent` が `None` か `Some(user_guardian)`）で、`/user` が止まる途中なら、publish（`:3676`）も
     判断もせずに戻る（決め 2）
   - `parent` が `None` の入力（`:3679-3685`）を、`governing: Some(/user の戦略)`、`spawn_strategy: None` にする（回数（`:3682`）、
     `escalation`、`parent_not_top: false` は今のまま）
   - `Decision::DeciderPanicked`（`:3692-3697`）を分ける。判断する親が `/user` なら「ガーディアンの失敗」（下の 6）。function ref の
     親なら今のまま
4. `decision_inputs`（`:3717-3725`）：`table_parent` が `user_guardian` のときの `governing`（`:3718`）を、親の表の戦略でなく
   `/user` の戦略にする（親の表は最初の子の戦略で作られるため。`reserve_name` の `:1735-1737`、`spawn_named_child_with_strategy` の
   `:1801-1803`）
   - all-for-one の `/user` の戦略では、今の `apply_directive`（`:3808-3882`）が `table_parent` を `expect` して panic する（`:3819`。
     トップレベルには親の表が無い）。`table_parent` が `None` か `user_guardian` のときの all-for-one は、兄弟を「トップレベルの
     集まり」（下の 7）にし、許しは兄弟ごとに、その兄弟の帳簿（決め 3。`/user` の親の表に記録があれば
     `request_permission_for(Some(user_guardian), …)`、無ければ `request_permission_for(None, …)`。`:3886-3917`、`Some` の枝は
     `:3894`、`None` の枝は `:3908`）で数える。許しの短絡（最初に断られた兄弟まで）と、`Suspend` と `Recreate` の送り方は、今の
     all-for-one の枝（`:3818-3861`）と同じにする
5. `deliver`（ガーディアンの枝は `:3566-3573`）と `deliver_selection`（`:3461-3474`。ガーディアンの枝は `:3467-3471`）：
   - 宛先のガーディアンが倒れていれば（決め 1 の印）、どのメッセージも `route_undeliverable`（`:787-793`）で dead letters に渡す
   - そうでなければ、`message.is::<Kill>()`（公開の型 `fraktor_actor::kernel::actor::Kill`、`kernel/actor/kill.rs:26`。#336 で入った。
     ほかの所の照らし方は `:3106` と同じ）なら下の 6、`PoisonPill`（`POISON_PILL`、`:91`。文字列のまま）なら、宛先と、決め 1 で
     一緒に倒れるガーディアンの印を立てて下の 7、ほかは今のまま unhandled。文字列の `"Kill"` は普通のメッセージなので unhandled に
     なる（原典で `"Kill"` という `String` が普通のメッセージであるのと同じ。11.13.20 の決め 7）
6. 「ガーディアンの失敗」（新しい関数）：失敗したガーディアンがもう倒れていれば何もしない（決め 1 と 2 で届かないが、守りと
   して置く）。そうでなければ、root なら bubble walker の 1 件、`/user` と `/system` なら上の 2 件を出し、決め 1 のとおりに印を
   立てて、下の 7 に進む。`Kill` の cause の名前と文は、`invoke` の `Kill` の枝（`:3106-3117`）と同じく `ACTOR_KILLED_CAUSE`（`:71`）
   と `ACTOR_KILLED_MESSAGE`（`:86`）を使う
7. 「`/user` を止める」（新しい関数）：`/user` がもう止まる途中なら何もしない（root や `/system` の印だけを立てる呼び出しでも、
   止める処理は 1 回）。`/user` の印を立て、トップレベルの集まりのすべてに `Executor::stop`（`:2286-2301`）を送る。空なら系の
   終わりを予約する。**トップレベルの集まり**は、`user_children`（`:414`）の値と、`/user` の親の表の子（`children_of(&user_guardian)`、
   `:577`。`spawn_child(&user_guardian, …)` で名前なしに作った子は `user_children` に入らない。`:1904-1908`）を重ねずに合わせ、
   名前の順に並べたもの（原典の子の表は名前の順。#333）。1 つの関数にまとめ、7、8 と 4 の all-for-one で同じものを使う
8. `finish_terminate`（`:2335-2379`）の終わり（`:2378` のあと）：`/user` の印が立っていて、トップレベルの集まりが空になったら、
   系の終わりを予約する。`user_children` から消す所（`:2361-2364`）と `/user` の親の表から消す所（`child_ended_under`、`:2356`、
   `:2384-2391`）の両方を済ませた終わりで 1 回見る（試作はそうした）
9. 系の終わり：`run_task`（`:3011-3024`）の終わりで `in_run` を下ろしたあと（`:3022`）、予約があれば `stop_all`（`:3311`）を回す。
   `lend`（`:3380-3391`）も `fatal`（`:3382-3384`）と同じく、始めに予約を見る（試作では流していない。`run_task` の外で予約が立つ
   道は見つからなかったので、守りとして置く）。`stop_all` は予約を下ろす。実行の中（`finish_terminate`、`inline_decide`）で
   `stop_all` を呼ばない（走っているセルがメールボックスの外にある）
10. 生成の拒否と clock：`try_spawn_user`（`:1593-1617`。`is_terminated` の `:1597`）、`try_spawn_child_from_weak`（`:1847`。`:1857`。
    親が `user_guardian` のとき）、`try_spawn_test_actor`（`:1934`。`:1944`。親が `/user` のとき）で、`/user` の印が立っていれば
    `InvalidActorNameException::terminating()` を返す。同じ 3 か所で、`/user` の戦略について `require_restart_clock`（`:983-989`）を
    回す（決め 4）
11. 変えない所：`spawn_at` に渡すトップレベルの戦略（`:1616`、`:1965`。`parent` が `None` の判断では読まなくなるが、
    `try_spawn_test_actor` の `:2004` が子の受け継ぐ戦略として読む）、`choose_decision`（`:3745`）、`ActorSystem::terminate`
    （`actor_system_value.rs:631`。`stop_all` のまま。#271）、function ref の親の `Resume`、`/user` 宛の `Kill` で先に子を suspend
    すること（読みの 2-4）、`dead_letters_shared.rs` の `Kill` の抑制（`:115-125`。決め 1 の「原典と違う」。#335 の外）

**#335 時点で残した差**：

- **系の終わりの残り**：トップレベルが止まったあとの `stop_all` は、`/system` の下（`function_ref`、dead letters の listener）を
  `post_stop` なしで捨て、終了のフックも回さない。原典は `/system` が終了のフックを回し、子を止めてから止まる（上の 5）。
  **原典と違う。直すのは #271**（差の一覧の `:26`。`terminate()` と同じ `stop_all` の道）、原典の行は `ActorRefProvider.scala:346-377`
- **Escalate の文**：fraktor は Escalate を decider の panic で表す（11.13.4）ので、`/user` の失敗の message は decider の panic の文に
  なる。原典は子の原因を投げ直すので、子の message（`hello`）になる。**原典と違う。直すのは #398**（差の一覧の `:69`。#301 のあと、
  #395 と一緒に）、原典の行は `dungeon/FaultHandling.scala:314`
- **Escalate の前の publish**：`inline_decide`（`:3635`）と `handle_failed`（`:3609`）は、判断の前に子の失敗を publish する。
  原典は Escalate では出さない。そのため、上の 3 件目の筋書きで、fraktor は `a` のパスの `Error`（`hello`）を 1 件多く出す。
  **原典と違う。直すのは #395**（差の一覧の `:66`）、原典の行は `actor/FaultHandling.scala:385-387`、`:415`
- **`/user` の戦略の子の終了のフック**：原典の `/user` は、トップレベルが止まるたびに `supervisorStrategy.handleChildTerminated` を
  回す。fraktor の `with_child_terminated` のフックは親の `ActorContext` を受け取るので、セルの無い `/user` では回せない
  （メールボックスの無い親の `child_ended_under`、`:2370-2377` も今は回さない）。**原典と違う。直すのは #396**（差の一覧の `:67`）、
  原典の行は `dungeon/FaultHandling.scala:327-339`。原典の既定の戦略は何もしない
- **`whenTerminated` と、root の失敗の終わり方**：当時の fraktor は系が終わったかを `is_terminated()`
  （`actor_system_value.rs:617-619`）で読んでいた。原典は root の失敗で `terminationPromise` を失敗で満たす
  （`ActorRefProvider.scala:487`）。終了のフックは #271、終了結果は #408 で扱った。
- **root と `/system` の失敗で止まる順**：原典では、`/system` が失敗すると `/system` 配下が先に止まる。その完了通知を受けた root が
  停止を始め、`/user` に停止を要求する。root 自身が失敗した場合は、root が両方の子に停止を要求する（上の 7）。
  当時の fraktor は、どちらでも `/user` を先に止め、`/system` 配下を `stop_all` で捨てていた。後始末は #271、停止順は #409 で扱った。
  当時の設計では、`/system` を先に止めるとその下の testkit の probe がトップレベルの `Terminated` を受ける前に止まるため、
  `/system` 配下の停止方法と一緒に決めることにした。
- **生成を断るエラーの型**：原典は `IllegalStateException`（`dungeon/Children.scala:313-314`）。当時の fraktor は停止中の親からの
  生成を `InvalidActorNameException::terminating()`（`invalid_actor_name_exception.rs:78-80`）で拒否し、文面は同じだった。
  生成拒否の型は #410 で扱った。
- **既定の decider の `DeathPactException`**：原典の `defaultDecider` は `DeathPactException` を `Stop` にする
  （`actor/FaultHandling.scala:221`）。当時の fraktor は未処理の `Terminated` を通常の未処理メッセージとして報告していた
  （`actor_context.rs:106-112`）。`/user` の既定戦略にも及ぶこの差は、PR #581 で実装と差異表を更新した。

**読みの採否**（`review-335-design.md` の項目ごと）：

| 項目 | 採否 | 理由と直した所 |
|:---|:---|:---|
| 1-1 差の一覧の 5 件がもうある | 採る | 「#335 時点で残した差」を #271・#395〜#398 で書き直した（決め 7） |
| 1-2 直す関数と枝の番号（「3 の all-for-one」） | 採る | 4 に直した（決め 7） |
| 1-2 all-for-one の帳簿が 2 つ | 採る | 子ごとに 1 つ（決め 3）。試作で確かめた |
| 1-2 イベントを 2 回出す | 採る | 倒れたガーディアンは出さない（決め 1・2）。印はガーディアンごとに持つ。`/user` の 2 回目は試作で確かめ、root と `/system` は原典の行で決めた（T14） |
| 1-2 root と `/system` 宛の `PoisonPill` のイベント | 採る | 0 件と書いた（直した形の表、T5） |
| 1-3 止まる途中のトップレベルの判断（.qnt） | 採る | `rootDecide` に取り置きを入れ、`run` と負の対照のモード `DecideUnderADownGuardian` を足した（下の Quint） |
| 1-3 `World` の注釈の欄の名前 | 採る | 本番の名前でなく「止まる途中の印」と書いた |
| 1-4 `reference.conf:120-123` | 採る | `:123`（`:120-122` は注釈）に直した |
| 1-5 main の行 | 採る | 379a2df の行で引き直した |
| 2-2 系の終わりの通知と止まる順 | 一部採る | 差として書いた（「#335 時点で残した差」の 2 行）。写すことは採らない。`whenTerminated` は終わりを待つ値の公開 API で、`/system` の下を先に止めるのは #271 の止め方の決めに入るため |
| 2-3 止まる途中の `/user` に届く失敗 | 採る | 決め 2 |
| 2-4 `/user` 宛の `Kill` で先に子を suspend しない | 採らない | 見える違いが無い。止めの `Terminate` は system message で、トップレベルの次の普通のメッセージより先に処理される。段 5（複数のスレッド）でも、走っている 1 通を止められないのは suspend でも同じで、その次は `Terminate` が先になる |
| 2-5 all-for-one の写し | 採る | 決め 3、T10 |
| 3 API（系ごとに作る） | 採る | 戦略を作る関数を持つ形にした（公開 API） |
| 3 API（`guardianStrategy` の上書き） | 採らない | fraktor に provider の型が無い |
| 3 API（既定の decider の `DeathPactException`） | 差として書いた | #219 |
| 3 窓つきの戦略と clock | 採る | 決め 4 |
| 3 テストキットの口 | 採る | 決め 5。testkit に入口は足さない |
| 4 Quint の裏付け | 確かめのみ | 下の Quint で数え直した |
| 5 T1 が原典より強い | 採る | T1 は `intercept_any` で写し、設計の出すイベントの確かめは別の T1b にした（原典の写しではない、と書く） |
| 5 T2・T3 の系 | 採る | 決め 5 |
| 5 T3 の件数と `cause.getMessage` | 採る | T3 は `intercept_any`。fraktor のイベントは cause の文を持たないので、1 件目は `"hello"` の filter に当たらない（**原典と違う。直すのは #382**、差の一覧の `:59`） |
| 5 T5 の root の文と `PoisonPill` | 採る | 決め 6 |
| 5 T6 の入力 | 採る | 決め 6 |
| 5 T7 の窓つきの形 | 採る | 決め 4、T7b |
| 5 T10 | 採る | 決め 6（順は確かめない）、`e` を足した |
| 5 申し送りに無い筋 | 採る | T11（2 回目の `Kill`）、T12（止まる途中の開始の失敗）、T13（名前なしの `/user` の親の表の子）、T14（root と `/system` の 2 回目の `Kill`） |
| 6 一覧に無い差 8 | 報告した | 1・2・6・8 は 2 回目の形で原典どおりになった。3・4・5 は「#335 時点で残した差」に書いて報告した。7 は #219 |

**テストの担当（Sonnet）への申し送り**（2 回目で書き直した。どれも決め 5 の系か、crate の中の単体テストで書く。「原典」の列は
コードを追ったもの、「試作」の列は 2 回目の試作で流したもの、「実装前 main」の列は #335 の実装前に流したか読んだものである）：

| # | 入力 | 期待 | 試作 | 実装前 main | green になる時 |
|:---|:---|:---|:---|:---|:---|
| T1 | `ActorSystemSpec.scala:331-337` の写し。系の名前は `Stop`。決め 5 の系で、`/user` の selection を先に作り（`let user = system.actor_selection(&<"/user" のパス>)`。`intercept_any` は `&mut system` を取るので、閉包の中で `system` を使わない）、`EventFilter::typed("ActorKilledException").intercept_any(&mut system, \|\| user.tell(Kill, …))` | `is_terminated()` が真（原典の `Await.ready(system.whenTerminated)`） | 真 | 偽（unhandled の `Warning` が 1 件） | #335 |
| T1b（設計の確かめ。原典の写しではない） | T1 と同じ入力を、event sink にイベントを記録する系で | `Error` が 2 件、この順：`ActorKilledException`・`LocalActorRefProvider`・`guardian failed, shutting down system`、`ActorKilledException`・`pekko://Stop/user`・`Kill` | 同じ | 偽 | #335 |
| T2 | `:353-374`。決め 5 の系で、setup に `GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy)`。トップレベルの `a` が `"die"` で `panic!("hello")`。`TestKit` の probe が `a` を watch し、`EventFilter::typed("RuntimeException").with_message("hello").intercept(…)`（件数 1）の中で `"die"` を送る | probe が `Terminated(a)` を 1 回受け、`existence_confirmed()` が真、`address_terminated()` が偽。系は終わらない | 同じ（`Terminated` 1 回、`existence == true`） | 型が無いので書けない。既定の戦略では `a` が再起動する | #335 |
| T3 | `:376-392`。決め 5 の系で、`/user` の戦略の decider が `panic!("hello")` する（`ActorSystemSpec$Strategy` の写し）。`a` が `"die"` で `panic!("hello")`。`EventFilter::typed("RuntimeException").with_message("hello").intercept_any(…)` の中で送る（T1 と同じく、送り先の `ActorRef` を閉包の外で用意する） | `is_terminated()` が真、`a` の `post_stop` が 1 回 | 真、`post_stop` は `b`、`a` の順。イベントは 3 件（`a` の `hello`、`guardian failed…`、`/user` の decider の panic の文）。1 件目は #395、3 件目の文は #398、2 件目が filter に当たらないのは #382 | 偽 | #335。イベントの並びを原典の 2 件ちょうどにする assert は入れない（#395・#398・#382 が直るまで green にならない） |
| T4 | `/user` に `PoisonPill`。トップレベルの `a` とその子 `b` が `post_stop` を記録 | `is_terminated()` が真、`post_stop` は `b`、`a` の順。`Error` は 0 件 | 同じ | 偽。unhandled の `Warning` | #335 |
| T5 | 別々の系で、`/` に `Kill`、`/system` に `Kill`、`/` に `PoisonPill`、`/system` に `PoisonPill` | どれも `is_terminated()` が真、`a:post_stop`。`/` の `Kill`：`Error` 1 件、`ActorKilledException`・`LocalActorRefProvider`・`guardian Actor[pekko://Stop/] failed, shutting down!`。`/system` の `Kill`：T1b の 2 件で、2 件目の source が `pekko://Stop/system`。`PoisonPill`：`Error` 0 件 | 同じ | 偽 | #335 |
| T6 | 決め 6 の入力（`a` と子の `b`、`Kill`、`run_one()`、`is_terminated()` が偽を確かめる、`try_actor_of`） | `Err`、文は `cannot create children while terminating or terminated`。そのあと `run_until_idle` で系が終わる | 同じ | `Ok` | #335 |
| T7 | `GuardianSupervisorStrategy::new(\|\| SupervisorStrategy::one_for_one(1))` で、トップレベルが 2 回失敗する | 1 回目は再起動（`pre_restart`、`post_restart`）、2 回目は止まる | 読み手が `inline_decide` の入力だけを書き換えて流し、成り立った | 設定が無い | #335 |
| T7b | 時間の窓のある `/user` の戦略（`one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(1 秒))`）。(i) 時刻を持たない境界で `set_clock` を呼ばずに `try_actor_of`。(ii) 系を作ったあと `set_clock` を呼んでから `try_actor_of` | (i) `try_actor_of` が `a finite restart window needs a monotonic clock` で panic する。系を作るときには panic しない。(ii) 通る | (i) 同じ。(ii) 試していない（読み） | 設定が無い | #335 |
| T8 | `WeakActorSystem::spawn_child(&user_guardian, …, stopping_strategy())` の子 `x` が失敗する。別の筋で、`/user` の戦略の decider が panic する系で同じ子が失敗する | 前者は `x` だけが止まる（生成のときの戦略。11.13.4 の規則 3 の (d)）。後者は系が終わる | 同じ | 前者は止まる。後者は `Resume` で系は残る | #335 |
| T9（守り） | メールボックスを持たない親（`/system` のガーディアン。#2508 の前は function ref）の decider の panic | 今と同じ `Resume { caused_by_failure: true }` | `executor_value_test.rs` の `a_child_of_the_system_guardian_whose_decider_panics_is_resumed` が通る | 通る | 今も green。#335 で落とさない |
| T10 | `GuardianSupervisorStrategy::new(\|\| SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded))` で、トップレベル `a`、`c`（`try_actor_of`）と、`spawn_child(&user_guardian, …, default_strategy())` の名前なしの `e` を作る。`a` が失敗し、そのあと `e` が失敗する | 1 回目：3 人とも 1 回ずつ再起動する（`pre_restart`・`post_restart` が 3 組。順は確かめない）。2 回目：3 人とも止まり（`post_stop` が 3 回）、系は終わらない | 同じ | 設定が無い（入れると `:3778` で panic する） | #335 |
| T11 | 決め 6 の T6 の入力で、`Kill` を `run_one()` で届けたあと、もう 1 通 `Kill` を `/user` に送って `run_one()`。別の筋で、2 通目を `PoisonPill` にする | `Error` は 2 件のまま、系は `b`、`a` の `post_stop` のあとで終わる。2 通目の `PoisonPill` は `SuppressedDeadLetter` を 1 件出し、その recipient は dead letters の参照である（原典も同じ。`Actor.scala:47`、`ActorRef.scala:694-695`。下の「T11 の dead letter の recipient」）。2 通目の `Kill` は、原典では `DeadLetter`（recipient は `/user`）だが、fraktor は `Kill` を抑制される側に数えるので `SuppressedDeadLetter` になる（決め 1 の「原典と違う」）。`Kill` の dead letter の種類は、その差が決まるまで assert しない | `Error` 2 件のまま、系が終わる（dead letters の種類は見ていない。流していない） | 偽 | #335 |
| T12 | `/user` の戦略の decider が panic する系で、トップレベル `t` が受けた `"go"` で `context.try_spawn_test_actor(None, <pre_start が panic する x>, Some("x"), ActorHandle::new())` をしてから panic する（test-support） | `x` のイベントは出ない（`ActorInitializationException` が 0 件、`guardian failed, shutting down system` が 1 件）。`x` は止まる。系が終わる | 同じ（取り置かない形では、`x` の 1 件と、2 回目の `guardian failed…` と `/user` の 2 件が余分に出た） | — | #335 |
| T14 | 別々の系で、トップレベル `a`（子 `b` つき）を作り、(i) `/` に `Kill` を 2 通（`run_one()` で 1 通ずつ）、(ii) `/system` に `Kill` を 2 通、(iii) `/user` に `Kill` を送って `run_one()` で届けたあと、`/` に `Kill` | (i) `Error` は bubble walker の 1 件だけ。(ii) `Error` は 2 件だけ（2 件目の source が `pekko://Stop/system`）。(iii) `/user` の 2 件のあとに、bubble walker の 1 件が出る（原典で root は `/user` が止まる途中も suspend されていない）。どれも系が終わる | 流していない（決め 1 の印の形は試作のあとで決めた） | 偽 | #335 |
| T13 | `spawn_child(&user_guardian, …)` で名前なしに作った子 `e` だけがいる系で、`/user` に `Kill` | `e` が止まり（`post_stop`）、そのあとで系が終わる | 試していない（試作では、`e` を含むトップレベルの集まりで止めた） | 偽 | #335 |

- `stage4b_tests.rs` の `a_top_level_actor_is_decided_by_the_guardian_not_by_its_own_strategy` は、案 2 でも通った（既定の
  `/user` の戦略で再起動する）。doc の「設定は #335」を、T2 を指す文に直す
- 案 2 の 2 回目の試作で落ちた既存のテストは無い（1764 通る、ignored 2 は前から）
- 台帳：T1〜T3 は `actor-tests:ActorSystemSpec` の 3 件である。移したら `cases.ported` に数える。終わりの鎖に頼る 2 件
  （`:253-264`、`:303-329`）は #271 まで移せない。ほかは #335 の外で、`pending` のまま残す。ノードは、一時的なずれ（#271、
  #395、#396、#397、#398、#382）が残る間は移植済みに数えない（差の一覧の決まり）
- **#336 が入ったあとの直し**（3 回目、main 4e56e0a を取り込んだあと）：`Kill` は公開の型 `fraktor_actor::kernel::actor::Kill` で
  送る（文字列の `"Kill"` は普通のメッセージになり、unhandled になる。11.13.20 の決め 7）。テストの `const KILL: &str = "Kill";` は
  消して `Kill` の値を送る。`PoisonPill` は文字列のまま。系は、`ChannelBoundary` の上なら `ActorSystem::new` か `with_setup`
  （既定の catcher が入る）でよい。catcher の無い系が要るときは test-support の `ActorSystem::without_failure_catcher`
  （`actor_system_value.rs:180`）で作る（T1・T4・T5・T6 は catcher の有無で形が変わらない）
- **T11 の dead letter の recipient**：原典の後片付けの `PoisonPill` は、`Mailboxes.scala:69-71`（`DeadLetter(msg, sender, receiver)`
  を dead letters へ）→ `ActorRef.scala:711`（`DeadLetter` の中身で `specialHandle`）→ `:681`・`:694-695`
  （`SuppressedDeadLetter(msg, sender, this)`）を通るので、`SuppressedDeadLetter` の recipient は **dead letters の参照**
  （`DeadLetterActorRef`）であって、閉じた `/user` ではない。fraktor の `route_undeliverable` も dead letters の参照を recipient に
  する（`dead_letters_shared.rs` の `route_undeliverable`）ので、原典と合う。T11 は recipient を dead letters の参照として確かめる

**muse への申し送り**：上の「直す関数と枝」の 1〜11 のとおり。試作で確かめたのは 3（取り置きと入力と枝の分け）、4（all-for-one と
帳簿）、6（root の文を含む。印はまだ 1 つだった）、7、8、9 の `run_task`、10 の `try_spawn_user` の拒否と clock、である。5 の
dead letters は、試作では「`/user` が止まる途中なら、3 つのガーディアンのどれ宛でも dead letters に渡す」形で流した（`/user` 宛の
2 回目の `Kill` だけを確かめた）。決め 1 のガーディアンごとの印（root と `/system` の 2 回目の `Kill`、`/user` が止まる途中の
root 宛の `Kill`）は、原典の行を追って決めたもので、流していない。試作で確かめていないのは、ほかに 1 の公開の型（試作は実行器の
口で戦略を入れた）、9 の `lend`、10 の `try_spawn_child_from_weak` と `try_spawn_test_actor` の拒否と clock である。

**Quint**：`actor_termination.qnt` を直した（新しい `.qnt` は書かない）。ガーディアンの失敗は、再起動の途中のアクター
（`Recreation` の待ち、`FailedFatally`）にも `Terminate` を届けるので、段 4b の状態遷移に関わる。

- `World` に `fnRoot`（ROOT が function ref の親）と `guardianDown`（`/user` が倒れた。本番の「止まる途中の印」）を足した
- `rootDecide` の `DEscalate`：ガーディアンなら `stopGuardian`（`guardianDown` を立て、`rootChildren` のすべてに `Terminate`）。
  `fnRoot` のときと、モード `GuardianIgnoresFailure` のときは、今までの `Resume(true)`／開始の失敗はそのまま
- 2 回目：`rootDecide` は、`guardianDown` が立っていたら（`fnRoot` でなく、`GuardianIgnoresFailure` と `DecideUnderADownGuardian` の
  モードでもなければ）何もしない（決め 2）。ghost に `guardianDowns`（倒れた回数）と `decidedUnderADownGuardian` を足し、不変条件
  `guardianGoesDownOnce`（1 回まで）と `noDecisionUnderADownGuardian` を `invariant` に入れた
- action を 2 つ足した：`killGuardian`（外からの `/user` への `Kill`・`PoisonPill`。root と `/system` も同じ形）と
  `rootIsAFunctionRef`（最初の `spawn` の前に、ROOT を function ref の親にする。`run` だけが使う）。乱数の探索では、`init` が
  `initWithRoot(Fixed, afo, fnRoot)` で `fnRoot` を半々に選ぶ。`initWith(md, afo)` は `fnRoot` を偽にした形として残したので、今までの
  `run` は書き換えていない。`step` の `killGuardian` は、送信・停止・失敗の予算を使い切ったあとだけ選べる（下の (d)）。`spawn` は、
  ROOT の子では `guardianDown` の間は起きない
- 不変条件 `aDownGuardianLeavesNoActor`：何も進んでいないとき、`guardianDown` なら開いているアクターは無い。`invariant` に入れた
- `settledMeansResumed` の除外 `underAnAbandonedStart` を、`fnRoot` のときだけにした（ガーディアンの下では、開始に失敗した子も
  止まるので、除くものが無い）
- 負の対照のモード：`GuardianIgnoresFailure`（main の形）、`GuardianKeepsSpawning`（倒れたあとでもトップレベルを作る）、
  2 回目に `DecideUnderADownGuardian`（倒れたあとでもトップレベルの失敗を判断する）
- `run`：1 回目に 6 本（正しい形 4、負の対照 2）、2 回目に 2 本（正しい形 `aFailureUnderADownGuardianIsNotDecidedTest`、負の対照
  `decideUnderADownGuardianGoesDownTwiceTest`）を足した。`Resume(true)` に頼る 2 本（`aResumeAnswersThePerpetratorsFailureTest`、
  `resumeWithoutCauseLeavesThePerpetratorFailedTest`）は `rootIsAFunctionRef` から始める。全部で 54 本（正しい形 24、負の対照 29、
  境 1）

| `run` | 確かめること |
|:---|:---|
| `aKilledGuardianStopsEveryActorTest` | `Kill` で p が c1 を止めてから止まり（`post_stop` は 1 回ずつ）、名前が空く |
| `aFailingGuardianDeciderStopsTheGuardianTest` | p の `receive` の失敗でガーディアンの decider が panic し、p が止まる |
| `aFailingGuardianDeciderOnAFailedStartStopsItTest` | p の開始の失敗でガーディアンの decider が panic し、p と、p の失敗が suspend した c1 が止まる（今までの「開始に失敗したまま残す」の代わり） |
| `aFailureUnderADownGuardianIsNotDecidedTest` | 倒れたあと、`Terminate` の前の `Create` が失敗する。ガーディアンは何も判断せず（`guardianDowns == 1`）、`Terminate` が p を閉じる |
| `noTopLevelActorStartsUnderADownGuardianTest` | 倒れたあとは、止まった p の名前でも `spawn` できない（`.fail()`） |
| `guardianIgnoresFailureLeavesTheTopLevelActorTest` | `GuardianIgnoresFailure` で、p が `Alive` のまま残る（`aDownGuardianLeavesNoActor` が破れる） |
| `guardianKeepsSpawningStartsATopLevelActorTest` | `GuardianKeepsSpawning` で、倒れたあとに作った p が `Alive` になる（同） |
| `decideUnderADownGuardianGoesDownTwiceTest` | `DecideUnderADownGuardian` で、倒れたあとの p の開始の失敗で decider がまた panic し、2 回倒れる（`guardianGoesDownOnce` と `noDecisionUnderADownGuardian` が破れる） |

(a) わざと壊した版で違反するか（2026-11-29、quint 0.32.0、seed `0x1`。`scripts/quint_actor_termination_evidence.py`）：

| 検査 | 結果 |
|:---|:---|
| `controls` | 負の対照の `run` 29 本を `Fixed` に書き換えた写しで、#335 の 3 本（`guardianIgnoresFailureLeavesTheTopLevelActorTest`、`guardianKeepsSpawningStartsATopLevelActorTest`、`decideUnderADownGuardianGoesDownTwiceTest`）も落ちる。境の 1 本と `handleRecreateUnderCreationRunsInsideTheWaitTest` は通る。31 行すべてが期待どおり |
| 正しい形の `run` を誤りのモードから始めた写し（#335 の 5 本。`quint test`） | 1 回目の 4 本：`GuardianIgnoresFailure` では 4 本とも落ち、`GuardianKeepsSpawning` では `noTopLevelActorStartsUnderADownGuardianTest` だけが落ちる（ほかの 3 本は倒れたあとに `spawn` しない筋書き）。2 回目の `aFailureUnderADownGuardianIsNotDecidedTest` は `DecideUnderADownGuardian` で落ちる |
| `modes --repeat 3 --seed 0x1`（20 手・1 万本、28 のモード） | 23 のモードが 3/3、5 つが 0/3。0/3 は `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`（前から）、`SuspendThePerpetrator`（1 回目から。main の版で見つかる筋はガーディアンの `Resume(true)` を通るもので、今は `fnRoot` の跡にしか無い。1 回目に、`fnRoot` を真にした写しで 2/3、40 手・5 万本で見つかることを確かめた）、`DecideUnderADownGuardian`（止まる途中の失敗は乱数の探索では起きない。下の (d)）。`GuardianKeepsSpawning` は 1 回目の 0/3 から 3/3 になった。倒れたあとに作ったトップレベルの失敗が取り置かれ、誰も止めないので、`aDownGuardianLeavesNoActor` と `settledMeansResumed` が破れる（不変条件を 1 つずつ指定した写しで、20 手・1 万本、seed `0x1` で確かめた。`guardianGoesDownOnce` と `noDecisionUnderADownGuardian` は破れない）。`GuardianIgnoresFailure` は 3/3 |
| `mutants --seed 0x1` | 11 通りとも期待どおり（前と同じ） |
| `bash scripts/quint-check-specs.sh` | exit 0。`actor_termination.qnt` は 54 passing、20 手・1 万本の探索は違反なし（跡の長さの平均 20.99） |

(b) 各 action と枝が起きるか（`witnesses --seed 0x1`、20 手・1 万本）：

1 回目と同じ値になった（2 回目の取り置きの道は、乱数の探索では起きないため）。`action_killGuardian` 1360 本（13.60%）、
`receive_failGuardianDeciderFailsGoesDown` 64 本、`receive_failFunctionRefDeciderFailsResumes` 83 本（1 回目に、今までの
`receive_failGuardianDeciderFails` を ROOT の 2 つの形に分けた）、`deep_guardianDownWithAnOpenActor` 2296 本（倒れたあと、止まり
きる前）、`deep_guardianDownUnderAFailedStart` 2247 本、`deep_functionRefRoot` 5075 本。再起動の枝は main の版とほぼ同じ（下の (d) の
表）で、`resumeWithCause` は 112（main 238）、`resumeWithoutCause` は 25（42）。届かない枝は前と同じ
（`receive_failGuardianOverBudget`、`sys_createSkipped`、`sys_failedRestartOverBudget`、`deep_keepsARecreateWhileWaitingInRecreation`
が 0。11.13.17 の (b)、#349）。`deep_secondRestartOfOneIncarnation` は 0（main の版は 1）。

(c) 本番との対応：

| モデル | 本番（直したあと） |
|:---|:---|
| `guardianDown` | `Executor` の「`/user` が止まる途中の印」（直す関数と枝の 2）。root と `/system` の印（決め 1）はモデルの外 |
| `stopGuardian` | 「`/user` を止める」（同 7）。`rootChildren` への `Terminate` は、トップレベルの集まりへの `Executor::stop` |
| `rootDecide` の `DEscalate`（ガーディアン） | `inline_decide` の `Decision::DeciderPanicked` の `/user` の枝（同 3）と「ガーディアンの失敗」（同 6） |
| `rootDecide` の `guardianDown` の守り | `inline_decide` の頭の、止まる途中の取り置き（同 3、決め 2） |
| `rootDecide` の `DEscalate`（`fnRoot`） | `inline_decide` の function ref の枝（`:3651-3656`。変えない） |
| `rootDecide` の `DRestart`・`DStop` | `/user` の戦略での判断（同 3、4） |
| `killGuardian` | `deliver`・`deliver_selection` のガーディアンの枝の `Kill`・`PoisonPill`（同 5）。止まる途中は選べない（`not(guardianDown)`）ことが、dead letters に渡すこと（決め 1）に当たる |
| `spawn` の `guardianDown` の守り | 生成の拒否（同 10） |
| `aDownGuardianLeavesNoActor` | 最後のトップレベルが止まったら系の終わりを予約する（同 8、9）の前提。モデルは、全員が閉じたところで終わる |
| `guardianGoesDownOnce`、`noDecisionUnderADownGuardian` | 「`/user` を止める」の冪等と、止まる途中の取り置き（決め 1、2） |
| `GuardianIgnoresFailure`、`GuardianKeepsSpawning`、`DecideUnderADownGuardian` | 本番に無い形（main の形と、muse が踏みうる誤り：生成の拒否の抜け、取り置きの抜け） |

(d) 検査の範囲と見られないもの：

- 範囲は 11.13.17 の (d) と同じ木と予算。ガーディアンが倒れると、全員が閉じたあとは動ける action が無くなり、その跡はそこで
  終わる。そのため `killGuardian` の選び方を 3 通り試した（1 回目、20 手・1 万本、seed `0x1`）：

  | `killGuardian` を選べる時 | 跡の長さの平均 | `killGuardian` を含む跡 | 再起動の枝（`sys_recreateWaits`、`sys_recreatePostRestartFails`、`deep_waitsInCreation`） |
  |:---|:---|:---|:---|
  | いつでも（`rootChildren` が空でなければ） | 9.16（main の版は 21.00） | — | 測っていない |
  | `nondet` の組で絞る | 20.80 | 38.50%（絞っても 37.34% で変わらない。シミュレータは動ける値の組を探す） | 99、42、758 |
  | 送信・停止・失敗の予算を使い切ったあと（**採った**） | 20.96 | 13.60% | 149、90、1027 |
  | （main の版） | 21.00 | — | 145、81、1084 |

  採った形では、`killGuardian` は進行中の再起動や停止とも重なる（予算を使い切っても、`Recreate` や `Terminate` は列に残りうる）。
  ただし、送信や失敗の前の `Kill` は、乱数の探索では起きない。その形は `aKilledGuardianStopsEveryActorTest` が固定する
- 止まる途中の失敗（決め 2）は、乱数の探索では起きない。失敗の予算を使い切ってからでないと `killGuardian` を選べず、decider の
  panic で倒れたときは、ROOT の子は p だけで、p は失敗の答えを待っている（`Create` を待つ子が無い）からである。決まった筋書きの
  `aFailureUnderADownGuardianIsNotDecidedTest` と、負の対照の `decideUnderADownGuardianGoesDownTwiceTest` が固定する
- `resumeWithCause` の枝は main の版の半分ほどになった。原因つきの `Resume` を送るのは function ref の親だけになり、その形は跡の
  半分（`deep_functionRefRoot`）でしか起きないためである
- `underAnAbandonedStart` の除外を外した写しは、20 手・1 万本（seed `0x2`）で `settledMeansResumed` が破れた。`init` の `fnRoot` を
  偽にした写し（ガーディアンだけ）では破れなかった（1 回目。跡の長さの平均 20.92）。除外が要るのは function ref の親の下だけである
- 見られないもの：出るイベント（文、数、順）、dead letters に渡すこととガーディアンごとの印（モデルの印は `/user` の 1 つ）、`stop_all` の中身（`/system` の下を捨てること）、ガーディアンの
  失敗の入口の違い（`Kill`、`PoisonPill`、root、`/system`。モデルは 1 つの `killGuardian` にまとめた）、`/user` の戦略の回数と
  all-for-one（モデルの ROOT の子は p だけ）。これらは T1〜T13 で確かめる
- 探索は抜き取りで、違反が出なかったことは「流した範囲で反例を見なかった」という意味である
- **#336 と合わせたとき**：#336 は main に入った（PR #407、4e56e0a）。この枝に取り込んだ（4fe9f31）ので、`run` は 58 本（正しい形 26、
  負の対照 31、境 1）である。数え方は「46 本の版に、#336 の 4 本（正しい形 2、負の対照 2）と、#335 の 8 本（正しい形 5、負の対照 3）を
  足す」である。取り込みの食い違いは、`.qnt` では `Mode` の並びと末尾の `run` の 2 か所で、`Mode` には `PreRestartPanicAborts`、
  `PreRestartPanicFatal`、`GuardianIgnoresFailure`、`GuardianKeepsSpawning`、`DecideUnderADownGuardian` の 5 つを並べ、末尾の `run`
  は両方を残した（2 回目に c9162b3 で確かめた写しと同じ中身になった）。スクリプトは食い違わなかった。取り込んだあとの検査
  （2026-11-29、quint 0.32.0、seed `0x1`）：`bash scripts/quint-check-specs.sh` は exit 0（58 passing、20 手・1 万本の探索は違反なし、
  跡の長さの平均 20.98）。`controls` は 33 行すべてが期待どおり（負の対照 31 本、境の 1 本、広げた `UntoldEscalation`）。`mutants` は
  11 通りとも期待どおり。`modes --repeat 3` は 30 のモードのうち 25 が 3/3（#336 の 2 つと #335 の `GuardianIgnoresFailure`・
  `GuardianKeepsSpawning` を含む）、5 つが 0/3（`DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、
  `SuspendThePerpetrator`、`DecideUnderADownGuardian`。どれも前と同じ理由で、決まった `run` が見つける）。`witnesses` の #335 の枝は
  前と同じ値（`killGuardian` 1360、`receive_failGuardianDeciderFailsGoesDown` 64、`receive_failFunctionRefDeciderFailsResumes` 83、
  `deep_guardianDownWithAnOpenActor` 2296）で、再起動の枝は #336 の札で panic の有無に分かれた（`sys_recreateWaits` 114 と
  `sys_recreatePreRestartPanicsWaits` 35 の和 149、`sys_recreatePostRestartFails` 59 と `sys_recreatePreRestartPanicsPostRestartFails`
  31 の和 90 は、前の値と同じ）

**#336・#301・#311 との境界**：

- **#336**（`pre_restart` の panic。11.13.20）：std では、境界の port（`ShardBoundary::failure_catcher`、`ChannelBoundary` が
  `UnwindCatcher` を返す）から入る既定の catcher で、トップレベルの `receive` の panic と `/user` の戦略の decider の panic が
  捕まり、上の直した形になる。巻き戻りの道を通るのは、`no_std` の核と test-support の `without_failure_catcher` の系だけである。
  `/user` 宛の `Kill` と `PoisonPill` は panic を通らないので、catcher の有無で形が変わらない。`/user` 宛の `Kill` は、#336 の公開の
  型 `Kill` で照らす（文字列の `"Kill"` は普通のメッセージ）。`/user` はハンドルのままなので `pre_restart` を持たず、トップレベルの
  `pre_restart` の panic は #336 の形（`PreRestartException`、再起動は続く）で、`/user` の失敗にはならない。`.qnt` は #336 と同じ
  `step`、本数、スクリプトを触るので、マージのときに `step` の `any` と本数を合わせる（上の (d)）
- **#301**（`post_restart` の失敗）：#301 で `PostRestartException` が親の判断になると、トップレベルの分は `/user` の戦略が判断する
  （直す関数と枝の 3 の入力がそのまま使われる）。既定なら `ActorInitializationException` の下の型なので `Stop` になる
  （`actor/FaultHandling.scala:219`）。`/user` が止まる途中に届いた分は、決め 2 のとおり取り置いて判断しない
- **#311**（巻き込まれて再起動する兄弟の `sender()`）：#335 は `sender()` に触れない。`/user` の停止の `Terminate` は送り手を
  持たない system message で、#311 の対象の外である。all-for-one の `/user` の戦略で巻き込まれて再起動するトップレベルの
  `sender()` は、ほかの親の all-for-one と同じ道を通るので、#311 の直しがそのまま当たる

#### 11.13.22 #311：`currentMessage` のない時のフックの `sender()` を原典どおりにする（2026-11-29）

[Issue #311](https://github.com/fraktor-io/fraktor-rs/issues/311) の設計である。一時的なずれは、ほかの移植より先に戻す（オーナー決定、
2026-11-28）。fraktor の行は main 4e56e0a のもの（#336 の PR #407 はマージ済み。コードは設計を始めた 69c5f16 と同じで、行も同じ）。
原典の行は Apache Pekko v2.0.0 のもの。2026-11-29 に、別の Opus の敵対的な読み（`review-311-design.md`）、運用担当の決め、2 回目の試作を
入れて書き直した。

**運用担当の決め（2026-11-29）**：

1. 行の題（巻き込まれて再起動する兄弟の `pre_restart`）を越える 2 つも入れる：開始の失敗の書き込み（P2）と、前半と後半のあいだの
   `post_stop`（P5）。どちらも原典どおりにする
2. 既存の 4 件（`supervision_all_for_one_regression.rs` の `:195`・`:295`・`:323`・`:355`）の期待を、原典の期待に書き換える
   （読み手は 4 件とも原典の期待と合うことを確かめた）
3. `pre_start` と `post_restart` も、原典どおり `currentMessage` に従う形（dead letters）にする
4. 子の終了のフック（`executor_value.rs:2453`）も、context に親自身を渡すのをやめ、原典どおり `currentMessage` に従う形にする

**原典の振る舞い**：フックの `sender()` は、そのアクターの `currentMessage` から来る。`preRestart` の `message` も同じ所から来る。

- `sender()`（`ActorCell.scala:615-618`）：`currentMessage` が `null` なら `system.deadLetters`、envelope の送り手が `null` でなければ
  その送り手、`null` なら `deadLetters`
- `message`（`dungeon/FaultHandling.scala:101`）：`currentMessage` が `null` でなければ `Some(currentMessage.message)`、`null` なら
  `None`。`:104` の `aroundPreRestart(cause, optionalMessage)` に渡る
- `currentMessage` に envelope を置くのは、`actor/src/main` の中で 2 か所だけである：`invoke` の頭（`ActorCell.scala:572`。
  `receiveSelection` が入れ子で呼ぶ `:607` も同じ行）と `handleFailure` の頭（`dungeon/FaultHandling.scala:306`、
  `Envelope(f, f.child, system)`。表に無い子や古い子の `Failed` でも、表を引く `:307` より前に置く）。ほかに `Timers.scala:60` と
  `dungeon/DeathWatch.scala:88` が、`invoke` の中で envelope の `message` だけを差し替える（送り手は変えない）
- `null` に戻すのは `invoke` の成功（`ActorCell.scala:578`）と `clearActorFields`（`:738`）だけである。`clearActorFields` を呼ぶのは
  4 か所：再起動の前半の `finally`（`dungeon/FaultHandling.scala:110`）、後半の失敗（`:300`）、`finishTerminate`（`:273`）、開始の失敗の
  `failActor`（`ActorCell.scala:662-666`。`_actor ne null` のとき、つまり構築子のあとの `preStart` が投げたときだけ呼ぶ。構築子が
  投げたときは呼ばないが、そのときの `currentMessage` は新しいセルでも `finishCreate`（`dungeon/FaultHandling.scala:171-178`）の
  やり直しでも `null` なので、振る舞いは同じである）
- system message の処理（`ActorCell.scala:490-555`）は、`handleFailure` のほかは `currentMessage` に触れない。`Recreate` は送り手を
  持たない（`dungeon/Dispatch.scala:161-162`）
- all-for-one の兄弟：`AllForOneStrategy.processFailure`（`actor/FaultHandling.scala:554-567`）が子ごとに `restartChild`（`:447-451`）を
  呼び、`c.restart(cause)` が `Recreate(cause)` を送る。兄弟は `systemInvoke`（`ActorCell.scala:535`）から `faultRecreate` に入り、自分の
  `currentMessage` に残っているものを見る。親の後半で再起動される生き残り（`dungeon/FaultHandling.scala:293-294`）も同じ道である
- 子の終了のフック：`handleChildTerminated`（`dungeon/FaultHandling.scala:327-340`）は、cell そのもの（`this`）を context として
  `supervisorStrategy.handleChildTerminated` に渡す（`:335`）。そのため、フックの `sender()` は親の `currentMessage` に従う
- unwatch で取り消された `Terminated`：`unwatch` は `terminatedQueued` から外す（`dungeon/DeathWatch.scala:68-80`）が、自分宛ての
  `Terminated` の envelope は mailbox に残る。それは `invoke` を通り（`:572` で `currentMessage` に置く）、`autoReceiveMessage` の
  `receivedTerminated`（`dungeon/DeathWatch.scala:82-94`）が何もせず、`:578` で `null` に戻る
- 取り置き（`dispatch/sysmsg/SystemMessage.scala:231・236・241・247・274-277`）：`Failed` は suspend 中も子を待つ間も取り置く。
  `Recreate`・`Suspend`・`Resume` は子を待つ間だけ取り置く。`Terminate` は取り置かない。fraktor の `should_stash`
  （`executor_value.rs:2173-2185`）は同じである

場面ごとの原典の値（読みの 2 の表を、この直しの範囲で並べ直した）：

| 場面 | 原典の `currentMessage` | `sender()` | `preRestart` の `message` | 原典の行 |
|:---|:---|:---|:---|:---|
| 張本人の `preRestart`（`receive` の失敗） | 失敗した envelope | その送り手 | `Some(msg)` | `ActorCell.scala:572`、`dungeon/FaultHandling.scala:101・104` |
| 張本人の `preRestart`（`Kill`） | `Kill` の envelope | `Kill` の送り手 | `Some(Kill)` | `ActorCell.scala:572・594` |
| `Failed` を判断した親の `preRestart`（escalation。11.13.20 の 8） | `Envelope(Failed, 子)` | 子 | `Some(Failed)` | `dungeon/FaultHandling.scala:306` |
| **巻き込まれた兄弟・生き残りの `preRestart`**（一度も受けていないか、最後の受信が成功した） | `null` | **`deadLetters`** | **`None`** | `ActorCell.scala:578`、`actor/FaultHandling.scala:563`、`dungeon/FaultHandling.scala:293-294` |
| 自分も失敗して再起動したあと、何も受けずにまた巻き込まれた兄弟 | `null`（`:110` で消えている） | `deadLetters` | `None` | `dungeon/FaultHandling.scala:110` |
| 兄弟で、自分の子の `Failed` を判断したあと受けていない | `Envelope(Failed, 孫)` | 孫 | `Some(Failed)` | `dungeon/FaultHandling.scala:306` |
| 兄弟で、自分も失敗していて、親がまだ判断していない | 自分の失敗した envelope | その送り手 | `Some(msg)` | `ActorCell.scala:572` |
| 開始をやり直した子が、受ける前に巻き込まれる | `null` | `deadLetters` | `None` | `ActorCell.scala:662-666`、`dungeon/FaultHandling.scala:171-178` |
| 開始に失敗した張本人 | — | `preRestart` は回らない（`faultCreate` へ） | — | `dungeon/FaultHandling.scala:93-96` |
| `preStart`（最初の開始。親の `receive` の中で作られた子も同じ） | `null`（子の `Create` は子の system message で、子の最初の仕事） | `deadLetters` | — | `ActorCell.scala:661-676`・`:490-555` |
| `preStart`（開始のやり直し） | `null` | `deadLetters` | — | `dungeon/FaultHandling.scala:171-178` |
| `postRestart`（既定が呼ぶ `preStart` も） | `null`（`:110` のあと。子を待つ間は `Failed` を取り置くので置き直されない） | `deadLetters` | — | `dungeon/FaultHandling.scala:110・288`、`Actor.scala:645-647` |
| `postStop`（ふつうの停止） | `null` | `deadLetters` | — | `ActorCell.scala:578`、`dungeon/FaultHandling.scala:254` |
| `postStop`（失敗のあと Stop と判断された張本人） | 失敗した envelope | その送り手 | — | `dungeon/FaultHandling.scala:254` |
| `postStop`（子の `Failed` を判断したあと受けずに止まる親） | `Envelope(Failed, 子)` | 子 | — | `dungeon/FaultHandling.scala:306・254` |
| `postStop`（既定の `preRestart` の中） | `preRestart` と同じ | `preRestart` と同じ | — | `Actor.scala:627-633` |
| `postStop`（前半のあと、子を待つ間に止まる古い個体） | `null`（`:110`） | `deadLetters` | — | `dungeon/FaultHandling.scala:110・254` |
| `postStop`（開始をやり直した子が、受ける前に止まる） | `null` | `deadLetters` | — | `ActorCell.scala:662-666`、`dungeon/FaultHandling.scala:254` |
| `postStop`（取り消された `Terminated` のあとに止まる） | `null`（`:578`） | `deadLetters` | — | `dungeon/DeathWatch.scala:68-94`、`ActorCell.scala:572・578` |
| 子の終了のフック | 親のもの | 親の `currentMessage` に従う（Stop と判断した直後なら子、最後の受信が成功していれば `deadLetters`） | — | `dungeon/FaultHandling.scala:306・335` |

規則は「兄弟なら `deadLetters`」ではなく、「`currentMessage` に残っているもの」である。上の表の 6・7 行目のように、兄弟でも
`deadLetters` にならないことがある。

原典のテストで、兄弟の `preRestart` の `sender()` や `message`、`preStart`・`postRestart`・子の終了のフックの `sender()` を確かめるものは
無い。読んだ範囲：`actor-tests` と `testkit` で `preRestart` を上書きする 21 か所（`SupervisorSpec.scala:249・430・479`、
`ActorSystemSpec.scala:60`、`UidClashTest.scala:67`、`ActorWithStashSpec.scala:171`、`ActorRefSpec.scala:453`、
`FSMTransitionSpec.scala:53`、`TimerSpec.scala:56・105・332`、`ActorLifeCycleSpec.scala:56`、`AbstractActorPreRestartFinalSpec.scala:45・65`、
`SupervisorHierarchySpec.scala:57・196・461`、`Supervisor.scala:26`、`TestActorRefSpec.scala:207`、`SupervisorTreeSpec.scala:36`、
`Ticket669Spec.scala:69`）。`message` を読む `ActorSystemSpec.scala:62`、`TimerSpec.scala:333`、`AbstractActorPreRestartFinalSpec` は、
どれも失敗した張本人の `message` である。`def preStart`・`def postRestart` の中で `sender()` を読む原典のテストも、読み手の `git grep`
の範囲で無かった。期待は上の原典の行から組み立てる。fraktor の当該のテスト（`supervision_all_for_one_regression.rs`）は、冒頭
（`:17-21`）で自分を移植でない回帰テストと名乗っている。

**fraktor の今**（main 4e56e0a）：

原典の `currentMessage` に当たるのは、`ActorCell` の 2 つの欄 `failed_sender` と `failed_message_type`（`actor_cell.rs:49-50`、
読み書きは `:272-295`）である。

| 所 | 行（`executor_value.rs`） | `failed_sender` | `failed_message_type` | 原典 |
|:---|:---|:---|:---|:---|
| `invoke` の頭 | `:3068-3069` | `None` | `None` | `ActorCell.scala:572`（成功なら `:578` で `null`） |
| **取り消された `Terminated` の早い `return`** | **`:3055-3064`**（`:3068` より前） | **触れない** | **触れない** | `invoke` を通り `:578` で `null` |
| `Kill` | `:3109-3110` | `Kill` の送り手 | `Kill` | `ActorCell.scala:572・594` |
| `receive` の失敗 | `:3144-3145` | 失敗したメッセージの送り手 | その型（`:3136` で取る） | `ActorCell.scala:572` のまま |
| `handle_failed` の頭 | `:3640-3641` | 子 | `Failure` | `dungeon/FaultHandling.scala:306` |
| **開始の失敗**（`create_now`） | **`:2244`** | **自分自身** | **書かない** | `ActorCell.scala:662-666`（`null`） |
| **後半の頭**（`finish_recreate`） | **`:4134-4135`** | `None` | `None` | **前半の終わり**（`dungeon/FaultHandling.scala:110`） |

フックに渡す context の送り手：

| フック | 行 | 渡すもの | 原典 |
|:---|:---|:---|:---|
| `pre_restart`（`fault_recreate`） | `:4066` | 記録、無ければ **自分自身** | 記録、無ければ `deadLetters` |
| `post_stop`（`finish_terminate` から `run_post_stop`） | `:2339`、`:2483-2485` | 記録、無ければ dead letters | 同じ |
| `pre_start`（`create_now`） | `:2227` | **いつも自分自身** | `deadLetters` |
| `post_restart`（`finish_recreate`。既定が呼ぶ `pre_start` も） | `:4141` | **いつも自分自身** | `deadLetters` |
| 子の終了のフック（`run_child_terminated_hook`） | `:2453` | **いつも親自身** | 親の記録、無ければ `deadLetters` |
| `receive` | `actor_cell.rs:175` | envelope の送り手 | 同じ |

テストの外で `ActorContext::new(` を呼ぶのは 7 か所で、自分自身を渡すのは `:2227`・`:4141`・`:2453` の 3 か所である（読み手の
`git grep`）。既定の `pre_restart`（`actor_trait.rs:76-79`）は自分の context のまま `post_stop_with_context` を呼ぶので、兄弟の既定の
`pre_restart` の中の `post_stop` も同じ送り手を見る（原典の既定の `preRestart` の `postStop()` と同じ）。

実測（2026-11-29。使い捨ての worktree に試作のテストを置いて実行し、worktree ごと消した。P1〜P5 は 69c5f16、S1・S4・PS・H・H2・G1 は
main 4e56e0a。コードは同じ。S1・S4 の形は読み手の実測と同じで、値も合った。読み手の S2 は流していない。近いのは H2）：

| # | 筋書き | 今 | 原典 |
|:---|:---|:---|:---|
| P1 | `all_for_one(3)` の下の `a`・`b`。`b` は通常のメッセージに答えたあと、`a` が `receive` で失敗 | `a` は送り手、`b` は **`b` 自身** | `a` は送り手、`b` は DL |
| P2 | `all_for_one(5)` の下の `y`・`x`。`x` は 1 回目の開始に失敗してやり直す。`x` に何も送らずに `y` が失敗 | `x` の `pre_restart` は **`x` 自身**（`:2244`） | DL |
| P3（対照） | P1 の `b` が自分の子 `g` を作り、`g` が失敗し、`b` が Restart と判断する。`b` に何も送らずに `a` が失敗 | `b` は `g` | `g` |
| P4 | `one_for_one(3)` の下の `p` とその子 `c`（`c` は通常のメッセージに答え済み）。`p` の `pre_restart` は子を止めない。`p` が失敗 | `c` は **`c` 自身** | DL |
| P5 | `one_for_one(3)` の下の `c`。`c` の `pre_restart` は `sender()` を記録し、自分の子を止め、自分を止める。`c` が失敗 | `pre_restart` は送り手、`post_stop` は **送り手** | `pre_restart` は送り手、`post_stop` は DL。`post_restart` は無い（fraktor も無い） |
| S1 | `all_for_one(5)`、decider は Initialization なら Restart、ほかは Stop。`x` は 1 回目の開始に失敗してやり直す。`x` に何も送らずに `y` が失敗し、全員が止まる | `x` の `pre_start` は 2 回とも **`x` 自身**、`post_stop` も **`x` 自身**（`:2244` を `:2339` が読む）。`y` の `pre_start` は 2 回とも **`y` 自身**（2 回目は開始の失敗の Restart で巻き込まれたときの既定の `post_restart`）、`post_stop` は送り手 | `x` の `preStart` 2 回と `postStop`、`y` の `preStart` 2 回は DL。`y` の `postStop` は送り手 |
| S4 | `all_for_one(5)` の下の `a`・`b`（どちらも `post_restart` を上書きして記録する）。`b` が失敗して再起動する。`b` に何も送らずに `a` が失敗する。`b` の 2 回目の `pre_restart` は panic する | `b` の `pre_restart` は送り手、**`b` 自身**。`b` の `post_restart` は 2 回とも **`b` 自身**。`PreRestartException` の文の末尾は `None)` | `b` の `preRestart` は送り手、DL。`postRestart` は 2 回とも DL。文の末尾は `None)` |
| PS | `one_for_one(3)` の親が ask の `Props` で子 `c` を作る（`c` の `pre_start` を記録）。`c` が失敗し、既定の `post_restart` が `pre_start` を呼ぶ | 2 回とも **`c` 自身** | 2 回とも DL |
| H（A2 を含む） | 親 P は ask の `Props` で子 C を作って watch する。戦略は Stop で、子の終了のフックが `sender()` を記録して C を unwatch する（待っている `Terminated(C)` が取り消される）。C が失敗する。そのあと P を止める | フックは **P 自身**、P の `post_stop` は **C**（`:3055-3064` の早い `return` で記録が残る） | フックは C（`:306` の envelope）、P の `postStop` は DL（取り消された `Terminated` の `invoke` の `:578`） |
| H2 | 子の終了のフックが `sender()` を記録する親が、ask の `Props` で子を作る。`system.stop` で子を止める | フックは **P 自身** | DL |
| G1 | P3 の `b` が `g` を判断したあと、通常のメッセージに 1 回答える。そのあと `a` が失敗 | `b` は **`b` 自身**（記録は `invoke` の頭で消えるが、`:4066` のフォールバックが自分自身を返す） | DL |

**直した形**：

1. **失敗したメッセージの記録を 1 つにする**。`ActorCell` の 2 つの欄を `failed_message: Option<FailedMessage>` にまとめる。
   `FailedMessage { sender: ActorRef, message_type: &'static str }` は `pub(crate)` で、新しいファイル `kernel/executor/failed_message.rs`
   に置く（`executor.rs` に `mod` と `pub(crate) use` を足す）。原典の `currentMessage`（envelope 1 つ）に当たる。送り手と型は 1 つの値
   なので、片方だけ書く・片方だけ残すことが書けなくなる（今の `:2244` がそれである）。送り手の無い envelope（原典の
   `msg.sender eq null`）は、fraktor では送り手が dead letters の envelope なので、`sender` の欄で表せる
2. **書く所は今の 3 つ**：`Kill`（`:3109-3110`）、`receive` の失敗（`:3144-3145`）、`handle_failed` の頭（`:3640-3641`）。位置は変えない
3. **開始の失敗では書かない**（`:2244` を消す。決めの 1）。開始に失敗したセルは `behavior` が `None` なので、`pre_restart` も
   `post_stop` も回らず（`actor_cell.rs:195-199`・`:234-238`）、`fault_recreate` は `fault_create` に回る（`:4055-4058`）。今の `:2244` が
   効くのは、開始をやり直したあと、通常のメッセージを受ける前に巻き込まれる（P2 の `pre_restart`）か止まる（S1 の `post_stop`）とき
   で、どちらも原典と違う
4. **消す所は `invoke` の頭と前半の終わり**：
   - `invoke` の頭の消しを、取り消された `Terminated` の早い `return`（`:3055-3064`）より前、`envelope.into_message()` の直後に移す
     （原典では取り消された `Terminated` も `invoke` を通り、`:578` で `null` になる。H）。通常の envelope を取り出すのは
     `Mailbox::process_mailbox`（`dispatch/mailbox.rs:414-416`）だけで、取り出したものはすべて `invoke` に渡る。`invoke` の中で消しより
     前に抜けるのは、この取り消された `Terminated` の枝だけである（テストの probe、`Kill`、`PoisonPill` の枝は消しのあと）
   - 前半の終わり：`fault_recreate` の `PreRestartException` を出したあと（`:4093` の後ろ、`:4096` の `restore_stack` の前）。原典の
     `:110` と同じ時点である（決めの 1。P5）
   - 後半の頭の消し（`:4134-4135`）はやめる。`finish_recreate` を呼ぶのは `:2422`（子を待ち終えた `handle_child_terminated`）と
     `:4103`（`fault_recreate` の中）だけで、`Recreation` で待つ形にするのは `:4100` だけなので、後半はいつも前半の終わりを通った
     あとに走る。前半と後半の間に走るのは子の終了のフック（`:2453`）と `Terminate`（P5）だけで、どちらも記録を書かない
5. **`pre_restart` の送り手は、記録が無ければ dead letters**（`:4066` を `self.dead_letters()` にする）。`run_post_stop`（`:2485`）と
   同じになる
6. **`pre_start` と `post_restart` の送り手は dead letters**（決めの 3）：`create_now` の `:2227` と `finish_recreate` の `:4141` で、
   context に `self.dead_letters()` を渡す。記録は読まない：`create_now` の時点で記録はいつも空で（新しいセルか、`:2244` を消した
   あとの開始のやり直し）、`finish_recreate` の時点でも前半の終わりで消えているので、原典の `null` と同じになる
7. **子の終了のフックの送り手は親の記録、無ければ dead letters**（決めの 4）：`run_child_terminated_hook` の `:2453` で、
   `cell.failed_sender().unwrap_or_else(|| self.dead_letters())` を渡す（`cell` は親のセル）。Stop と判断した直後は子、最後の受信が
   成功していれば dead letters になる（H、H2）

直したあとの実測（試作の V5。下の比べ）：上の表の「原典」の列と、11 の筋書きすべてで合った。

**公開 API**：変わらない（`FailedMessage` も `ActorCell` の読み書きも `pub(crate)`）。振る舞いが変わる所は、上の実測の表で
「今」が太字の所である。PR の本文に入れる文：

```text
振る舞いの変更（原典 Apache Pekko v2.0.0 の `currentMessage` に合わせた。`ActorCell.scala:615-618`）：
- all-for-one で巻き込まれて再起動する兄弟と、親の再起動のあとに再起動される生き残りの `pre_restart` で、`sender()` が自分自身ではなく dead letters になった。既定の `pre_restart` が呼ぶ `post_stop` も同じ。自分の子の失敗を判断したあと、または自分も失敗したあとに巻き込まれた場合は、原典どおりその送り手（子、または失敗したメッセージの送り手）のままである。
- `pre_start`（最初の開始も、開始のやり直しも）と `post_restart`（既定の `post_restart` が呼ぶ `pre_start` も）で、`sender()` が自分自身ではなく dead letters になった（`ActorCell.scala:661-676`、`dungeon/FaultHandling.scala:110・288`）。
- 子の終了のフック（`SupervisorStrategy::with_child_terminated`）で、`sender()` が親自身ではなく、親が最後に処理していたメッセージの送り手（子の失敗を判断した直後なら子、最後の受信が成功していれば dead letters）になった（`dungeon/FaultHandling.scala:335`）。
- 開始をやり直した子が、通常のメッセージを受ける前に巻き込まれるか止まるとき、`pre_restart` と `post_stop` の `sender()` が自分自身ではなく dead letters になった（`ActorCell.scala:662-666`）。
- 再起動の前半のあと、子を待つ間に止まったアクターの `post_stop` で、`sender()` が dead letters になった（`dungeon/FaultHandling.scala:110`）。
- 子の失敗を判断したあと、unwatch で取り消された `Terminated` だけを受けて止まったアクターの `post_stop` で、`sender()` が dead letters になった（`dungeon/DeathWatch.scala:82-94`、`ActorCell.scala:578`）。
```

**比べた案**（2026-11-29、使い捨ての worktree で試作し、worktree ごと消した。全体は `cargo test --workspace --all-features
--no-fail-fast`。DL は dead letters）：

| 案 | 中身 | P1 | P2 | P3 | P4 | P5 | S1・S4・PS・H・H2 | 全体 |
|:---|:---|:---|:---|:---|:---|:---|:---|:---|
| 今 | — | 自分 | 自分 | `g` | 自分 | 送り手 | すべて red | — |
| V1 | `:4066` のフォールバックだけ | DL | **自分** | `g` | DL | 送り手 | 流していない | 流していない |
| V2 | V1 ＋ `:2244` を消す | DL | DL | `g` | DL | 送り手 | 流していない | 流していない（V3 と振る舞いが同じ） |
| V3 | V2 ＋ 2 つの欄を `FailedMessage` 1 つにまとめる | DL | DL | `g` | DL | **送り手** | 流していない | 153 本の binary、1767 件が通り、落ちたのは既存の 4 件 |
| V4 | V3 ＋ 消す所を後半の頭から前半の終わりに移す | DL | DL | `g` | DL | DL | 流していない | 153 本、1768 件、落ちたのは同じ 4 件 |
| **V5（採る）** | V4 ＋ `:2227`・`:4141` を DL、`:2453` を記録、`invoke` の頭の消しを早い `return` の前に | DL | DL | `g` | DL | DL | すべて原典どおり | 154 本、1773 件（試作の 10 件を含む。G1 はそのあとで、V5 と変異と 4e56e0a で別に流した）、落ちたのは同じ 4 件。`cargo check -p fraktor-actor --no-default-features` が通る。`tools/syn-check` は `crates/actor/bundle/src` で違反 0 |

V5 の消しを守るテストを、変異で確かめた（V5 から 1 か所ずつ外して試作のテストを流した）：

| 変異 | 落ちた試作のテスト |
|:---|:---|
| M1：`invoke` の頭の消しを外す | G1、H |
| M2：前半の終わりの消しを外す | P5、S4 |
| M3：`invoke` の頭の消しを今の位置（早い `return` のあと）に戻す | 試作では当て損ねた。今の main で H が red（P の `post_stop` が C）で、H の筋書きには再起動が無いので、ほかの直しの有無に関わらず、この位置だけで決まる |

- V1 は P2 を残す。V2 と V3 は振る舞いが同じで、V3 を採るのは送り手と型の寿命が型でそろうからである
- 落ちた 4 件（どれも兄弟の `sender()` を自分自身と固定していたもの）：`supervision_all_for_one_regression.rs` の `:195`、`:298`
  （期待は `:293-297`）、`:323`、`:355`。R1〜R4 で原典の期待に書き換える（決めの 2）
- `pre_start`・`post_restart`・子の終了のフックを固定している既存のテストは無かった（V5 で落ちたのは同じ 4 件だけ）

**Quint**：採らない。`actor_termination.qnt` は `sender()` も `currentMessage` も状態に持たない。この直しは、どちらの半分が走るか、
子を待つか、`fatal`（`FailedFatally`）を立てるか、`post_stop` を何回回すか、子の終了のフックが走るかを変えず、フックが読む値だけを
変える。P5 と S1・S4 でも、走るフックとその順は直す前と同じである。そのため (a)〜(d) は当たらない。記録の寿命は直した形の 1 で型にし
（片方だけの書き込みが書けない）、書く所と消す所はテストの R1〜R17 と上の変異で確かめる。`.qnt` と `scripts/quint-check-specs.sh` には
触れていない。

**#336・#301・#335・#396・#400・#402・#405・#413 との境界**：

- **#336**（PR #407、4e56e0a でマージ済み）：#336 が足した型の欄（11.13.20 の直す関数と枝の 5）を、送り手と 1 つの記録にまとめ、
  消す所を変える（直した形の 4）。11.13.20 の 8 と直す関数と枝の 5 の「消す所」は、この節の直した形の 4 に置き換わる。
  `PreRestartException` の文の型は、前半の中で消す前に読むので変わらない（11.13.20 の T4 の兄弟の `None` もそのまま）
- **#301**（`post_restart` の失敗）：前半の終わりで消すので、#301 で `post_restart` の失敗を `handle_invoke_failure` に回しても、記録は
  もう `None` である。原典の `:300` の消しに当たるものは足さなくてよい。Stop で新しい個体の `post_stop` を回す形にしたとき、その
  `sender()` は dead letters で原典（`:300・254`）と合う。`pre_start`・`post_restart` を dead letters にすることは、#301 の失敗の扱いと
  干渉しない。2 度目の `fault_recreate` で `pre_restart` を飛ばす形（`dungeon/FaultHandling.scala:104`）は #301 の範囲のまま
- **#335・#396**：`/user` の停止の `Terminate` は送り手を持たず、記録に触れない。#396（`/user` の戦略の子の終了のフックが回らない）を
  直してフックが回るようになると、そのフックの `sender()` は直した形の 7 の決まり（`/user` の記録、無ければ dead letters）に従う
- **#400**（既定の `pre_restart` の unwatch）：既定の `pre_restart` が子を unwatch するようになると、取り消された `Terminated` が今より
  多く届く。それは直した形の 4 の 1 つ目で `invoke` の頭として消すので、記録は原典どおり消える。R4 の 1 件目（既定の `pre_restart` が
  呼ぶ `post_stop`）は、#400 の前もあとも dead letters である
- **#402**（`pre_restart` のメッセージの引数）：`pre_restart` に渡す `message` の寿命は `FailedMessage` の寿命になる（兄弟・生き残り・
  開始をやり直した子は `None`、上の場面の表の 6・7 行目は `Some`）。escalation で原典が渡すのは system message の `Failed`
  （`Some(Failed(...))`）なので、#402 でメッセージそのものを渡すなら、crate の中の `Failure` を公開するか、別の型が要る。#402 の形は
  ここでは決めない
- **#405**：記録の寿命との干渉は無い。R1〜R17 は `Status.Failure` を使わない
- **#413**：1 は #311 に入れる（下の「#413 の 1 との関係」）。2（子の終了のフックの `cause_type`）は同じ `run_child_terminated_hook` の
  別の枝で、直した形の 7 と同じ関数を触るので、マージのときに行を確かめる。3（doc）は #311 と重ならない

**読み（`review-311-design.md`）の採否**：

| 項目 | 採否 | 入れた所、または採らない理由 |
|:---|:---|:---|
| A1 `:2244` が `post_stop` にも出る（S1） | 採る | 直した形の 3、R9、PR の本文 |
| A2 取り消された `Terminated` の早い `return` | 採る | 原典の行（`dungeon/DeathWatch.scala:68-94`、`ActorCell.scala:572・578`）で確かめ、試作 H で実測した。直した形の 4、R16、PR の本文 |
| A3 R2 の `:248` のコメント | 採る | R2b（`dungeon/FaultHandling.scala:254`）。R2 の `:321` は `:101,104` |
| A4 `failActor` は `_actor ne null` のときだけ | 採る | 「原典の振る舞い」の箇条（振る舞いは同じことも書いた） |
| A5 読んだ原典のテストの範囲 | 採る | 21 か所を並べた |
| B1 #407 はマージ済み | 採る | 冒頭と #336 の境界 |
| B2 11.13.20 の行番号 | 採る | 11.13.20 に 4e56e0a の行の追記を足した。11.13.20 のほかの行は、直す前の e683bd2 を書いた記録として残す |
| B3 運用担当の決めより前の形の 7 か所 | 採る | 決めを冒頭に書き、「#311 の外の差」の段落を消して直した形の 6・7 にし、R1〜R4 の「確認のあと」を消した |
| B4 差の一覧の #311 の行 | 採る | 末尾の閉じる行（`:4066`、`pre_start`・`post_restart`・子の終了のフック・`post_stop` の道を入れた） |
| 2 場面の表 | 採る | 「原典の振る舞い」の場面の表 |
| 3 既存の 4 件 | 採る | R1〜R4（決めの 2） |
| E1 #413 の 1 | 採る | 「#413 の 1 との関係」、R10・R11 |
| E2 #413 の 2 と子の終了のフック | 採る | 決めの 4 で直した形の 7。#413 の 2 は境界に書いた |
| E3 #301 | 採る | 境界の #301 |
| E4 #335・#396 | 採る | 境界の #335・#396 |
| E5 #400 | 採る | 境界の #400 |
| E6 #402 | 採る | 境界の #402（`Failure` を公開するか別の型が要ること） |
| E7 #405 | 採る | 境界の #405。#413 の 1 の DieReply の形は、R11 が `"boom"` の失敗を使わない形（`g` の判断と ask）なので影響しない |
| E8 rustdoc | 採る | 直す関数と枝の 9 |
| E9 設計の文書の古い所 | 採る | B3 と同じ |
| T1 `pre_start`・`post_restart` の R | 採る | R12〜R15 |
| T2 `:2244` から `post_stop` | 採る | R9 |
| T3 R2 のコメント | 採る | R2・R2b |
| T4 前半の終わりの消しを `pre_restart` の側で守る | 採る | R10（`pre_restart` の側）と R8（位置）。#413 の 1 と 1 つにした |
| T5 子の終了のフック | 採る | R16・R17 |
| T6 取り消された `Terminated` | 採る | R16（P の `post_stop`） |
| N1 子の終了のフックの `sender()` | 採る | 直した形の 7（決めの 4） |
| N2 取り消された `Terminated` で記録が消えない | 採る | 直した形の 4 |
| N3 開始をやり直した子の `post_stop` | 採る | 直した形の 3 |
| N4 `pre_start`・`post_restart` | 採る | 直した形の 6（決めの 3） |
| 調べていない端：タイマーで送られた `Kill` の `message` | 採らない（#311 の外） | 原典では `Timers.scala:56` の `autoReceiveMessage(Envelope(m, self, …))` で `currentMessage` がタイマーの envelope のまま残り、`preRestart` の `message` が `TimerMsg` になる（読み手の読み）。そのときの `sender()` は、タイマーの envelope の送り手で決まるが、確かめていない。fraktor のタイマーは `Kill` を dead letters を送り手にして送る（`executor_value.rs:1182-1185`・`:1358-1361`）。`message` の型の欄は #336 と #402 の話で、送り手は原典の行を確かめてからでないと比べられないので、ここでは直さない。報告した |

**新しく見つけた差**：2 回目の試作と読みの範囲では、#311 に入れたもののほかに、一覧に無い差は見つからなかった。上の表の最後の行
（タイマーで送られた `Kill` の `message`）は、原典の行だけ読み、fraktor では確かめていない。

`docs/pekko-differences.md` の #311 の行（main の `:30`）は、コードが入ったら閉じる（この節では書き換えない）。閉じるときの行：

```text
| 一時的（原典どおりに戻す） | `currentMessage` のない時のフックの sender（巻き込まれて再起動する兄弟の `pre_restart` ほか） | `ActorCell.scala:572・578・615-618・661-676・662-666`、`dungeon/FaultHandling.scala:101・104・110・254・288・306・335`、`dungeon/DeathWatch.scala:82-94` | 直した。フックは原典の `currentMessage` に当たる 1 つの記録（送り手と型）を見て、無ければ dead letters を見る。対象は巻き込まれた兄弟と生き残りの `pre_restart`、`pre_start`、`post_restart`、子の終了のフック、開始をやり直した子と子を待つ間に止まった個体の `post_stop`。記録は開始の失敗では書かず、`invoke` の頭（取り消された `Terminated` も含む）と再起動の前半の終わりで消す（設計 11.13.22） | #311 | #311 の PR | closed |
```

**テストの担当（Sonnet）への申し送り**：置き場は `crates/actor/bundle/tests/supervision_all_for_one_regression.rs`（冒頭で「失敗した
メッセージの送り手を lifecycle hook から隔てること」を固定すると名乗っている）。all-for-one でない R6・R8・R12〜R17 も、同じ送り手の
決まりを固定するのでここに置く（冒頭のコメントの一文に、`pre_start`・`post_restart`・子の終了のフックを足す）。dead letters の path は
`spec.system().dead_letters().path().to_string()` から取る（字で書かない。原典の `deadLetters` の path は `/deadLetters`、試作では
`pekko://<系>/deadLetters`）。兄弟どうしの順は原典が名前の順、fraktor が挿入の順で違う（差の一覧の「all-for-one で子を回す順」）
ので、記録は path とフックの名前ごとに引いて比べ、兄弟をまたぐ順に頼らない。同じアクターの中の順は原典の順で比べる。
`PreRestartException` の文は `pre_restart_exception_spec.rs:118-126` の `pre_restart_text` と同じく `type_name` から組み立てる。

| # | 入力 | 期待（原典） | 今（4e56e0a） |
|:---|:---|:---|:---|
| R1 | 既存 `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender` | `:195` を `(sibling, DL)` にする。`:196` の張本人は送り手のまま | red |
| R2 | 既存 `kill_restarts_all_siblings_when_permitted_and_stops_them_when_exhausted` | `:323` を `(second, DL)` にする。`:322` の張本人は `Kill` の送り手のまま。`:321` のコメントの原典の行を `ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:101,104` に直す | red |
| R2b | 既存 `kill_stops_all_siblings_and_cannot_bypass_a_zero_restart_limit` のコメント（`:248`。期待は変えない） | このテストは `post_stop` を見るので、コメントの原典の行を `ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:254` に直す（issue の 1 件目のコメントの「101・104」は `:321` の側に当たる） | green（コメントだけ） |
| R3 | 既存 `initialization_retry_creates_the_failed_child_and_restarts_its_sibling` | `:355` を `vec![(sibling, DL)]` にする | red |
| R4 | 既存 `initialization_failure_stops_all_siblings_and_obeys_restart_permission` | `restart == true` の `:295` を `(sibling, DL)` にする。2 件とも DL（1 件目は既定の `pre_restart` が呼ぶ `post_stop`、2 件目は止まるときの `post_stop`）。`restart == false` は今のまま | red |
| R5 | 上の P2 | `x` の `pre_restart` が DL | red |
| R6 | 上の P4（`c` は通常のメッセージに答え済み。`p` の `pre_restart` は子を止めない上書き） | `c` の `pre_restart` が DL、`p` は送り手 | red |
| R7（対照） | 上の P3 | `b` の `pre_restart` が `g`。いつも DL にする誤った直しで落ちる | green（直したあとも） |
| R8 | 上の P5 | 記録は順に `pre_restart`＝送り手、`post_stop`＝DL の 2 件だけ（`post_restart` は無い）。`run_until_idle()` のあと、`spec.terminate()` の前に `is_actor_terminated(&c)` が真。前半の終わりの消しの位置を守る（M2） | red |
| R9 | 上の S1 | `x` の `post_stop` が DL（`:2244` の道。`ActorCell.scala:662-666`、`dungeon/FaultHandling.scala:254`）。`y` の `post_stop` は `y` を失敗させた送り手 | red |
| R10 | 上の S4 | `b` の `pre_restart` は順に送り手、DL。2 回目の `pre_restart` の panic の `PreRestartException` はちょうど 1 件で、文は `pre_restart_text(&b, type_name::<&str>(), None)`。再起動のあとに記録が消えていることを `pre_restart` の側で守る（M2） | red（2 回目が `b` 自身） |
| R11 | 上の G1 | `b` の `pre_restart` が DL。直したあとは `invoke` の頭の消しを守る（M1）。#413 の 1 の代わり（下の「#413 の 1 との関係」） | red（`b` 自身） |
| R12 | 上の PS の 1 回目：親が ask の `Props` を処理する中で子を作る（`receive` の送り手は ask の一時の ref、`context.self_ref()` は親） | 子の `pre_start` が DL（親でも、ask の一時の ref でもない） | red（子自身） |
| R13 | 上の S1 の `pre_start` | `x` の `pre_start` は 2 回とも DL（1 回目、開始のやり直し）。`y` の `pre_start` も 2 回とも DL（2 回目は開始の失敗の Restart で巻き込まれたときの既定の `post_restart`） | red |
| R14 | 上の S4 の `post_restart`（上書きして記録する） | `b` の `post_restart` は 2 回とも DL | red |
| R15 | 上の PS の 2 回目：既定の `post_restart` が呼ぶ `pre_start` | DL | red |
| R16 | 上の H | フックの `sender()` が C（ちょうど 1 回）。そのあとの P の `post_stop` が DL（取り消された `Terminated` の消し。M1、M3） | red（フックは P、`post_stop` は C） |
| R17 | 上の H2 | フックの `sender()` が DL | red（P 自身） |

R1〜R4 は既存のテストの期待の書き換えである（決めの 2）。R1〜R6・R8〜R17 は今の main でコンパイルでき、実行で落ちる
（試作で確かめた。R2b はコメントだけ）。R7 は今も通り、直したあとも通る。張本人の `sender()`（`ticket669_spec.rs`）、`Kill` の
張本人、escalation の親（11.13.20 の T8）は変わらない。試作のテストの本体は書き手の手元にあり、入力は上の表の筋書きのとおりである。

**#413 の 1 との関係**（読みの E1）：#413 の 1 は「`invoke` の始めの消しと `finish_recreate` の同じ行」を守るテストを足すと書く。
#311 で `finish_recreate` の消しは無くなり、前半の終わりに移る。#413 の 1 の筋書き（兄弟が一度失敗して再起動し、Ping に答え、そのあと
巻き込まれて `pre_restart` が panic し、文の末尾が `None`）は、#311 のあとは前半の終わりの消しでも `invoke` の頭の消しでも通るので、
どちらの消しも守れない。そこで **#413 の 1 は #311 に入れて 1 つにする**：`invoke` の頭の消しは R11（と R16）で、前半の終わりの消しは
R10（`pre_restart` の側）と R8（位置。`post_stop` の側）で守る。`pre_restart` の側では、前半と後半のどちらで消したかは見えない
（前半と後半のあいだに `pre_restart` は回らない。`Recreate` は取り置かれる）ので、位置を守るのは R8 である。#413 の本文の 1 は、
#311 の PR で閉じたと書き換える（2・3 は #413 に残る）。

**muse への申し送り：直す関数と枝**（行は main 4e56e0a）：

1. `kernel/executor/failed_message.rs` を足す（ライセンスの見出しは同じ並びのファイルと同じ）。`FailedMessage { sender: ActorRef,
   message_type: &'static str }`、`#[derive(Clone)]`、`pub(crate)`、doc に原典の `currentMessage` と書く。`kernel/executor.rs` に
   `mod failed_message;` と `pub(crate) use failed_message::FailedMessage;` を足す
2. `ActorCell`（`actor_cell.rs:49-50`・`:73-74`）：2 つの欄を `failed_message: Option<FailedMessage>` にする。読み書き（`:272-295`）は、
   `failed_sender()` と `failed_message_type()` を `failed_message` から読む形にし、`set_failed_sender` と `set_failed_message_type` を
   `set_failed_message(Option<FailedMessage>)` 1 つにする
3. `invoke`（`:3053-3069`）：`:3068-3069` の消しを `set_failed_message(None)` 1 行にして、`:3054` の `envelope.into_message()` の直後、
   `PendingTermination` の照らし（`:3055`）より前に移す
4. `:3109-3110`・`:3144-3145`・`:3640-3641` は `set_failed_message(Some(FailedMessage { sender, message_type }))`（値は今の 2 行と同じ）
5. `create_now` の開始の失敗の枝（`:2242-2253`）：`:2244` の `set_failed_sender(Some(self_ref.clone()))` を消す。`:2227` の context の
   送り手を `self.dead_letters()` にする（`self` を借りる前に変数に取る）
6. `fault_recreate`：`:4066` を `cell.failed_sender().unwrap_or_else(|| self.dead_letters())` にする。`PreRestartException` を出す `if`
   （`:4078-4093`）のあとで `set_failed_message(None)` を呼ぶ（型を読み終えてから消す）
7. `finish_recreate`：`:4134-4135` の 2 行を消す。`:4141` の context の送り手を `self.dead_letters()` にする
8. `run_child_terminated_hook`：`:2453` の context の送り手を `cell.failed_sender().unwrap_or_else(|| self.dead_letters())` にする
9. rustdoc：
   - `fault_recreate`（`:4048-4049`「with the sender of the failed message as its `sender()`」）：記録が無ければ dead letters、前半の
     終わりで記録を消す（Pekko `clearActorFields`）と書く
   - `finish_recreate`（`:4107-4122`）：「the failure record is cleared before the new instance is built」を、記録は前半で消えている形に
     直し（`entry.perpetrator` の消しは残る）、`post_restart` は dead letters を `sender()` に見ると書く
   - `create_now`（`:2214-2220`）：`pre_start` は dead letters を `sender()` に見る（Pekko の `create` は system message の中で走る）
   - `run_child_terminated_hook`（`:2427-2435`）：フックの `sender()` は親が最後に処理していたメッセージの送り手で、無ければ dead letters
   - `ActorCell::failed_sender`（`actor_cell.rs:272-274`）は残す
   - `Actor::post_stop_with_context`（`actor_trait.rs:63-65`）：再起動の途中で止まったときと、ふつうの停止は dead letters を見ると書く
   - `Actor::pre_start`（`actor_trait.rs:42-48`）と `Actor::post_restart`（`:81-87`）：`sender()` は dead letters と書く
   - `SupervisorStrategy::with_child_terminated`（`supervision/supervisor_strategy.rs:290`）の doc：フックの context の `sender()` を書く
   - `ActorContext::sender`（`actor_context.rs:87`）の doc は変えない
10. 変えない所：`run_post_stop`（`:2483-2485`）、`finish_terminate`（`:2339`）、`receive` の context（`actor_cell.rs:175`）
11. 直したあと：`cargo test --workspace --all-features`、`cargo check -p fraktor-actor --no-default-features`、`tools/syn-check`、
    `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` を流す（試作では
    どれも通った。ライセンスの検査は新しいファイルを足した形で missing 0、errors 0。テストは R1〜R4 の書き換えのあとで落ちる 0 件の
    見込み）

#### 11.13.23 #347：`mark_dying` を書く呼び手を原典どおりにする（2026-11-29）

[Issue #347](https://github.com/fraktor-io/fraktor-rs/issues/347) の設計である。一時的なずれは、ほかの移植より先に戻す（オーナー決定、
2026-11-28）。fraktor の行は、断りの無いかぎり main 5eaad7b（#336 の PR #407 は入っている）のもので、原典の行は Apache Pekko
v2.0.0 のもの。設計を書いている間に #335（#416、72aa4b3）と #311（#418、860398c）が main に入ったので、この節の枝は 860398c に
載せ直し、実測も 860398c で流し直した（下の「860398c の行」）。節の番号は、#311 が 11.13.22 を使っているので 11.13.23 にした。

**860398c の行**（muse は、こちらで読む。`executor_value.rs`）：`mark_dying` `:248-252`、`stop_children_and_wait` `:2440`、
`stop_children_of` `:2449`、`Executor::stop` `:2464`（印は `:2474`）、`stop_and_reply` `:2891`、listener の停止 `:3730`、
`inline_decide` `:3877`、`apply_directive` `:4028`（`/user` の戦略の all-for-one の止める枝 `:4067`、親の all-for-one の止める枝
`:4112`、許しの無い Restart `:4131`、Stop `:4134`）、`stop_user_guardian` `:1625`（止めるのは `:1637`）、`PoisonPill` `:3313`、
`fault_recreate` の待ち `:4353`、`finish_recreate` の失敗の印 `:4422`。`actor_context.rs` の `stop` `:569`、`stop_children` `:595`、
`actor_system_value.rs` の `stop` `:443`、`weak_actor_system.rs` の `stop` `:235`。

扱うのは、前提 3 の 2 つの差のうち前の方（`Executor::stop` が、呼び手を問わず親の表に印を付ける）である。後ろの方（`post_restart`
の失敗で、子の実行から親の表に印を付ける）は #301 が直す（下の「#301」）。

**原典の振る舞い**：

印（`toDie`）を立てるのは `Children.stop`（`dungeon/Children.scala:132-145`）だけで、呼び手のセルの子の表が相手を持つときに限る
（`:133` の `childrenRefs.getByRef(actor).isDefined`）。表が「持つ」とは、名前で引いた行が `ChildRestartStats` で、その `child` が
相手と等しいことである（`dungeon/ChildrenContainer.scala:129-132`・`:192-195`）。同じ名前の予約（`ChildNameReserved`）や、同じ名前の
別の個体は持たない。照合は外側の 1 回だけで、印は CAS の繰り返しで書く（`Children.scala:134-137`。競合すれば、その時点の表から
`shallDie` を計算し直す。`:156-157`）。照合の成否にかかわらず、そのあとで相手に `Terminate` を送る（`:144` の `stop()` は `if` の
外、`dungeon/Dispatch.scala:168-170`）。

表の変わり方（`ChildrenContainer.scala`）：普通の表（`NormalChildrenContainer`）は、最初の印で
`TerminatingChildrenContainer(c, Set(actor), UserRequest)` になる（`:140`）。すでに `TerminatingChildrenContainer` なら、印を足すだけで、
待つ理由（`UserRequest`、`Creation`、`Recreation`、`Termination`）はそのまま保つ（`:203`）。子のいない空の表と、止まり終えた表
（`TerminatedChildrenContainer`）は、`getByRef` が空なので印を付けない（`:78-111`。`:87` の `shallDie` も表を変えない）。同じ子を
2 回止めると、印は集合なので 1 件のままだが、`stop()` は 2 回とも呼ぶ。受け手の `terminate` は、すでに止まる途中でも子への
`children.foreach(stop)` を繰り返し、suspend だけを足さない（`dungeon/FaultHandling.scala:180-211` の `wasTerminating`）。fraktor の
`handle_terminate` も #348 で同じ形にした（532b2d7 の `executor_value.rs:2512-2527`。毎回、子のすべてに止めを試み、すでに
`Termination` なら suspend は足さず、停止の終わりは 1 回。11.13.24 の「直したあとの形」の 5）。2 回の停止でも `post_stop` と
`Terminated` は 1 回ずつで（`a_poison_pill_stops_an_actor_once_when_its_hook_asks_to_stop_it_again`、
`a_second_stop_of_a_stopping_actor_reaches_its_descendants_again`）、送り直された `Terminate` を抑制された dead letter として見られる
ことがある（原典と同じ。11.13.24）。

開始の前の条件：相手が `RepointableRef` で、その中身が `UnstartedCell` の間は印を付けない（`Children.scala:139-142`、
`RepointableActorRef.scala:156-160`。`isStarted` が見るのは中身のセルの種類で、利用者の `preStart` が終わったかではない）。
`RepointableActorRef` を作るのは、非同期の生成（`ActorRefProvider.scala:718-720`。`system.actorOf` が通る `attachChild` の
`async = true`、`Children.scala:63-66`）とルーター（`routing/RoutedActorRef.scala:46`、`ActorRefProvider.scala:754`。ルーターは子でも
これになる）である。ルーターでない普通の `context.actorOf` は `LocalActorRef`（`Children.scala:59-62` の `async = false`）。fraktor の
生成は、表に入れる時点でセルと `Create` が揃っている（`UnstartedCell` に当たる窓が無い）ので、この条件は写さない。

| 誰が | いつ（すべて呼び手自身の実行） | 原典の行 | 印 |
|:---|:---|:---|:---|
| 親 | `context.stop(child)`（利用者の `receive` やフックから） | `dungeon/Children.scala:132-145` | 付く |
| 親 | 既定の `preRestart` | `Actor.scala:627-633`（`:630` の `context.stop(child)`） | 付く |
| 親 | `terminate` | `dungeon/FaultHandling.scala:188` | 付く（子のすべて） |
| 親 | `faultCreate` | `dungeon/FaultHandling.scala:166` | 付く（子のすべて） |
| 親 | 判断の Stop。Restart の許しが出なかったときも同じ枝 | `actor/FaultHandling.scala:565`（all-for-one）、`:677`（one-for-one） | 付く |
| 親 | 緊急停止（失敗の扱いの中でさらに投げたとき） | `dungeon/FaultHandling.scala:235-243`（`:242` の `children.foreach(stop)`） | 付く（子のすべて） |
| `/user`、`/system` | `StopChild`（トップレベルへの `system.stop`） | `ActorSystem.scala:975-976`、`ActorRefProvider.scala:328`・`:357` | 付く（ガーディアンの表） |
| 止まるアクター自身 | `context.stop(self)` | `Children.scala:133`（自分の表に自分はいない） | 付かない |
| ほかのアクター | `context.stop(x)`（`x` が自分の子でない） | `Children.scala:133` | 付かない |
| 実行の外 | `system.stop(x)`（`x` がトップレベルでない） | `ActorSystem.scala:977`（`actor.stop()` だけ） | 付かない |
| 止まるアクター自身 | `PoisonPill` | `ActorCell.scala:595`（`self.stop()`） | 付かない |

`/user` と `/system` のガーディアンはアクターなので、上の「親」の行はガーディアンにも当たる：トップレベルへの `system.stop` は
`StopChild` を経てガーディアンの `context.stop` を通り（`ActorSystem.scala:975-976`、`ActorRefProvider.scala:322-332`・`:357`）、
`/user` の停止は `/user` の `terminate` の `:188` を通り、`/user` の戦略の all-for-one の Stop は `/user` のセルの中の `:565` を通る。
どれもガーディアンの表に印を付ける（fraktor でどう扱うかは下の「ガーディアン」）。`/system` は通常時には `StopChild` を処理するが、
終了フックを待つ間（terminating）は `Terminated` と `TerminationHookDone` だけを処理する（`ActorRefProvider.scala:326-329・345-368`）。
ガーディアンの表の印は読む所が無いので、どちらの時点で受けても、印の効果として外から見える差は無い。

印が消えるのは、親が子の終わりを処理したときである。原典で親が受けるのは `DeathWatchNotification`（`finishTerminate` が送る。
`dungeon/FaultHandling.scala:263-264`）で、`systemInvoke` が `watchedActorTerminated` に渡し（`ActorCell.scala:531`）、相手が表の
同じ子なら `handleChildTerminated` に進む（`dungeon/DeathWatch.scala:100-115`。`:115` の `getByRef`）。fraktor の
`SystemMessage::ChildTerminated` はこの道に当たる。`removeChildAndGetStateChange`（`Children.scala:246-263`）が表から外し、最後の
印の子で、待つ理由が `Termination` なら止まり終えた表（`TerminatedChildrenContainer`）に、ほかの理由なら残りの子と予約からなる
普通の表（何も残らなければ空の表。`ChildrenContainer.scala:157-160`）に戻り（`:181-188`）、理由に応じて後半へ進む（`:345-350`）。
子が初めからいない `terminate` は、印を付けずに止まり終えた表にして、その場で `finishTerminate`（`postStop`）に進む
（`dungeon/FaultHandling.scala:200-210`）。

印を読む所と、それで変わること：

- **再起動が待つか**：`faultRecreate` の `:114` の `setChildrenTerminationReason(Recreation(cause))` は、表が
  `TerminatingChildrenContainer`（印が 1 つ以上）のときだけ真になり（`Children.scala:181-187`）、そのときは子を待つ。偽ならその場で
  `finishRecreate` に進む。印の無い子は待たない。`faultCreate`（`:168`）と `terminate`（`:200`）も同じ読み方だが、どちらも直前に
  子のすべてに印を付ける（`:166`、`:188`）ので、前からある印の有無は結果を変えない。見える差が出るのは、子を残す `preRestart`
  の再起動だけである
- **待つ間のメッセージ**：`Recreation` で待つ間は `calculateState` が状態 2 になり（`ActorCell.scala:501-504`、
  `Children.scala:203-206`）、`Recreate`、`Suspend`、`Resume`、`Failed` を取っておく（`ActorCell.scala:515-520`、
  `dispatch/sysmsg/SystemMessage.scala:231`・`:236`・`:241-242`・`:274-277`）。メールボックスは suspend されたままで、通常のメッセージを
  取らない。最後の印の子の終わりで `finishRecreate` に進む（`dungeon/FaultHandling.scala:345-350`）。印があるだけの状態
  （`UserRequest`）は待つ理由ではない：`isNormal` が真で（`ChildrenContainer.scala:219`）、`waitingForChildrenOrNull` は `null`
  （`Children.scala:203-206`。`UserRequest` は `WaitingForChildren` でない、`ChildrenContainer.scala:55-60`）なので、状態 2 にはならず、
  再起動の前半にも進める。`faultRecreate` の `:114` が理由を `Recreation` に変えたときから待つ
- **生き残り**：`finishRecreate` の生き残りは、その時点の表の子のすべてである（`:280`。止まる途中の子も含む）。待たなかった、
  親でない呼び手に止められた子も `Recreate` を受ける（`:293-297`）。その子は `Termination` で待っていれば `isNormal` が偽で
  （`ChildrenContainer.scala:219`）、`faultRecreate` は `faultResume(null)` に進む（`dungeon/FaultHandling.scala:115-117`）。
  再起動はしない
- **子の生成の拒否**：印とは別である。生成を断る `isTerminating` は、`TerminatingChildrenContainer` では待つ理由が `Termination`
  のときだけ真で（`Children.scala:201`、`ChildrenContainer.scala:218`）、止まり終えた表でも真である（`:109`）。`makeChild`（`Children.scala:313-314`）、名前の予約（`ChildrenContainer.scala:205-206`）、
  `supervise`（`ActorCell.scala:712-713`）が読む。`UserRequest` の印は生成を断らない
- **監督**：`handleFailure` に届いた `Failed` は、印と関係なく、表の子と UID が一致するときに判断する
  （`dungeon/FaultHandling.scala:305-324`。`:313` の `stats.uid == f.uid`）。親が suspend されているか子を待つ間は、`Failed` は
  `handleFailure` に届く前に取っておかれる（`ActorCell.scala:515-530`）

原典のテストで、この差を直接確かめるものは見つからなかった。読んだ範囲は、`actor-tests/src/test` と `testkit/src/test` で
`shallDie`、`toDie`、`isTerminating`、`isNormal` を `git grep` して 0 件、`preRestart` を上書きする `actor-tests` のテスト
（`ActorLifeCycleSpec.scala:56`、`ActorRefSpec.scala:453`、`ActorSystemSpec.scala:60`、`ActorWithStashSpec.scala:171`、
`AbstractActorPreRestartFinalSpec.scala:45`・`:65`）。どれも、子を残す再起動と、親でない呼び手の停止を組み合わせていない。期待は
上の原典の行から組み立てる。

**fraktor の今**（main 5eaad7b、`executor_value.rs`）：

印の持ち方は `ParentEntry`（`:190-202`）の `dying`（`:198`）と `waiting`（`:201`）である。`mark_dying`（`:248-252`）は、表がその子を
持ち、まだ印が無いときだけ積む。`wait_for_all_children`（`:256-263`）は、子のすべてで `dying` を置き換える。`remove_child`
（`:270-283`）は、最後の印の子で待ちを終える。

書く所：

| 所 | 行 | 呼び手 | 原典と |
|:---|:---|:---|:---|
| `Executor::stop` の印 | `:2286-2301`（印は `:2295-2297`） | 相手の親（`entry.parent`）の表に、呼び手を見ずに付ける | 下の呼び手のうち、親でないものが違う |
| ↳ `ActorContext::stop` | `actor_context.rs:569-571` | 自分の子、自分自身、自分の子でない相手 | 自分の子だけが同じ |
| ↳ `ActorSystem::stop`、`WeakActorSystem::stop` | `actor_system_value.rs:439-441`、`weak_actor_system.rs:235-237` | 実行の外 | 違う |
| ↳ `stop_and_reply` | `:2706-2710`（`actor_context.rs:610-613` の `stop_and_reply_after_termination` から） | 自分自身 | 違う |
| ↳ dead letters の listener の停止 | `:3533`（`deliver`） | listener が自分を止める知らせ | 違う（listener の親の表は読まれない） |
| ↳ `stop_children_of` | `:2271-2275`（`actor_context.rs:595-597`、既定の `pre_restart` の `actor_trait.rs:77` から） | 親 | 同じ |
| ↳ `apply_directive` の止める枝 | `:3857-3859`（all-for-one）、`:3876-3878`（許しの無い Restart）、`:3880`（Stop） | 判断する親（親の実行の `handle_failed` の `:3650`、またはメールボックスの無い親の判断の `inline_decide` の `:3690`。後者は子の実行） | 同じ |
| ↳ `stop_children_and_wait` | `:2262-2268`（`handle_terminate` の `:2317`、`fault_create` の `:4016`、`stop_function_ref` の `:2803`） | 親。`wait_for_all_children` が先に子のすべてに印を付けている | 同じ |
| `finish_recreate` の失敗の枝 | `:4162-4168` | 子自身の実行で、自分の行に付ける | 違う。#301 |
| `PoisonPill` | `:3123-3129` | 自分の列に `Terminate` を積むだけで、印を付けない | 同じ |

読む所：`fault_recreate` の `:4097-4104`（`dying` が空でなければ `Recreation` で待つ。原典の `:114`）、`remove_child`
（`:270-283`）。`is_terminating`（`:598`）は `waiting` が `Termination` かを読み、印とは別である（原典と同じ）。

トップレベルのアクターと親の表：`system.actor_of` で作ったトップレベルには親の表が無い（`reserve_name` の `:1731-1734` は
`user_children` に入れる）ので、今も印は付かない。`spawn_child(&guardian, …)` でガーディアンの下に作ると、ガーディアンの表が
`ref_parents` にできる（`:1735-1737`、`:1799-1802`）。function ref の親の表も `ref_parents` にある。

実測（2026-11-29。使い捨ての worktree で、main 5eaad7b の `executor_value_test.rs` の `stage4a` に試作のテストを置いて流し、
worktree ごと消した）。`g` は `system.actor_of` で作るトップレベルで、`"boom"` で失敗し、`pre_restart` は記録だけで子を止めない。
`g` の子は `x`（`pre_start` で子 `y` を作る）と `s`。どちらも既定の戦略で作る。catcher は `UnwindCatcher`。各行で、まず `x` を
止める操作をし、続けて `g` に `"boom"` を送り、`run_until_idle` を回した。記録は止める操作のあと、`x`・`s` の記録は抜き出して
並べた。

| # | `x` を止める操作 | main 5eaad7b | 案 A・B（下の比べた形） | 案 C | 原典の読み |
|:---|:---|:---|:---|:---|:---|
| R1 | `system.stop(&x)` | `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart`（**待つ**） | `g:pre_restart`、`g:post_restart`、`y:post_stop`、`x:post_stop` | A と同じ | 待たない |
| R2 | `x` が `receive` で `context.stop(&me)` | 待つ（R1 と同じ順） | 待たない（A と同じ順） | 待たない | 待たない |
| R3 | 兄弟 `s` が `receive` で `context.stop(&x)` | 待つ | 待たない（`s` の再起動の記録が `g:post_restart` と `y:post_stop` の間に入る。試作の `P` は `pre_restart` で記録するだけなので 2 行。既定の `pre_restart` なら `s:post_stop` を含む 3 行） | 待たない | 待たない |
| R4 | `x` が `stop_and_reply_after_termination(dead_letters, "bye")` | 待つ | 待たない。dead letters に `"bye"` | 待たない | 待たない |
| R5 | `x` に `"PoisonPill"` | 待たない | 待たない | 待たない | 待たない |
| K1 | `g` が `receive` で `context.stop(&x)` | `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart`（待つ） | 待つ | 待つ | 待つ |
| K2 | 止めない。`g` の `pre_restart` が `context.stop_children()` | `g:pre_restart`、`s:post_stop`、`y:post_stop`、`x:post_stop`、`g:post_restart`（待つ） | 待つ | 待つ | 待つ |
| K3 | 止めない。`g` の戦略は decider が `Stop`。`x` に `"boom-x"`（`x` が失敗し、`g` が Stop と判断する） | `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart`（待つ） | 待つ | **待たない**（`g:pre_restart`、`g:post_restart`、…、`y:post_stop`、`x:post_stop`） | 待つ（`actor/FaultHandling.scala:677`） |
| K4 | 止めない。`g` の戦略は all-for-one（`all_for_one(10, Unbounded)`）で decider が `Stop`。`x` に `"boom-x"` | `g:pre_restart`、`s:post_stop`、`y:post_stop`、`x:post_stop`、`g:post_restart`（待つ） | 待つ | 測っていない | 待つ（`actor/FaultHandling.scala:565`） |
| K5 | 止めない。`x` を `one_for_one_with_window(RestartLimit::new(1), Within(60 s))` で作り、`x` に `"boom-x"` を 2 回送る（1 回目は再起動、`run_until_idle` のあとの 2 回目は許しが出ずに止まる） | `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart`（待つ） | 待つ | 測っていない | 待つ（`actor/FaultHandling.scala:677`） |
| X | `g` が `receive` で `context.system().stop(&x)` | `WeakActorSystem::stop` の `Executor::lend` が再入で panic する（`sync.rs:61-63`、`executor_value.rs:3380-3391`）。`g` はそのメッセージで失敗する | 同じ | 同じ | 待たない |

K5 の 1 回目の失敗のほかは、どの行でも `x` は再起動しない（`x:pre_restart` は無い）。R1〜R5 で待たないときは、`x` は `g` の生き残りとして `Suspend` と
`Recreate` を受け、`Termination` で待つ間それを取っておき、閉じるときに捨てる（11.13.8 の状態 2）。原典は `faultResume(null)` で
再起動しない（上の「生き残り」）。インスタンスのある `x` では、外から見える違いは無い。dead letters は R4 の `"bye"` のほかは空だった。
X は、fraktor が実行の中からの系の API の呼び出しを再入として断る形（段 1 の決定 D5、§9.3）で、この節の範囲の外にある。
原典はアクターの中からの `system.stop` を許す。差の一覧の #392 の行（`receive` の中から `ActorSystem` に再入すると panic する）が
すでに扱っている。K4・K5 と、R1〜R5・K1〜K3 の 2 回目は、#335 の入った main 72aa4b3 で、3 回目は #311 も入った 860398c で流した
（どちらも結果は 5eaad7b と同じ）。

fraktor-actor の全部のテスト（`cargo test -p fraktor-actor --all-features`）：main 5eaad7b に案 A を入れて 1483 通る、0 落ちる。
workspace の全部（`cargo test --workspace --all-features`）は 1768 通る、0 落ちる。案 B も 1483 通る（テストの 6 か所の呼び出しを
書き換えた）。案 C も 1483 通る。main 72aa4b3 に案 A を入れると 1507 通る、0 落ちる、860398c では 1520 通る、0 落ちる
（どちらも `--no-fail-fast`）。この節の本数は、どれも試作のテスト 1 本を含む。860398c で試作を除くと 1519 通る、1 ignored
（反論型のレビューの A9）。

既存のテストが、移す呼び手の印の落ちを捕まえるかも確かめた。main 72aa4b3 に案 A を入れた写しで、移す所を 1 つずつ印の無い
`stop` に戻し、上の K と fraktor-actor の全部を流した：

| 写し | 戻した所 | 待たなくなった K | 既存のテスト |
|:---|:---|:---|:---|
| M1 | `stop_children_of` | K2 | 7 本落ちる（`default_pre_restart_stops_all_children_before_the_parent_post_stop`、`a_restart_takes_no_message_until_the_children_it_stopped_have_gone` など） |
| M2 | all-for-one の止める枝（`:3857-3859`） | K4 | **全部通る**（1507） |
| M3 | 許しの無い Restart（`:3877`） | K5 | **全部通る**（1507） |
| M4 | Stop（`:3880`） | K3（と、`one_for_one(0)` で `x` を作る形。`decide` が Stop を返すのでこの枝に来る） | **全部通る**（1507） |
| M5 | `ActorContext::stop` | K1 | 6 本落ちる（`a_restart_of_one_child_keeps_the_other_child_stop_waiting`、`a_pre_restart_that_stops_its_child_and_panics_waits_for_the_child_before_restarting`、`an_actor_stopped_while_its_restart_waits_for_children_sees_dead_letters_in_post_stop` など） |

判断の 3 つの枝（K3・K4・K5）の印の落ちは、今のテストでは見えない（案 C が全部のテストを通ったのも同じ理由である）。3 つを
テストの担当に、壊さないための green として渡す（下）。`:3877` に届くのは、窓の有限な one-for-one だけである
（`supervisor_strategy.rs:241-249` の `restart_permission`。窓の無い one-for-one は `decide` が先に Stop を返す、`:318-326`）。

**直したあとの形**（案 A。本番は muse が直す。行は今の main 4e8ab9f のもの。`crates/` は 860398c から変わっていない）：

1. **`Executor::stop`（`:2464-2479`）は印を付けない**。印の 3 行（`:2473-2475`）を消す。doc を「原典の `InternalActorRef.stop`
   （`dungeon/Dispatch.scala:168-170`）を写す。相手に `Terminate` を送るだけで、誰の表にも印を付けない。印は
   `stop_from_context` が付ける」に直す
2. **`Executor::stop_from_context(&mut self, owner: &ActorRef, target: &ActorRef)` を足す**（`pub(crate)`）。原典の `Children.stop`
   を写す：`owner` の表（`parent_entry_mut(owner)`）があれば `mark_dying(target)`（表が `target` を持つかは今の `mark_dying` が
   見る。`:249`）、そのあと `self.stop(target)`。`owner` に表が無ければ印は付けずに止める。照合の成否にかかわらず止めるのは
   原典の `Children.scala:144` と同じである。`RepointableRef` の開始前の条件（`Children.scala:139-142`）は写さない（上の
   「開始の前の条件」）
3. **呼び手を移す**：

   | 呼び手 | 行 | 直したあと | 原典 |
   |:---|:---|:---|:---|
   | `ActorContext::stop` | `actor_context.rs:569-571` | `self.executor.stop_from_context(self.self_ref, target)` | `Children.scala:132-145` |
   | `stop_children_of` | `:2449-2453`（`:2451`） | `self.stop_from_context(parent, &child)` | `Actor.scala:630` |
   | 親の all-for-one の止める枝 | `:4111-4113`（`:4112`） | `self.stop_from_context(parent, &sibling)` | `actor/FaultHandling.scala:565` |
   | one-for-one の許しの無い Restart と Stop | `:4131`、`:4134` | `table_parent` があれば `stop_from_context(table_parent, child)`、無ければ `stop(child)` | `actor/FaultHandling.scala:677` |
   | `ActorSystem::stop`、`WeakActorSystem::stop` | `actor_system_value.rs:443-445`、`weak_actor_system.rs:235-237` | 変えない（`stop`） | トップレベルでない相手は `ActorSystem.scala:977`（原典どおり）。トップレベルは `StopChild` でガーディアンが印を付ける（写さない。下の「ガーディアン」） |
   | `stop_and_reply` | `:2891-2895` | 変えない | `context.stop(self)` と同じ（`Children.scala:133` が偽） |
   | dead letters の listener | `:3730` | 変えない | listener が自分を止める |
   | `stop_children_and_wait` | `:2440-2446` | 変えない（`wait_for_all_children` が先に印を付ける） | `dungeon/FaultHandling.scala:166`・`:188` |
   | `/user` のガーディアンの停止（`stop_user_guardian`） | `:1625`（止めるのは `:1637`） | 変えない（`stop`） | **原典は印を付ける**（`/user` の `terminate` の `:188`）。写さない（下の「ガーディアン」） |
   | `/user` の戦略の all-for-one の止める枝 | `:4067` | 変えない（`stop`） | **原典は印を付ける**（`/user` のセルの中の `actor/FaultHandling.scala:565`）。写さない（同） |
   | `finish_recreate` の失敗の枝 | `:4419-4423` | 変えない（#301） | `dungeon/FaultHandling.scala:298-302` |
   | `PoisonPill` | `:3313-3319` | 変えない | `ActorCell.scala:595` |

   `table_parent` が `None` になるのは、親が表もセルも持たないときだけである（`inline_decide` の `:3888` の枝。`system.actor_of`
   で作ったトップレベル）。実装を簡単にできるなら、one-for-one の「Restart で許しがある」を `Recreate` に、残りの 2 つ（許しの無い
   Restart と Stop）を 1 か所の止める位置にまとめてよい（許しの照会と回数の記録は Restart のときだけ。入口は `stop` と
   `stop_from_context` の 2 つのまま）。設計では決めない
4. **11.13.4 の規則 1 との関係**：印を書くのは `owner` の表だけになる。`owner` は、`ActorContext` の持ち主（`ActorContext` は
   そのアクターの実行の中でしか作られない）か、判断する親である。判断する親がメールボックスの無い親（function ref）のときは、
   子の実行の中でその子の行だけを書く（11.13.4 の「メールボックスの無い親」と同じ）。ほかのアクターの実行と実行の外からの
   書き込みは無くなる。11.13.4 の規則 2 の 2 が、そのとおりの本番になる

**ガーディアン**：原典では、ガーディアンの表への印は 3 つの道で付く：トップレベルへの `system.stop`（`/user`・`/system` への
`StopChild` を経たガーディアンの `context.stop`。`ActorSystem.scala:975-976`、`ActorRefProvider.scala:328`・`:357`）、`/user` の停止
（`/user` の失敗では root の戦略の Stop、`ActorRefProvider.scala:525-529` と `actor/FaultHandling.scala:677`。系の終わりでは
`ActorSystem.scala:1147` の `guardian.stop()`。どちらも `/user` の `terminate` の `dungeon/FaultHandling.scala:188` に届く）、`/user` の戦略の
all-for-one の Stop（`/user` のセルの中の `actor/FaultHandling.scala:565`）。**原典は印を付けるが、fraktor は写さない**：直したあとの
`ActorSystem::stop`、`stop_user_guardian`（`:1637`）、`/user` の all-for-one の止める枝（`:4067`）は、どれも印の無い `stop` のままである。
写さない理由は、ガーディアンの表の `dying` を読む所が無いことである：ガーディアンは再起動しない（`/user` の失敗は Stop。11.13.4）。`/user` の停止は
#335 の形で、トップレベルの集まりの数で終わりを決める。そのため外から見える差は無く、印を付ける枝は足さない（テストで確かめられ
ない枝になる）。印を読む所は `remove_child`（`:270-283`）と `fault_recreate` の待ち（`:4353`）だけで、ガーディアンの表では `waiting`
が立たないので、`remove_child` の戻り値は印の有無で変わらない。原典の `/user` も再起動しない（Guardian の `preRestart` は空だが、
root の戦略は Stop。`ActorRefProvider.scala:331-332`・`:525-529`・`:548`）。ガーディアンにセルを持たせる時（差の一覧の #396 の行は
`/user` の戦略の子の終了のフックの差を扱う。その直しでガーディアンが実行を持つなら）に、この 3 つの道で印を付ける。function ref の親（`ref_parents`）も
再起動しないので、親でない呼び手の停止の印は読まれない。function ref の親の判断の Stop は、今と同じく印を付ける。

**比べた形**（3 案とも、使い捨ての worktree で main 5eaad7b に入れ、上の R1〜R5、K1〜K3、X と fraktor-actor の全部を流した）：

| 案 | 形 | R1〜R4 | K3 | 差分 | 結果 |
|:---|:---|:---|:---|:---|:---|
| A（**採った**） | 印の無い `stop` と、呼び手の表に印を付ける `stop_from_context` の 2 つにする。`ActorContext::stop` と、親として止める内部の 3 か所が後者を使う | 原典どおり | 待つ（原典どおり） | 2 ファイル、+20 −8 | 原典の 2 つの入口（`InternalActorRef.stop` と `Children.stop`）がそのまま写る。テストの `executor.stop(&x)` の 6 か所は変わらない |
| B | `stop(caller: Option<&ActorRef>, target)` の 1 つにする | 原典どおり | 待つ | 4 ファイル、+13 −14 に加えて、テストの呼び出しを 6 か所書き換える | 振る舞いは A と同じ。どの呼び手も `Some`／`None` を選ぶので、`system.stop` に親を渡すと同じ誤りが書ける |
| C | `stop` の中で、走っている実行（`running` の末尾）が相手の親なら印を付ける | 原典どおり | **待たない** | 1 ファイル、+2 −1 | 判断の Stop は `Failed` の system message の実行の中で、`enter_frame` の外なので、印が落ちる。段 5 で実行が複数のスレッドに分かれると「走っている実行」が 1 つに決まらない。採らない |

**公開 API**：変わらない。`ActorContext::stop`、`ActorSystem::stop`、`WeakActorSystem::stop`、
`ActorContext::stop_and_reply_after_termination` の型は同じで、変わるのは doc だけである。`Executor::stop_from_context` は
`pub(crate)`。振る舞いの変わり方（PR の本文に入れる文）：

```text
- 子を残す pre_restart で再起動するアクターは、親でない呼び手（ActorSystem::stop、WeakActorSystem::stop、子が自分を止める
  ActorContext::stop や stop_and_reply_after_termination、ほかのアクターの ActorContext::stop）が止めた子を待たなくなった。
  親が自分で止めた子（ActorContext::stop、既定の pre_restart、監督の判断の Stop）は、今までどおり待つ。post_restart が
  pre_restart のすぐあとに走るのは、親が自分で止めてまだ終わっていない子が無いときに限る（Pekko と同じ）。そういう子が
  いれば、親はその子の終わりを待ってから post_restart を走らせる。
- そのため、親でない呼び手が止めた子は、post_restart が走る時点でまだ親の子の表にいて、名前も予約されたままのことがある。
  その間に post_restart でその子と同じ名前の子を作ろうとすると、InvalidActorNameException で断られる（今までは子を待ってから
  post_restart が走ったので作れた）。Pekko も同じく断る（ChildrenContainer.scala:142-144）。その子が親の再起動より前に
  止まり終えて表から外れていれば、名前は空いていて作れる。
```

**#335・#311・#348・#301 との境界**：

- **#335**（main に入った。#416、72aa4b3。設計の時点では `wip/335-guardian` の cb66414 で確かめた）：`stop_user_guardian`
  （860398c の `:1637`。トップレベルのすべてに `Executor::stop`）と、`/user` の戦略の all-for-one の止める枝（`:4067`）は、`stop`
  のままでよい。原典はどちらも印を付ける（`/user` の `terminate` の `dungeon/FaultHandling.scala:188`、`/user` のセルの中の
  `actor/FaultHandling.scala:565`）が、ガーディアンの表の印は読む所が無いので写さない（上の「ガーディアン」）。親の all-for-one の
  止める枝（`:4112`）だけを `stop_from_context` にする。案 A を
  cb66414 に重ねて流した（`git apply --3way`。`executor_value.rs` と `actor_context.rs` はそのまま当たった）：
  `cargo test --no-fail-fast -p fraktor-actor --all-features` は、案 A の有無で同じ 1505 通る、1 落ちる。落ちるのは #335 の red
  （`a_started_all_for_one_strategy_under_the_default_user_guardian_strategy_restarts_no_unrelated_top_level_actor`、cb66414 が
  足したもの）で、案 A とは関係が無い。マージの重なり：#335 は設計の 11.13.21 と Quint の節（11.13.11 の 3410〜3510 行あたり）を
  書き換えるが、この節が足す前提 3、11.13.4、11.13.11 の対応表、11.13.12、11.13.18 の 7 への指しの行とは重ならない。`.qnt` は
  両方が `Mode` の型、`Ghost`、初期の ghost、`invariant` の連結、末尾の `run` を触るので、手で合わせる（どちらが先でもよく、
  後から入る方が合わせる）。#335 が先に main に入ったので、この枝を載せ直すときに合わせた：`Mode` に両方のモードを並べ、
  `invariant` に `guardianGoesDownOnce`、`noDecisionUnderADownGuardian`、`restartWaitsForWhatTheParentStopped` を並べ、初期の ghost
  を合わせ、末尾の run を両方残した（`quint test` は 62 本とも通る）
- **#311**（main に入った。#418、860398c。設計の時点では `wip/311-sibling-sender` の d779c40 で確かめた）：案 A を d779c40 に
  重ねて 1495 通る、0 落ちる。860398c に重ねて 1520 通る、0 落ちる（R1〜R5・K1〜K5 の順も 5eaad7b と同じ）。#311 は `finish_recreate` の頭と
  `fault_recreate` の終わりを触り、案 A は触らない。#311 の H2（`system.stop` で子を止め、子の終了のフックが `sender()` を記録する）
  の期待は、印と関係が無い（フックは `ChildTerminated` で回る）ので変わらない。設計は #311 が 11.13.22 を足すので、末尾で衝突する。
  #311 が先に入ったので、この節を 11.13.22 の後ろに置いた
- **#348**：直すと、#348 の起きる条件の (2)（11.13.8 の「起きる条件」）が本番でも届く：子を残して再起動する親の生き残りに、
  親でない呼び手に止められて `Termination` で待つ子が入る（今は親がその子を待つので、生き残りにならない）。インスタンスのある子
  では外から見える違いは無い（上の R1〜R4）。インスタンスの無い子（開始に失敗し、止められて前の試みの子を待つ）は、原典では
  `faultCreate` で作り直され、fraktor では止まる。**原典と違う。直すのは #348**（11.13.8）。#347 の red はインスタンスのある `x`
  で書き、#348 の筋書きは足さない。Quint の `aChildStoppedFromOutsideIsNotWaitedForTest` が、生き残りの `c1` が `Termination` で
  `Recreate` を取っておく状態を固定する（#348 の設計 11.13.24 で、この run の期待を書き換えた。直したあとは 11.13.24 が正）
- **#301**：`finish_recreate` の失敗の印（`:4162-4168`）は、この節では直さない。#301 で `post_restart` の失敗が親の判断になれば
  （`dungeon/FaultHandling.scala:298-302` の `handleInvokeFailure`）、印は親の判断の Stop（直したあとの `stop_from_context`、
  `actor/FaultHandling.scala:677`）が付け、この枝は消える。それまで残る見える差：子の `post_restart` が失敗してから親がその
  `Failed` を処理するまでの間に、親が子を残して再起動すると、原典の親は子を待たない（まだ印が無い）が、fraktor の親は、その子の
  終わり（`ChildTerminated`）をまだ処理していなければ待つ（処理済みなら子はもう表にいないので、どちらも待たない）。
  **原典と違う。直すのは #301**。差の一覧の #347 の行の後半は、#301 の行に移す（下の「差の一覧の文」）
- **#336**（main に入っている）：`pre_restart` の panic のあとの `:114` の待ち（11.13.20）は、印の読み方を変えない。panic する前に
  `pre_restart` が `context.stop` した子は、直したあとも `stop_from_context` で印が付き、待たれる

**テストの担当（Sonnet）への申し送り**（2026-11-29 の 2 つのレビューで直した）：

公開 API の記録で読む（`ActorSystem::stop`、`ActorContext::stop`、`tell`、記録用のアクター）。道具立ては、上の実測と同じく
`executor_value_test.rs` の `stage4a` の `with_catcher`、`dead_letters_of`、`WeakActorSystem::spawn_child` を使う形でよい。
`Node` には `receive` から止める口が無いので、止める相手を受け取る小さな記録用のアクターを足す（試作は `P` という型で、
`"stop-target"`、`"stop-self"`、`"reply-stop"` を受けて止めた）。置く場所と名前はテストの担当が決める。

**台帳**：R1〜R6・K3〜K5 は fraktor の回帰のテストで、原典のテストの移植ではない。台帳（`ledger/nodes.yaml`）の移植の数とは
結び付けない。直接に対応する原典のケースは無く、近いのは次で、期待の根拠を読むときの参照にする（どれも、親が印を付けたかで
再起動の待ちが変わることは確かめていない）：`ActorLifeCycleSpec.scala:84`（既定の `preRestart`・`postRestart`）、
`ActorRefSpec.scala:422`（PoisonPill）、`DeathWatchSpec.scala:134`・`:194`・`:247`（停止の通知が 1 回、再起動では通知しない、同じ名前の
新しい子）、`SupervisorSpec.scala:234`・`:294`・`:616`（再起動の上限、一時のアクター、窓のある上限）。

**共通の形**：
- アクター：`g`（`system.actor_of` で作るトップレベル。`/user` の既定の戦略が `g` の失敗を Restart にする。`"boom"` で失敗。
  `pre_restart` は記録だけで子を止めない。`post_restart` を記録する）、`g` の子 `x`（`pre_start` で子 `y` を作る。
  `post_restart` は `pre_start` を呼ばない）、`g` の子 `s`。`x` と `s` は `WeakActorSystem::spawn_child` で作る（戦略は既定。K5 だけ
  下のとおり）
- 入力の送り手：`tell` の送り手は、試作と同じく受け手自身にする（`x.tell("stop-self", x.clone())`、`s.tell("stop-target", s.clone())`、
  `g.tell("boom", g.clone())`、`x.tell("boom-x", x.clone())`）。フックの送り手（`sender()`）は、このテストでは確かめない（#311 の
  テストが確かめる。§11.13.22）
- 順：`run_until_idle` のあとで記録を消し、各ケースの止める操作（または子の失敗）を送り、続けて `g` に `"boom"` を送り、
  `run_until_idle` を 1 回回す。**止める操作と `g` の `"boom"` の間に `run_until_idle` を挟まない**
- 記録の読み方：既定の `pre_restart`（stage4a の `Node` の既定も）は `post_stop` を呼ぶので、`s` が再起動すると `s:pre_restart`、
  `s:post_stop`、`s:post_restart` の 3 行になる（試作の `P` は `pre_restart` で記録するだけなので 2 行だった）。再起動の中の
  `s:post_stop` を `s` の停止と読み違えない。`s` の止まりは `system.is_actor_terminated(&s)` で読む
- 前提の確かめ（どのケースにも入れる）：`g:pre_restart` が `y:post_stop` より前にある。`g` が再起動を始めた時点で `x` がまだ
  表にいたことの確かめで、これが崩れると（`x` が先に止まり終えると）、R も K も印の有無に関係なく通ってしまう。原典の期待では
  なく、fraktor の手で回す dispatcher で実測した順に頼る確かめである（5eaad7b、72aa4b3、860398c のどれでも、この順だった）

red（main で落ち、直したあとで通る）：

| # | 止める操作 | 期待 |
|:---|:---|:---|
| R1 | `system.stop(&x)` | `g:post_restart` が `g:pre_restart` のすぐ次にある |
| R2 | `x` に `"stop-self"`。`x` の `receive` が `context.stop(&context.self_ref())` | 同じ |
| R3 | `s` に `"stop-target"`。`s` の `receive` が `context.stop(&x)` | 同じ。あわせて `s:pre_restart` と `s:post_restart` が 1 回ずつ（`s` の再起動が終わる。下の M6） |
| R4 | `x` に `"reply-stop"`。`x` の `receive` が `context.stop_and_reply_after_termination(context.dead_letters(), "bye")` | 同じ。返信の期待は下 |
| R6 | `system.stop(&x)`。`g` の `post_restart` が `context.actor_of(<x と同じ Props>, "x")` を呼び、成否を記録する | `g:post_restart` で `"x"` の生成が `InvalidActorNameException` で断られる。main では作れる（main は `x` を待ってから `post_restart` を走らせる）。原典も断る（`dungeon/ChildrenContainer.scala:142-144` の `reserve`。`x` は印が無いまま `ChildTerminated` まで表にいる）。反論型のレビュー（A1）の実測：main 860398c `["g:pre_restart", "y:post_stop", "x:post_stop", "g:post_restart respawn x ok"]`、案 A `["g:pre_restart", "g:post_restart respawn x refused", "y:post_stop", "x:post_stop"]`。`x` に子が無いと `x` は `g` の失敗より先に閉じ、差は出ない |

R1〜R4・R6 で、あわせて確かめる：`y:post_stop` と `x:post_stop` が 1 回ずつで、`y:post_stop` が `x:post_stop` より前、
`system.is_actor_terminated(&x)` が真、`x:pre_restart` と `x:post_restart` が無い（`x` は再起動しない。原典の `faultRecreate`
の `isNormal` が偽の枝）、`g:pre_restart` と `g:post_restart` が 1 回ずつ。**原典が決める順は「`g:post_restart` が `g:pre_restart`
のすぐ次」だけである**（`faultRecreate` の `:114` がその場で `finishRecreate` に進む。2 つは同じ system message の処理の中で走り、
その間に子の終わりを待たない）。ここで「すぐ次」は `g` の記録の中での意味で、原典の複数スレッドなら、共有の記録にはほかの
アクターの行が間に入りうる。`y:post_stop` と `x:post_stop` が `g` の 2 行の前に来るか後に来るか、R3 で `s` の再起動の 3 行が入る
位置は、テストでは確かめない（fraktor の手で回す dispatcher では、直したあとで `g:post_restart` の後に来た）。

R4 の返信：原典と照らすのは、印と待ち（`context.stop(self)` は印を付けない）だけである。返信は fraktor の決まり（11.12.3 の T5、
`stop_and_reply`、`executor_value.rs:2891-2895`）として確かめる：`x` が止まり終えたあと（`x:post_stop` と watcher への通知のあと）に
`"bye"` が dead letters に 1 件。送り手と受け手は今の実装どおり（受け手は `reply_to` に渡した dead letters）。件数だけでなく、
`x` の終わりより後であることを読む（記録用の watcher を同じ記録に書かせるなどで、順を取る）。

green（main で通り、直したあとも通る。壊さないために置く）：

| # | 操作 | 期待 |
|:---|:---|:---|
| K1 | `g` に `"stop-target"`。`g` の `receive` が `context.stop(&x)` | `g:pre_restart`、`y:post_stop`、`x:post_stop`、`g:post_restart` の順（`g` は `x` を待つ） |
| K3 | `g` の `Actor::supervisor_strategy` が、明示の `Directive::Stop` を返す one-for-one（試作は `SupervisorStrategy::one_for_one(10).with_decider(\|_, _\| Directive::Stop)`）。`x` に `"boom-x"`、続けて `g` に `"boom"` | K1 と同じ順。**今は無いテスト**（M4、案 C） |
| K4 | `g` の `Actor::supervisor_strategy` が `all_for_one(10, RestartWindow::Unbounded).with_decider(\|_, _\| Directive::Stop)`。`x` に `"boom-x"`、続けて `g` に `"boom"` | `g:post_restart` が `x:post_stop` のあとで、`s` も止まる（`system.is_actor_terminated(&s)` が真）。`g` は止めた子の両方を待つ。**今は無いテスト**（M2） |
| K5 | `x` を `one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(60 s))` で作る（`x` の生成のときの戦略）。`x` に `"boom-x"`、`run_until_idle`。ここで `x:pre_restart` と `x:post_restart` が 1 回ずつあること（1 回目は許された）を確かめてから記録を消す。続けて `x` に 2 回目の `"boom-x"`、`g` に `"boom"`、`run_until_idle` | K1 と同じ順。消したあとの記録に `x:pre_restart` は無く、`x`（同じ `ActorRef`、1 回目で再起動した個体）が止まる。`y` は 1 回目で作り直されない（`x` の `post_restart` は `pre_start` を呼ばない）ので、止まるのは最初の `y` である。時計は進めない（60 秒の窓をまたがない）。**今は無いテスト**（M3） |
| R5 | `x` に `"PoisonPill"` | R1 と同じ期待（今も原典どおり） |

K3〜K5 は、`g` が子の `Failed` を自分の `"boom"` より先に判断する順に頼る。`"boom-x"` を先に送り、`g` の `"boom"` との間に
`run_until_idle` を挟まない（K5 は 2 回目の `"boom-x"` と `g` の `"boom"` の間）。逆の順にすると、`g` が先に失敗し、失敗中の `g` は
子の `Failed` を取っておいて再起動のあとで判断する（`dispatch/sysmsg/SystemMessage.scala:274-276` の `Failed` は `StashWhenFailed`、
`ActorCell.scala:515-518` の `shouldStash` は `SuspendedState` でそれを取っておく、`:529`）。そのため `x` は `g` の生き残りとして
再起動してから止められ、期待は成り立たない（A4 の実測：main でも案 A でも
`["g:pre_restart", "g:post_restart", "x:pre_restart", "x:post_stop", "s:pre_restart", "s:post_stop", "s:post_restart", "y:post_stop", "x:post_restart", "x:post_stop"]`）。

K1 と既定の `pre_restart` の K2 は、今のテストが確かめている（M5 で 6 本、M1 で 7 本落ちる）ので、足さなくてよい。K3〜K5 の期待は
main 72aa4b3 と 860398c で実測した順である。原典が決めるのは「`g:post_restart` が止めた子の `post_stop` のあと」だけで（`:114` が
待ち、最後の子の終わりの `:345-350` で後半に進む）、`s` の記録の位置は確かめない。X（`context.system().stop` を `receive` の中で
呼ぶ）は書かない（#392）。

各テストが捕まえる変異（反論型のレビューの A6 で、案 A に 1 つずつ入れて確かめた。M6 は A2、M7 は A6）：

| 変異 | 捕まえるテスト |
|:---|:---|
| main の形（`Executor::stop` が呼び手を問わず印を付ける） | R1〜R4（R6 も） |
| M2：親の all-for-one の止める枝（`:4112`）を `stop` に戻す | K4 |
| M3：許しの無い Restart（`:4131`）を `stop` に戻す | K5 |
| M4：Stop（`:4134`）を `stop` に戻す | K3 |
| M5：`ActorContext::stop` を `stop` に戻す | K1（と既存の 6 本。増えた 1 本は `an_actor_stopped_while_its_restart_waits_for_children_sees_dead_letters_in_post_stop`） |
| M6：`mark_dying` の「表がその子を持つか」（`:249` の `self.holds(child)`）を消す | R3 の `s:post_restart`（`s` が自分の子でない `x` を待ち続け、`s:post_restart` が来ない。既存の 2 本も落ちる） |
| M7：`stop_from_context` が、持ち主でなく相手の親の表に印を付ける | R2・R3 |

制御された dispatcher で段を分ける形（子の終わりを止めておき、`g` の再起動を段ごとに見る）は足さない。上の変異はどれも、今の
手順（`run_until_idle` を 1 回）で本番の経路のまま捕まえられた（A6）。足りなかったのは、`x` がまだ表にいたことの確かめで、それは
上の「前提の確かめ」で足した。

**muse への申し送り**：

- 直すのは「直したあとの形」の 1〜3 だけ。`finish_recreate` の失敗の枝（`:4419-4423`）、`stop_user_guardian`（`:1637`）、
  `/user` の all-for-one の止める枝（`:4067`）、`stop_children_and_wait`、
  `ActorSystem::stop`、`WeakActorSystem::stop`、`stop_and_reply`、`PoisonPill` の枝は変えない
- `mark_dying` の「表がその子を持つときだけ」（`:249`）が、原典の `:133` の条件になる。`stop_from_context` で同じ判定を
  重ねない
- 走っている実行から呼び手を推す形（案 C）は採らない（K3 が落ちる）
- doc：`Executor::stop` の doc（`:2455-2463`）の「its parent counts it among the children that are to die」を消し、
  `stop_from_context` の doc に原典の `Children.stop` と `:133` の条件を書く。`ActorContext::stop` の doc（`actor_context.rs:561-568`）に、
  自分の子のときだけ親の表に印が付くことを足す

**Quint**（`actor_termination.qnt` を直した。新しくは書かない）：

この差は、再起動の前半と後半の間で親が子を待つか（`restartActor` の `WRecreation`）に当たる。モデルは、親でない呼び手の `stop`
が印を付けない点では前から原典の側だったが、**判断の Stop が印を付けていなかった**（`handleFailed` の `stopAll` が `Terminate` を
送るだけ）。原典の判断の Stop は `context.stop(child)` で印を付ける（`actor/FaultHandling.scala:565`・`:677`）。直す前のモデルでは、
判断で止めた子を待ちながら再起動する親の状態に届かなかった（下の (b) の `deep_marksAChildWithoutWaiting` が 0 本）。そこで次を
直した：

- `handleFailed` の止める枝（Stop、許しの無い Restart、all-for-one）が、止めた子を `toDie` に入れる
- ghost の `asked`（親が自分で止めた個体の集合。`Terminate`、`faultCreate`、子を止める `preRestart`、判断の Stop で足す）と、2 つの
  印：`restartWaitedForAnUnaskedChild`（子を残す再起動が、親が止めていない子を待った）、`restartedBeforeAnAskedChildEnded`
  （親が止めた子がまだ表にいるうちに `postRestart` が走った）
- 不変条件 `restartWaitsForWhatTheParentStopped`（2 つの印が立たない）を `invariant` に足した
- 誤りのモード 2 つ：`MarkAnyStop`（`stop` が呼び手を問わず親の `toDie` に印を付ける。main の `Executor::stop`）、
  `UnmarkedStopDecision`（判断の Stop が印を付けない。直す前のモデルと案 C）
- run 4 本：`aChildStoppedFromOutsideIsNotWaitedForTest`、`aChildStoppedByADecisionIsWaitedForTest`（Fixed）、
  `markAnyStopWaitsForAChildStoppedFromOutsideTest`、`unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest`（誤り）
- `step` は変えていない（新しい action は足していない）

オーナーの決まりの確かめ（2026-11-29、quint 0.32.0）。この worktree に `node_modules` が無いので、
`scripts/quint_actor_termination_evidence.py` の写しの `QUINT` だけを、PATH の quint 0.32.0（`package-lock.json` の版と同じ）に
向けて流した。`scripts/quint-check-specs.sh` はそのままは流しておらず、同じ手順（`quint typecheck`、`quint test` の 60 本、
`quint run --invariant=invariant` の 20 手）を手で流した：

**(a) 壊した版で違反する**：

| 確かめ | 結果 |
|:---|:---|
| 直す前の試し：`MarkAnyStop` だけを足し、前からある不変条件（`restartWaitsForWhatTheParentStopped` の無い `invariant`）で流す（20 手・2 万本と 40 手・2 万本） | 違反なし。前からある不変条件は、親が誰を待つかを見ていなかった。そのため不変条件を足した |
| `run markAnyStopWaitsForAChildStoppedFromOutsideTest` | 外から止めた `c1` を、子を残す再起動の `p` が `WRecreation` で待ち、`restartWaitsForWhatTheParentStopped` が破れる |
| `run unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest` | 判断で止めた `c1` がまだ開いているうちに `p` の `postRestart` が走り（`restarts == 1`）、同じ不変条件が破れる |
| `controls --seed 0x1`（各誤りの run のモードを Fixed にした写し） | 新しい 2 本とも Fixed では落ちる（誤りに頼っている）。ほかの行も期待どおり。`UNEXPECTED` 0 行 |
| `modes --seed 0x1`（各誤りのモードから始める `quint run`、20 手・1 万本） | `MarkAnyStop` 1/1、`UnmarkedStopDecision` 1/1。乱数の探索でも見つかる。0/1 は `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、`SuspendThePerpetrator` で、前の計測（11.13.11 の表、11.13.20）と同じ顔ぶれである（run が固定する） |
| `mutants --seed 0x1` | 11 行とも期待どおり（`UNEXPECTED` 0 行）。判断の Stop が印を付けるように直しても、前の壊した版の結果は変わらない |
| 補足（反論型のレビューの A8） | `UnmarkedStopDecision` も、前からある不変条件だけでは見つからない（20 手と 40 手、2 万本で違反なし）。判断の Stop の印をモデルで守るのは、新しい不変条件 `restartWaitsForWhatTheParentStopped` と run `aChildStoppedByADecisionIsWaitedForTest` だけである。ghost の `asked` は `toDie` と同じ所で書くので、両方を一緒に落とす誤りは不変条件では見えない。その誤りは、その run の `wait == WRecreation and toDie == Set("c1")` が捕まえる（読み。この変異は流していない） |

**(b) 各 action と枝が起きる**（`witnesses --seed 0x1`、20 手・1 万本）：7 つの action はすべて起きる（`spawn` 10000、`send` 9993、
`stop` 9993、`runSys` 10000、`receive` 2048、`tellRest` 7873、`killGuardian` 1346）。判断の Stop の枝 `sys_failedStop` は 986 本。
足した 2 つの深い状態は、**その状態を見た跡の本数**である：`deep_marksAChildWithoutWaiting`（どれかのアクターの `toDie` が空でなく、
`wait` が `WNone`。原典の `UserRequest` の表の形）が 986 本、`deep_aStoppingChildKeepsARecreate`（`Termination` で待つアクターが
`Recreate` を取っておいている）が 546 本。どちらも状態だけを数え、印を付けた呼び手（`asked` や判断の Stop の枝）や、`Recreate` を
送った再起動を区別しない。由来は固定の run に結び付ける：前者の由来（判断の Stop が印を付け、親は何も待たない）は
`aChildStoppedByADecisionIsWaitedForTest`、後者の由来（親でない呼び手が止めた子を、待たなかった再起動が生き残りにする）は
`aChildStoppedFromOutsideIsNotWaitedForTest` が固定する。直す前の
spec を同じ seed で流すと、`deep_marksAChildWithoutWaiting` は **0 本**（届かなかった）、`deep_aStoppingChildKeepsARecreate` は
533 本、`sys_recreateWaits` は 114 本（直したあと 116）、`sys_childTermFinishesRecreate` は 5 本（同 4）、`deep_waitsInRecreation`
は 149 本（同 152）。`step` を変えていないので、ほかの枝の数もほぼ同じである。「判断で止めた子を、子を残す再起動が待つ」状態だけを数える
witness は置いていない。その状態に届くことの根拠は、`aChildStoppedByADecisionIsWaitedForTest` と、乱数の探索で
`UnmarkedStopDecision` の違反が見つかること（上の `modes` の 1/1）である。モデルの p は 1 つの戦略（`afo`）しか持たず、all-for-one
で複数の子を止める形（K4）と、窓のある上限で許しが出ない形（K5）を枝ごとに確かめる run は無い。K4・K5 は Rust 側のテストで
確かめる（テストの申し送り）。直したモデルを `invariant` で 20 手・2 万本と
40 手・2 万本流して、違反は無かった。`quint test` は 60 本とも通る（前の 56 本と足した 4 本）。

**#335 の入った spec での流し直し**（860398c に載せ直したあと。#335 の `DecideUnderADownGuardian` と ghost を合わせた spec）：
`quint test` は 62 本とも通る。`invariant` を 20 手・2 万本と 40 手・2 万本（seed `0x1`）で流して違反なし。証拠のスクリプトの `all`
（seed `0x1`）は `UNEXPECTED` 0 行で、`MarkAnyStop` と `UnmarkedStopDecision` は `modes` で 1/1、`controls` の 2 本は Fixed で落ちる。
0/1 のモードは上の 4 つと #335 の `DecideUnderADownGuardian`（#335 の run が固定する。11.13.21）。(b) の数は上と同じだった
（`sys_failedStop` 986、`deep_marksAChildWithoutWaiting` 986、`deep_aStoppingChildKeepsARecreate` 546、`sys_recreateWaits` 116）。

**(c) 本番との対応**（行は今の main 4e8ab9f。`executor_value.rs`）：

| モデル | 本番（直したあと） |
|:---|:---|
| `stop(n)`（`toDie` を書かない） | `Executor::stop`（`:2464-2479`）。`ActorSystem::stop`、`WeakActorSystem::stop`、`stop_and_reply`（`:2891-2895`）、`PoisonPill`（`:3313-3319`）、`ActorContext::stop` で相手が自分の子でないとき（`stop_from_context` の表が相手を持たない） |
| `handleFailed` の止める枝（`stopAll`。止めた子を `toDie` に入れる） | `apply_directive` の `:4112`、`:4131`、`:4134` から `stop_from_context` |
| `restartActor` の `stopKids` | 既定の `pre_restart` の `stop_children_of`（`:2449-2453`）から `stop_from_context` |
| `handleTerminate`、`faultCreate` の `toDie: y.children` | `stop_children_and_wait`（`:2440-2446`）の `wait_for_all_children`（`:256-263`） |
| `toDie` | `ParentEntry.dying`（`:198`）と `mark_dying`（`:248-252`） |
| ghost の `asked` と 2 つの印 | 本番に無い（確かめのための記録） |
| `MarkAnyStop` | 今の main の `Executor::stop` の印（`:2473-2475`。5eaad7b では `:2295-2297`） |
| `UnmarkedStopDecision` | 直す前のモデル、と案 C |

**(d) 確かめた範囲と、見られないもの**：

- 確かめた範囲：上の run と抜き取りの探索（20 手・1 万〜2 万本、40 手・2 万本）。探索で違反が出なかったことは、流した範囲で
  反例を見なかったという意味で、成り立つことの証明ではない
- 見られないもの：どの実行が印を書くか（段 5 の実行の重なり。1 手で 1 アクターの 1 通）。親が `receive` で自分の子を止める形は
  action として足していない（判断の Stop と同じ状態になる。子が `toDie` にいて、親は何も待たない）。ガーディアン（ROOT は `toDie`
  を持たない）と function ref の親の印。フックの記録の順（`y:post_stop` などの位置）。`post_restart` の失敗の印（モデルの
  `finishRecreate` の失敗は自分の `handleTerminate` に進むだけで、親の `toDie` を書かない。本番は子の実行で書き、原典は親の判断の
  Stop で書く。#301）。`Termination` で待つインスタンスの無いアクターの作り直し（#348。モデルは fraktor の形で、取っておいて捨てる）

**PR #439 のレビューでの直し（2026-11-29、65f1e17 に対して、quint 0.32.0）**：CodeRabbit の指摘で、`MarkAnyStop` の穴を直した。
親が `WRecreation` で待ち始めたあとに、外から `stop` で子が止められると、`MarkAnyStop` の `stop` はその子を親の `toDie` に足し、
親はその子も待つ。ところが印 `restartWaitedForAnUnaskedChild` は `restartActor` でしか立たなかったので、
`restartWaitsForWhatTheParentStopped` はこの待ちを見逃していた。直したこと：

- `stop` の `MarkAnyStop` の枝で、親の `wait` が `WRecreation` で、子が `asked` に無いときに、`restartWaitedForAnUnaskedChild`
  を立てる。条件は `restartActor` の印と同じ（親が自分で止めていない子を、再起動の待ちに足した）。Fixed の `stop` は `toDie` を
  書かないので、振る舞いは変わらない
- run 2 本：`aChildStoppedFromOutsideDuringTheRestartWaitIsNotWaitedForTest`（Fixed。判断の Stop で止めた `c1` を `p` が
  `WRecreation` で待つ間に、`c2` を外から止める。`p` は `c1` だけを待ち、`c1` が消えたところで `postRestart` が走り、`c2` は
  そのあとで消える）と、`markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest`（同じ順を `MarkAnyStop` で流し、`c2` が `toDie`
  に入り、不変条件が破れる）。`quint test` は 64 本とも通る（62 本と足した 2 本）

(a) 壊した版で違反する：

| 確かめ | 結果 |
|:---|:---|
| Fixed の新しい run を、モードだけ `MarkAnyStop` にした写し | 落ちる。ただし落ちるのは `toDie == Set("c1")` の期待で、印を足す前の spec でも同じに落ちる。この run は順を固定するもので、印の直しの証拠にはならない |
| `markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest` を、印を足す前の `stop` に戻した写し | 落ちる（`c2` は `toDie` に入るが、不変条件は破れない）。直したあとの spec では通る。印の直しを固定するのはこの run である |
| `all --seed 0x1`（証拠のスクリプト。スクリプトは変えていない） | `UNEXPECTED` 0 行。`mutants` の 11 行は前と同じ。`modes` は `MarkAnyStop` 1/1、`UnmarkedStopDecision` 1/1 で、0/1 は前と同じ 5 つ（`DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、`SuspendThePerpetrator`、`DecideUnderADownGuardian`）。`controls` は新しい `MarkAnyStop` の run も Fixed で落ちる |

(b) 各 action が起きる：`witnesses --seed 0x1`（20 手・1 万本）の表は、65f1e17 の spec を同じ seed で流した表と 1 行も違わない
（`step` は Fixed で走るので、`MarkAnyStop` の枝の直しは数に出ない）。7 つの action はすべて起きる（`spawn` 10000、`send` 9993、
`stop` 9993、`runSys` 10000、`receive` 2048、`tellRest` 7873、`killGuardian` 1346）。`sys_failedStop` 986、`sys_recreateWaits` 116、
`deep_waitsInRecreation` 152。

(c) 本番との対応：上の表の「ghost の `asked` と 2 つの印」の行に、`MarkAnyStop` の `stop` でも `restartWaitedForAnUnaskedChild`
も立てることを、この追記で足した（本番に無いのは同じ）。`MarkAnyStop` の行（今の main の `Executor::stop` の印）は、`WRecreation` で待つ親の
表にもあとから印を付ける形まで写すようになった。ほかの行は変わらない。

(d) 確かめた範囲：上の (d) と同じ。足したのは、`WRecreation` に入ったあとの外からの停止という順を、Fixed と `MarkAnyStop` の
run で固定したことである。`scripts/quint-check-specs.sh` は通る（`invariant` を 20 手・1 万本で違反なし）。

**差の一覧の行**（2026-11-29 の 2 つのレビューのあとで直した）：`docs/pekko-differences.md` の #347・#301・#348 の行を、「今の main
（4e8ab9f）」と「#347 の設計の目標」を分けて書き直した。#347 の行は、今の main の一律の印と、目標（親自身の停止だけが印を
付ける。ガーディアンの表への原典の印は写さない理由）を書く。#301 の行には、`finish_recreate` の失敗の印（#347 から移した）と
その原典の行（`dungeon/FaultHandling.scala:298-314`、`actor/FaultHandling.scala:565`・`:677`、`dungeon/Children.scala:132-145`）を
足した。#348 の行は、空だった原典の欄を埋め、起きる条件 (1)(2) を分け、#347 のあとで (2) が届くことと、(2) を確かめるのに要る順を
足した。

#347 を直す PR が #347 の行を閉じるときの文：

```text
| 一時的（原典どおりに戻す） | `mark_dying` を書く呼び手 | `dungeon/Children.scala:132-145`、`ActorSystem.scala:970-979`、`ActorRefProvider.scala:328・357` | 戻した（#347）。`Executor::stop` の一律の印を外した。親の表に印を付けるのは、自分の子を止める `ActorContext::stop`、既定の `pre_restart`、監督の判断の Stop で、`Terminate` と開始のやり直しは子のすべてを待つ子にする。`ActorSystem::stop`、子が自分を止める停止、ほかのアクターの停止は印を付けない。原典のトップレベルへの `StopChild`（ガーディアンの `context.stop`）など、ガーディアンの表への印は、読む所が無いので写さない（設計 §11.13.23 の「ガーディアン」）。`post_restart` の失敗の印は #301 の行 | #347 | ずれを戻す列（`work/design-queue.md` の 6c） | closed |
```

issue #347 の本文は、まだ `finish_recreate` の失敗の印も #347 の範囲として書いている。#301 に移したことを issue にも書く（運用担当）。

**前の節の #347 への指し**：前提 3、11.13.4 の規則 2 の下、11.13.11 の対応表と (d)、11.13.12 の `mark_dying`、11.13.18 の 7 に、
この節への指しを足した（中身はこの節に置き、前の節の文は変えない）。

#### 11.13.24 #348：止まる途中で開始に失敗したアクターへの `Recreate` を原典どおりにする（2026-11-29）

[Issue #348](https://github.com/fraktor-io/fraktor-rs/issues/348) の設計である。一時的なずれは、ほかの移植より先に戻す（オーナー決定、
2026-11-28）。#347 と触る所が重なるので、#347 の枝（`wip/347-mark-dying` の fb0a114。main 4e8ab9f に #347 の設計 3084003 と red を
重ねたもの）の上で書いた。`crates/` の本番のコード（テストでない所）は、fb0a114 と main 4e8ab9f で同じである。そのため、fraktor の
行は断りの無いかぎり main 4e8ab9f の `executor_value.rs` のもの、原典の行は Apache Pekko v2.0.0 の
`actor/src/main/scala/org/apache/pekko/actor/` からのものである。

**2 本のレビューでの直し**（2026-11-29、d706c4d に対して。反論型（Pekko v2.0.0 を sbt で走らせた）と助言型の 2 本。採否は
運用担当が決めた）：

- `handle_terminate` の早い戻りを #348 の範囲に入れ、原典どおり、止まる途中でももう一度子に止めを送る形にした（下の「直した
  あとの形」の 5）。原典の `terminate` は毎回 `children.foreach(stop)` を走らせる（`dungeon/FaultHandling.scala:188`）。#348 の
  直しで「止まる途中の親の下に、作り直されて生きた子」ができるので、この差が外に出る。入れないと、もう一度止めても止まらない親が
  残り、main より悪くなる（退行）。Quint の `handleTerminate` も合わせ、狭めた不変条件を見直した（下の Quint）
- 原典の側の根拠を、コードの読みから **Pekko v2.0.0 の実測**（sbt、一時の spec。反論型レビューの試作）に替えた
- `Error` の publish の差を #438 にした（下の「見つけた別の差」）
- テストの入力を決めた（G1 の順、R1・R2 の完全な列と部分順、R3 の親のフック、再停止の red の R4・R4G）
- 原典の行の読みを直した（`faultRecreate` の正常の枝、`faultResume` の枝、`faultCreate` の assert の根拠、最後の停止予定の子）

テストの前に決めることは残っていない（0）。前の版で上げた 2 つは、運用担当が答えた：

1. 既定の戦略で「自分を止めてから失敗する親が、もう一度止められるまで止まり終わらない」形（R3。Pekko と同じ）は、運用担当がオーナーに、
   Pekko v2.0.0 の実走の結果と送り直しを #348 に入れる決めとあわせて知らせた。Pekko どおりの帰結なので、伺いは要らず、テストを止めない
2. main への載せ直しは書き手がした（上の「行の対応」）。#347 の `.qnt`（fc51f1d の `stop` の印と run 2 本）が入ったので、Quint の数を
   測り直した（下の (a)(b)）

**行の対応**：#347 は main に入った（b75608a、PR #439）。b75608a の本番のコード（テストでない所）は #347 の 5542ab2 と同じである。
この枝は main 49582f6（b75608a に差の一覧の #438・#440・#441 の行を足した PR #442。本番は b75608a と同じ）の上に載せ直した
（2026-11-29。衝突は差の一覧の #348 の行だけで、#347 の行は main の文を残した）。この節の 4e8ab9f の行は、今の main では次のとおり
ずれる（関数の先頭の行）：

| 関数 | main 4e8ab9f | main 49582f6（= b75608a = 5542ab2） |
|:---|:---|:---|
| `WaitReason::Termination` | `:178` | `:177` |
| `ParentEntry::is_terminating`、`wait_for_all_children` | `:242`、`:256` | `:241`、`:255` |
| `Executor::is_terminating`、`is_waiting`、`parent_entry` | `:624`、`:629`、`:673` | `:623`、`:628`、`:672` |
| `system_invoke`、`stash_state`、`should_stash` | `:2302`、`:2336`、`:2347` | `:2300`、`:2334`、`:2345` |
| `handle_create`、`stop_children_and_wait` | `:2380`、`:2440` | `:2378`、`:2438` |
| `handle_terminate`（早い戻りは b75608a の `:2498-2500`） | `:2488` | `:2496` |
| `handle_child_terminated` | `:2581` | `:2589` |
| `fault_resume`、`fault_create`、`finish_create`、`fault_recreate` | `:4249`、`:4268`、`:4279`、`:4308` | `:4263`、`:4282`、`:4293`、`:4322` |

**#347 を前提にした所**：#347 の本番（11.13.23 の案 A：`Executor::stop` は印を付けず、親が自分の子を止めるときだけ
`stop_from_context` が親の表に印を付ける）は main b75608a に入り、この枝はその上にある。この節で「#347 のあと」と書く所は、
その本番を前提にしている。載せ直したあとで、main 49582f6 の上に「直したあとの形」の 1・3・4・5 と反論型の一時のテスト 8 本を
使い捨ての worktree で組んで流した。R1・R2・R3・G1・G2・R4・R4G・R4-gp の記録は下の期待と 1 行も違わず、今の main の形（3 つの
切り替えを戻した形）の列も下の「今の実測」と同じだった。`cargo test -p fraktor-actor --all-features --no-fail-fast` は 1537 本が
通り、0 本落ち、1 本が ignored だった。最初の試作では、11.13.23 の文から案 A を組んで使った（下の「試作」）。反論型レビューは #347 の本番
5542ab2 の上で R1・R2・R3・G1・G2 を流し、記録は案 A の上の実測と 1 行も違わなかった。前提にしたのは、起きる条件の (2) と、
テストの R2・G1 である（G1 の記録の列も、#347 の前の main では g0 が c1 を待つので成り立たない）。
直す関数（`stash_state`、`fault_recreate`、`handle_terminate`）は、#347 の触る関数（`stop`、`stop_from_context`、`stop_children_of`、`apply_directive` の
止める枝、`ActorContext::stop`）と重ならない。

**原典の振る舞い**：

止まる途中（`Termination`）で、開始に失敗したアクター（インスタンスが無い）に `Recreate` が届くと、作り直されて、suspend されたまま
残る。筋は次のとおりである。

1. **`Termination` は「子を待つ」状態ではない**。`calculateState`（`ActorCell.scala:501-504`）は、`waitingForChildrenOrNull`
   （`dungeon/Children.scala:203-206`）が `null` でなければ状態 2、`mailbox.isSuspended` なら状態 1 を返す。`WaitingForChildren` を
   継承するのは `Recreation` と `Creation` だけで（`dungeon/ChildrenContainer.scala:58-59`）、`Termination`（`:60`）は継承しない。
   `terminate` は suspend を 1 つ足す（`dungeon/FaultHandling.scala:203`）ので、`Termination` で待つアクターは状態 1 である
2. **状態 1 で取っておくのは `Failed` だけ**。`shouldStash`（`ActorCell.scala:515-520`）は、状態 1 では `StashWhenFailed` だけを
   取っておく。`Failed` は両方を継承し（`dispatch/sysmsg/SystemMessage.scala:274-277`）、`Recreate`（`:231`）、`Suspend`（`:236`）、
   `Resume`（`:241-242`）は `StashWhenWaitingForChildren` だけを継承する。そのため `Recreate` は `faultRecreate` に、`Suspend` は
   `faultSuspend` に、`Resume` は `faultResume` に届く（`ActorCell.scala:535-537`）。取り置きの状態をまとめると次のとおりである
   （状態が下がると、取っておいた列が残りの前に戻り、改めて判定される。`ActorCell.scala:545-548`）：

   | 状態 | 原典の条件（`calculateState`） | 取っておくもの |
   |:---|:---|:---|
   | 0 | 子を待たず、suspend されていない | なし |
   | 1 | suspend されている（`Termination` で待つアクターを含む） | `Failed` |
   | 2 | `Creation` か `Recreation` で子を待つ | `Failed`、`Recreate`、`Suspend`、`Resume` |

   `Create`（`SystemMessage.scala:226`）、`Terminate`（`:247`）、子の終了の知らせ（`DeathWatchNotification`、`:280`）は、どの状態でも
   取っておかない
3. **`faultRecreate` の最初の枝**（`dungeon/FaultHandling.scala:92-96`）：`actor eq null` なら、event stream に
   `Error(path, clazz, "changing Recreate into Create after " + cause)` を publish し（`:94-95`）、`faultCreate` に進む（`:96`）。この枝は
   `isNormal` の検査（`:97`）より**前**にあるので、止まる途中でも作り直しに落ちる。インスタンスがあり `isNormal` が偽（止まる途中）
   なら、`faultResume(causedByFailure = null)`（`:115-117`。注記は「need to keep that suspend counter balanced」）で suspend を 1 つ
   解き、子のすべてに原因なしの `Resume` を送る（`:145-151`、`dungeon/Children.scala:216-222`）。再起動はしない。インスタンスがあり
   `isNormal` が真なら（子の表が普通の表か、理由が `UserRequest` の `TerminatingChildrenContainer`、`dungeon/ChildrenContainer.scala:219`。
   後者は #347 の `dying` に印があり `waiting` が `None` の形）、普通の再起動である：`preRestart`（失敗しても `Error` を publish して
   続く、`:102-108`）、`clearActorFields`（`:110`）、子を待てば `Recreation`、待たなければその場で `finishRecreate`（`:113-114`）。
   R2 の 3 回目の開始はこの枝を通る
4. **`faultResume` の枝**（`dungeon/FaultHandling.scala:136-152`）：`actor eq null` なら `Error`（「changing Resume into Create after」と
   原因。原因の無い `Resume` では `null`）を publish して `faultCreate`（`:137-140`）。インスタンスがあり fatal で原因つきなら、`Error`
   （「changing Resume into Restart after」）を publish して `faultRecreate`（`:141-144`。Create に回す文言とは別の枝で、#301 の範囲）。
   それ以外は suspend を 1 つ解き、原因つきのときだけ失敗の記録を消し（`:149-150`）、子に `Resume` を送る（`:151`）。原因を持つ
   `Resume` は張本人の子にだけ届き、ほかの子には原因なしで届く（`dungeon/Children.scala:216-222`）
5. **`faultCreate` が `Termination` を上書きする**（`:158-169`）：`:159` の assert（suspend されている）は `terminate` の suspend で
   成り立つ。`:160` の assert（`perpetrator == self`）は、開始の失敗の時点で成り立つ。`preStart` の失敗では `create` 自身が
   `setFailed(actor.self)` を書き、インスタンスを消す（`ActorCell.scala:683-684`）ので、`handleInvokeFailure` の `setFailed(self)`
   （`:222`）は記録が無いときの枝で、ここでは通らない（`terminate` の `setFailed(self)`、`:205`、も同じ値を書く）。受信の期限を消し
   （`:162-163`）、`children.foreach(stop)`（`:166`）で前の試みの子に `Terminate` をもう一度送り、`setChildrenTerminationReason(Creation())`
   （`:168`）が、`TerminatingChildrenContainer` の理由を `Creation` で上書きする（`dungeon/Children.scala:181-187` の
   `c.copy(reason = reason)`）。止まる途中だった子がいるので、真が返り、子を待つ（子の表が `TerminatingChildrenContainer` で
   なければ偽が返り、その場で `finishCreate` に進む）
6. **最後の停止予定の子の終わりで作り直す**：`removeChildAndGetStateChange`（`dungeon/Children.scala:246-263`）は、`toDie` が空に
   なった所で（表にいる子のすべてが消えた所ではない。`dungeon/ChildrenContainer.scala:181-187`）、理由 `Creation` の表を普通の表に
   戻して `Some(Creation())` を返す。`handleChildTerminated` は、インスタンスがあれば戦略の `handleChildTerminated` を先に呼び
   （`dungeon/FaultHandling.scala:331-340`。開始に失敗した c1 にはインスタンスが無いので呼ばない）、理由で後半を選び、`finishCreate`
   に進む（`:347`）。`finishCreate`（`:171-178`）は `resumeNonRecursive()` を **1 回だけ**呼び（`:172`）、`clearFailed()`（`:173`）、
   `create(None)`（`:174`）で新しいインスタンスを作り、`preStart` がもう 1 回走る。2 回目の `preStart` も失敗すれば、
   `handleInvokeFailure`（`:175-177`）で普通の開始の失敗の処理に戻る（テストの入力では 2 回目は成功する）
7. **suspend されたまま残る**：suspend の数は、開始の失敗（`:218`）で 1、`terminate`（`:203`）で 2、`finishCreate`（`:172`）で 1 に
   なる（この収支は、そのほかに足される `Suspend` が無いときに限る。R3 の c1 のように親の失敗の `Suspend` も受けると、1 つ多く残る。
   下の R3 の「Quint との違い」）。止める要求は消え（理由はもう `Termination` でない。`isTerminating` は偽、`dungeon/ChildrenContainer.scala:218`）、
   アクターは生きたまま通常のメッセージを取らない。あとでもう一度止めると、`terminate` が子の無い所から `finishTerminate` に進み
   （`dungeon/FaultHandling.scala:200-210`）、新しいインスタンスの `postStop` が走り、列のメッセージは dead letters へ流れる
8. **止まる途中のアクターにもう一度 `Terminate` が届くと、子に止めを送り直す**（`terminate`、`dungeon/FaultHandling.scala:180-211`）：
   `children.foreach(stop)`（`:188`）は `wasTerminating` を読む（`:198`）より**前**にあり、毎回走る。子のすべてに `Terminate` を送り、
   `shallDie` で `toDie` に足す（`dungeon/Children.scala:132-145`）。`setChildrenTerminationReason(Termination)` は真を返し（`:200`）、
   `wasTerminating` が真なので、suspend（`:203`）、`setFailed(self)`（`:205`）、`Debug` の「stopping」（`:206`）は 2 回目には行わない。
   受信の期限の取り消し（`:181-182`）と `unwatchWatchedActors`（`:185`）は毎回走るが、2 回目には何も変えない

止める要求が消えることの帰結（**Pekko v2.0.0 で実測**。sbt で一時の spec を `actor-tests` に足して流した。反論型レビューの試作）：
作り直されたアクターは、自分か祖先がもう一度止められるまで終わらない。その子を `toDie` に持つ親（親が自分で止めた子なら、親の表に
印がある）は、その子の `ChildTerminated` を待つ間、先へ進まない。親の `terminate` は `finishTerminate` に進まず（`:345-350` の
`Termination` に来ない）、子を残さない再起動や開始のやり直しの待ちも終わらない。親の再起動の待ちが終わらなければ、親の失敗の
`Suspend` を受けた兄弟も、親の後半の `Recreate`（`:293-297`）を受けないので suspend されたまま残る。止まり終わらないのは、**誰も
止めを送り直さない間だけ**である。8 のとおり、止まる途中の親か祖先をもう一度止めると、`Terminate` が作り直された子まで届き、
子は子の無い所から閉じて（`:200-210`）、親も閉じる。実測（条件 (3) の筋のあと。下の R3）：

| 筋のあとの操作 | Pekko v2.0.0 |
|:---|:---|
| 何もしない | 約 2 秒、p の `Terminated` も c1 の `Terminated` も来ない。`p:pre_restart`、`p:post_restart`、`p:post_stop` は無い |
| `system.stop(p)` をもう一度 | `c1:post_stop`、`p:post_stop`。c1 と p の `Terminated` が来る |
| gp > p > c1 で `system.stop(gp)` | `c1:post_stop`、`p:post_stop`、`gp:post_stop` |
| `/user` に `PoisonPill` | `whenTerminated` が 5 秒以内に終わる。`c1:post_stop`、`p:post_stop` |
| `system.terminate()` | `whenTerminated` が 5 秒以内に終わる |
| `system.stop(c1)` | `c1:post_stop`、`p:post_stop` |

止める要求が消えるより**前**に `/user` が止まり始めていた順（`/user` の `Terminate` のあとで子が作り直される）は、Pekko でも流して
いない（コードの読み：`/user` はもう一度止められないかぎり送り直さないので、系の終わりはそこで止まる。`system.terminate()` は
`/user` に `Terminate` をもう一度送る（`ActorSystem.scala:1143-1148` の `guardian.stop()`）ので終わる）。fraktor の `ActorSystem::terminate` は `stop_all` でセルを直接捨てる（差の
一覧の #271 の行）ので、この順でも系は終わる。fraktor の `stop_user_guardian`（b75608a の `:1624-1638`）は 2 回目の呼び出しで
何もしないが、原典でも `/user` は止まる途中で通常のメッセージ（`PoisonPill`）を取らないので、外から見える差は `system.terminate()`
の経路（#271）だけである。下の Quint の (b) は、止まり終わらない状態と、もう一度止めて終わる状態の両方に届くことを見た。

**届く条件**（1 つずつ。どれも「開始に失敗し、前の試みの子を待って `Termination` にいる、インスタンスの無いアクター c1」に、
`Recreate` か `Resume` が届く筋である。c1 に子がいなければ、`terminate` がその場で閉じるので届かない）：

| # | 条件 | 原典の行 | fraktor で |
|:---|:---|:---|:---|
| (1) | 親 p の、c1 自身の開始の失敗への判断が Restart。one-for-one は `restartChild(child, cause, suspendFirst = false)`（`actor/FaultHandling.scala:674-675`）、all-for-one は `:562-563` | 既定の decider は開始の失敗に Stop（`:219`）なので、既定の戦略では起きない | 届く。`SupervisorStrategy::one_for_one_restarting_initialization_failures`（`supervisor_strategy.rs:166`）か、Restart を返す decider。テストの R1 |
| (1') | p の判断が Resume（`resumeChild` が `Resume(cause)` を送り、`faultResume` の `:137-140` が `faultCreate` に落ちる） | 同上 | 届かない。fraktor には `Directive::Resume` が無い（`directive.rs:26-31`。11.13.7） |
| (2) | p が子を残す `preRestart` で再起動し、後半が生き残りの c1 に `Recreate` を送る（`dungeon/FaultHandling.scala:280`、`:293-297`）。c1 は、親でない呼び手に止められて（p の `toDie` に無く、p は c1 を待たない）、まだ p の表にいる。p は c1 の `Failed` をまだ判断していない（p が先に Stop を出すと印が付き、p は c1 を待つ。`actor/FaultHandling.scala:677`、`dungeon/Children.scala:132-145`） | 届く | **#347 のあと**届く（今の main では `Executor::stop` が印を付け、p が c1 を待つので、生き残りにならない）。ただし下の「(2) と判断の順」 |
| (3) | c1 の親 p が止まる途中（インスタンスがあり `Termination`）で `Recreate` を受け、`faultResume(null)`（`:115-117`）の `resumeChildren`（`dungeon/Children.scala:216-222`）が c1 に `Resume` を送る。p の `terminate` が c1 にも `Terminate` を送るので、c1 は `Termination` にいる | 届く。**既定の戦略でも届く**：p の `receive` が `context.stop(self)` のあとで投げると、`Terminate` が p の列で `Recreate`（p の親の判断）より前に並ぶ | 届く（この直しのあと）。既定の戦略で、試作で実測した（テストの R3）。Pekko v2.0.0 でも同じ筋を実測した（上の帰結の表）。Quint の探索もこの筋を見つけた（下の (b)。run `aStoppingParentsResumeCreatesAFailedStartAgainTest`） |

(1) と (2) は p の戦略か `pre_restart` が既定でないときに限るが、(3) は既定のままで起きる。p は、自分か祖先がもう一度止められる
まで止まり終わらず（c1 が作り直されて終わらないので、p の `Termination` の待ちが終わらない）、c1 は suspend のまま残る（R3）。
もう一度止めると、c1、p の順に止まる（R4）。

**(2) と判断の順**：(2) の順では、p は失敗して suspend されている（状態 1）ので、c1 の `Failed` を取っておき（`ActorCell.scala:515-518`）、
再起動の後半で suspend が解けた所で戻して判断する（`:545-548`）。この判断は、生き残りへの `Recreate` を送った**同じ p の実行の中**
で続く。既定の decider なら Stop で（`actor/FaultHandling.scala:219`、`:677`）、c1 の列では `Terminate` が `Recreate` のすぐ後ろに
並ぶ。c1 は `Recreate` で `Creation` に移り、続く `Terminate` で `terminate` が `Creation` を `Termination` に戻す（`wasTerminating`
は偽、`dungeon/FaultHandling.scala:198-205`。suspend がもう 1 つ足される）。c1 の子が終わるのはその後なので、c1 は止まる。フックの
列と、開始と停止の結果は今の fraktor と同じで、違うのは event stream の `Error`（3 の `:94-95`）である（この比べは、この順に固定した
ときの開始と停止の結果と、`Error` に限る。dead letters は比べていない）。ただし、これは c1 の列に `Recreate`、
`Terminate`、g の終了の知らせの順で並ぶときに限る。原典の 1 つの実行が決めるのは、同じ p からの `Recreate` が Stop の `Terminate`
より先に積まれることだけで、g の終了の知らせが別の dispatcher からその間に届けば、`finishCreate` と 2 回目の `preStart` が
`Terminate` より先に走り（`:168-174`、`:345-348`）、c1 は作り直されてから止まる（2 回目の `preStart` と `postStop` が走る）。G1 は、
手で回す dispatcher で前者の順に固定したテストである（下の G1 の前提の確かめ）。そのため、(2) の差が見えるのは、この順では p の判断が
Stop でないとき（fraktor では Restart）だけである。Restart なら、判断の `Recreate` は c1 の `Creation` の待ち（状態 2）で取っておかれ、
`finishCreate` のあとに戻って c1 を再起動する（テストの R2）。

**fraktor の今**（main 4e8ab9f。#347 の案 A はこの行を変えない）：

| 所 | 行 | 今の形 | 原典と |
|:---|:---|:---|:---|
| 状態の計算 `stash_state` | `:2336-2344`（`:2337`） | `is_waiting`（`:629-631`、`waiting.is_some()`）なら 2 | **違う**。`Termination` も状態 2 にする。原典は `Creation` と `Recreation` だけ |
| 取り置きの判定 `should_stash` | `:2347-2359` | 状態 2 で `Suspend`、`Resume`、`Recreate`、`Failed` | 同じ（状態の入力が違う） |
| 取り置きと捨て `system_invoke` | `:2302-2329`（閉じたら `:2316-2319` で戻る） | 閉じると、取っておいた列は entry と一緒に消える | 取り置きと状態が下がったときの戻し（`ActorCell.scala:545-548`）は同じ。閉じたときの残りは違う（原典は dead letters へ流す、`:550`。11.12.3。差の一覧の #445 の行）。R1 の `hello` は通常のメッセージで、閉じるときに dead letters へ流れる（別の経路） |
| `fault_recreate` | `:4308-4359`（インスタンスの無い枝 `:4310-4313`） | インスタンスが無ければ `fault_create`、あれば再起動 | **違う**。`isNormal` が偽のときの `faultResume(null)` の枝が無い（今は `Termination` の `Recreate` を取っておくので届かない。11.13.6 の「届かない分岐は書かない」）。`Error` の publish も無い（下の「見つけた別の差」） |
| `fault_resume` | `:4249-4263`（インスタンスの無い枝 `:4250-4253`） | インスタンスが無ければ `fault_create` | 同じ（`Error` の publish は無い） |
| `fault_create` | `:4268-4274` | `stop_children_and_wait(Creation)`（`:2440-2446`）。`wait_for_all_children`（`:256-263`）が `waiting` を `Creation` で上書きする | 理由の上書きと子の待ちは同じ（`Termination` の上書きも原典どおりに起きる）。原典の 2 つの assert（`:159-160`）と受信の期限の取り消し（`:162-163`）は `fault_create` に無い。期限は開始の失敗の時点で消している（b75608a の `:2420`、`create_now` の失敗の枝） |
| `finish_create` | `:4279-4288` | suspend を 1 つ解き、開始の失敗と張本人を消して作る | 同じ |
| `handle_terminate` | `:2488-2499`（早い戻りは `:2490-2492`） | `is_terminating` なら何もしない。`Creation` で待つアクターでは理由を `Termination` で上書きし、suspend を 1 つ足す | **違う**。原典は止まる途中でも子のすべてに止めを送り直す（`dungeon/FaultHandling.scala:188`。上の 8）。上書きと suspend の足し方（`:198-205`）は同じ。直す前も、`post_stop` と `Terminated` の回数は同じだった（止まる途中の親の子は、どれも止まる途中だった）。ただし、送り直された `Terminate` の抑制された dead letter は、早い戻りでは 0 通、原典では 1 通になる（二重停止。反論型の A1）。直すと「止まる途中の親の下に生きた子」ができるので、フックにも出る（R4） |
| `handle_child_terminated` | `:2581-2605`（`:2600-2604`） | 最後の子で、理由に応じて後半へ | 同じ |
| `handle_create` | `:2380-2386`（`:2382`） | 待つ理由があれば（どの理由でも）何もしない | 変えない（最初の `Create` のあとに `Create` は来ない） |

今の main で原典の筋書き (1) を流すと、c1 は `Recreate` を取っておき、子の終わりで閉じて、取っておいた列を捨てる。`pre_start` は
1 回だけで、c1 は止まる（下の実測の R1）。

**状態 2 に頼っていた所**（直すと読みが変わる）：

- 11.13.6 の「3 が失敗したとき」（`post_restart` の失敗の停止。`finish_recreate` の `:4416-4426`）。「子がいるときは `Termination`
  で待つ（状態 2）ので、状態は下がらず、取っておいた列は閉じるときに捨てられる」と書いた。直したあとは、`Recreation` の待ち
  （状態 2）から `Termination`（状態 1）に下がるので、取っておいた列が戻る。戻った `Recreate` は、古いインスタンスがある
  （`cell.restart` の失敗では `behavior` が古いままである。`actor_cell.rs:213-223`）ので、`fault_recreate` の新しい枝で
  `fault_resume(false)` に進み、再起動しない。`Suspend` と `Resume` は suspend の数を足して引き、`Failed` は状態 1 でまた取っておかれる。
  アクターは止まるだけで、11.13.6 の「その場で止める」が守る性質（取っておいた `Recreate` で 2 回目の `pre_restart` を回さない）は
  残る。試作の P4 で確かめた（下）。Quint の `aFailedRestartOnlyStops` の読み方も合わせた（下の Quint）
- 11.13.5 の兄弟の状態の表（停止中の兄弟は取っておいて捨てる）、11.13.6 の表の「子を待っている」の行（`Termination` を含めた）、
  11.13.8 の状態の表と「`Termination` の状態」、11.13.9 の表の #348 の行、11.13.7 の suspend の足し引きの表の「`Terminate`（子を
  待つ）：解かずに閉じる」、11.13.23 の「#348」の段（`aChildStoppedFromOutsideIsNotWaitedForTest` が `Recreate` を取っておく状態を
  固定する、と書いた）、11.13.23 の Quint の (b) の `deep_aStoppingChildKeepsARecreate` と (d) の「モデルは fraktor の形で、取って
  おいて捨てる」。直したあとは、この節が正である（止める要求が作り直しで消えると、`Terminate` の suspend は解かれずに残る）

**直したあとの形**（本番は muse が直す。行は main 4e8ab9f）：

1. **`ParentEntry::waits_for_children(&self) -> bool` を足す**（`is_terminating`、`:242-244` の隣）。
   `matches!(self.waiting, Some(WaitReason::Creation | WaitReason::Recreation(_)))`。doc は「原典の `waitingForChildrenOrNull`
   （`dungeon/Children.scala:203-206`）。`WaitingForChildren` は `Creation` と `Recreation` だけで、`Termination` で待つアクターは
   suspend されているだけである（`dungeon/ChildrenContainer.scala:58-60`）」
2. （`Executor` に補助は足さない。助言型レビューの 17：使うのは `stash_state` の 1 か所だけで、同じ `Executor` に `parent_entry` が
   ある。最初の版は `Executor::waits_for_children` を足していた）
3. **`stash_state` の `:2337` を `self.parent_entry(&cell.self_ref()).is_some_and(ParentEntry::waits_for_children)` にする**。`stash_state` の doc（`:2331-2335`）と
   `system_invoke` の doc（`:2290-2301`）の「waits for its children」を「waits for its children in `Creation` or `Recreation`」にし、
   `Termination` で待つアクターは suspend の状態で `Failed` だけを取っておくと書く
4. **`fault_recreate` に、止まる途中のアクターの枝を足す**。インスタンスの無い枝（`:4310-4313`）と `let target = cell.self_ref();`
   （`:4314`）の後、`unstash_all`（`:4315`）の前に：
   ```rust
   if self.is_waiting(&target) {
     // Pekko's faultRecreate for an actor that is not normal
     // (dungeon/FaultHandling.scala:115-117): one suspend is undone and the
     // children are resumed without the cause; the actor goes on with its stop.
     self.fault_resume(cell, mailbox, false);
     return;
   }
   ```
   `is_waiting`（どの理由でも）は原典の `!isNormal` に当たる。届くのは `Termination` だけである（`Creation` と `Recreation` の
   `Recreate` は状態 2 で取っておかれる）。`is_terminating` でも、届く状態では同じ振る舞いになる。どちらにするかは muse が決めてよい
   （原典の写しとしては `is_waiting`）。`debug_assert!(mailbox.is_suspended())`（`:4309`）は先頭のままでよい（`Termination` で待つ
   アクターは `handle_terminate` の suspend を持つ）。`fault_recreate` の doc（`:4289-4307`）に、インスタンスの無いアクターは止まる途中
   でも作り直しに落ちること（原典の `:93-96` が `isNormal` より前にある）と、止まる途中のアクターは `fault_resume` で suspend の数を
   合わせるだけで再起動しないことを足す
5. **`handle_terminate` の早い戻りを外し、原典どおり止めを送り直す**（b75608a の `:2496-2507`。早い戻りは `:2498-2500`）。
   ```rust
   fn handle_terminate(&mut self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
     let self_ref = cell.self_ref();
     // Pekko's terminate (dungeon/FaultHandling.scala:180-211) asks every
     // child to stop each time, also in an actor that already stops (:188),
     // and adds the suspend only the first time (:198-205).
     let was_terminating = self.is_terminating(&self_ref);
     self.clear_receive_timeout(self_ref.key());
     self.unwatch_all_of(&self_ref);
     if self.stop_children_and_wait(&self_ref, WaitReason::Termination) {
       if !was_terminating {
         mailbox.suspend();
       }
       return;
     }
     self.finish_terminate(cell);
   }
   ```
   - `was_terminating` は `stop_children_and_wait` の**前**に読む（`wait_for_all_children` が `waiting` を `Termination` にするので、
     後で読むといつも真になる）
   - 2 回目の `stop_children_and_wait(Termination)` は、子のすべてに `Terminate` を送り、`dying` を子のすべてにする（原典の `shallDie`
     で `toDie` に足すのと同じ。`toDie` は表の子の部分集合なので、結果は子のすべてになる）。`clear_receive_timeout` と
     `unwatch_all_of` は 2 回目には何も変えない（原典の `:181-185` も毎回走る）。止まる途中のアクターには、待つ子がいつもいる
     （最後の子の終わりで閉じ、entry が消える）ので、2 回目に `finish_terminate` へ進むことは無い
   - 原典の `setFailed(self)`（`:205`）と `Debug`（`:206`）は、fraktor の `handle_terminate` に今も無い（この節では足さない。
     `Debug` は差の一覧の #446 の行、`setFailed` は下の「記録」の P3）
   - doc（b75608a の `:2489-2495`）の「An actor that already stops does nothing.」を「An actor that already stops asks every child to
     stop again and adds no suspend.」にする
6. **変えないもの**：`should_stash`、`handle_create`（`is_waiting` のまま）、`fault_create`、`finish_create`、`fault_resume`、
   `remove_child`、`finish_recreate` の失敗の枝（#301）、#347 の触る所。新しい型は足さない

試作の差分は `executor_value.rs` だけで、本番の行で +13 −1 ほど（doc と切り替えの行を除く）だった。5 を足すと +4 −3 ほど増える。

**試作で比べたもの**（使い捨ての worktree で、fb0a114 に 11.13.23 の文から組んだ案 A を重ね、その上に置いた。`std::env` の切り替えで
1 つのビルドから流し、worktree ごと消した）：

| 形 | 中身 | R1・R2（下） | fraktor-actor の全部（`cargo test -p fraktor-actor --all-features --no-fail-fast`。試作のテスト 5 本を含む） |
|:---|:---|:---|:---|
| 案 A（**採った**） | 状態の計算を `waits_for_children` にし、`fault_recreate` に止まる途中の枝を足す | 原典どおり | 1534 通る、0 落ちる、1 ignored |
| 今の形（main の `stash_state`） | `Termination` も状態 2 | c1 は止まる（原典と違う） | 1534 通る（既存のテストはこの差を見ていない） |
| 案 A に 5（送り直し）を足した形（**採った**。b75608a と本番が同じ 5542ab2 の上。この書き手が 2026-11-29 に実測） | 上に加えて、`handle_terminate` の早い戻りを外す | R1・R2・R3・G1・G2 の記録は案 A と同じ。R4・R4G・R4-gp（下）で c1 と p が止まる。早い戻りに戻すと、3 本とも記録は空で、どれも止まらない | 1537 通る、0 落ちる、1 ignored（一時のテスト 8 本を含む。反論型レビューの試作のテストを使った） |
| 案 C（状態の計算だけ直し、止まる途中の枝を足さない） | 止まる途中の、インスタンスのあるアクターに届いた `Recreate` が再起動する | 原典どおり | **7 本落ちる**：`a_stopping_actor_that_fails_is_not_restarted`、#347 の red の 6 本（`a_restart_does_not_wait_for_a_child_the_system_stopped`、`…_that_stopped_itself`、`…_its_sibling_stopped`、`…_that_stopped_itself_with_a_reply`、`…_a_poison_pill_stopped`、`a_child_the_system_stopped_still_holds_its_name_in_the_post_restart`）。採らない |

反論型レビューは、5 の代わりに、早い戻りの中で子のすべてに `stop_from_context` を送る形（`FR348_RESTOP`）を流し、R4・R4G・R4-gp
で同じ記録、全部で 1537 本が通った。採ったのは原典の行の並びに合わせた 5 の形である（2 つは、止まる途中のアクターで子の印と
`Terminate` の送り先が同じになる）。

`Termination` のときだけ、インスタンスの無いアクターへの `Recreate` と `Resume` を通す形（取り置きは状態 2 のまま）は、試作せずに
捨てた。`Suspend` を取っておいて捨てるので、子へ広げる `Suspend` と、作り直したあとの suspend の数が原典と変わり、原典の 1 行
（`calculateState`）に当たる所が、条件の並びになるからである。

あわせて、案 A を main の印（`Executor::stop` が呼び手を問わず印を付ける）に戻した形でも流した（#347 の前の main に #348 だけを
入れた形）：R1 は原典どおり、R2 は c1 が止まる（g0 が c1 を待つので、生き残りにならない）。R1 は #347 と関係なく書け、R2 は #347 の
本番を要する。

**公開 API**：変わらない。変わるのは振る舞いだけである。PR の本文に入れる文：

```text
- 止まる途中（子の終わりを待っている）のアクターは、Recreate・Suspend・Resume を取っておかず、その場で処理するようになった
  （Pekko と同じ）。取っておくのは Failed だけである。
- そのため、開始に失敗し、止められて前の試みの子を待つアクターに、親の判断や親の再起動から Recreate が届くと、止める要求は
  取り消され、前の試みの子が終わったあとで作り直される（pre_start がもう 1 回走る）。作り直されたアクターは suspend されたまま
  残り、通常のメッセージを処理しない。もう一度止めると止まり、post_stop が走る。Pekko も同じく振る舞う。
- 作り直されたアクターは止められないかぎり終わらないので、その子を待つ親の停止や再起動も、誰かがもう一度止めるまで終わらない。
  既定の戦略でも起きる：自分を止めてから失敗する親は、開始に失敗して止まる途中の子がいると、親への Recreate（親の親の再起動の
  判断）が子に Resume を送り、その子が作り直されて、親は止まり終わらない。Pekko も同じく振る舞う（Pekko v2.0.0 で実測）。
- 止まる途中のアクターをもう一度止めると、子のすべてにもう一度止めを送るようになった（Pekko と同じ）。そのため、上の親は、
  自分か祖先をもう一度止めるか、/user に初めて PoisonPill を送ると、作り直された子のあとで止まる（ただし、あとから届く Recreate が
  止める要求をまた消すと止まらない。設計 §11.13.24）。Pekko も同じく振る舞う（Pekko v2.0.0 で実測）。
- 二重に止めたときも、post_stop と Terminated の回数は変わらない。ただし、送り直された Terminate を、抑制された dead letter
  （SuppressedDeadLetter(Terminate)）として見られることがある。q > k > kk で q を 2 回止める形では、0 通から 1 通になる
  （Pekko v2.0.0 も 1 通）。
- 自分を止めてから失敗する親が Recreate を受けると、子に原因なしの Resume を送るようになった。閉じた子に届いた分は
  DeadLetter(Resume) として publish される。既定の戦略の普通の筋で 1 通出る（今の main は 0 通、Pekko v2.0.0 は 1 通）。
- 止まる途中の、インスタンスのあるアクターは、今までどおり再起動しない。
- インスタンスの無いアクターの再起動・再開を生成に切り替えるときの Error は、まだ publish しない（#438）。
```

**#347・#301 と重なる所**：

- **#347**：直す関数は重ならない（上の「#347 を前提にした所」。`handle_terminate` は #347 の直した `stop` を呼ぶが、関数そのものは
  #347 が触らない）。試作では、案 A と #348 を同じ `executor_value.rs` に重ねて、両方の red が通った。#347 は main b75608a に先に
  入ったので、R2 と G1 は #348 の red と green としてそのまま書ける。Quint は、この枝の `actor_termination.qnt`（#347 の直しを含む）
  の上で直したので、#347 の run（`aChildStoppedFromOutsideIsNotWaitedForTest`）の期待を、この節で書き換えた（c1 は `Recreate` を
  取っておかず、`faultResume` で suspend を 1 つ解く）。#347 の PR が先に入るときは、その run をこの節の形に合わせ直す
- **#301**：`post_restart` の失敗の停止は、上の「状態 2 に頼っていた所」のとおり、直したあとも止まるだけである。#301 で原典どおり
  `post_restart` の失敗を親の判断にし、インスタンスを消す（`dungeon/FaultHandling.scala:298-301` の `setFailedFatally()` と
  `clearActorFields`）と、インスタンスの無い fatal のアクターが `Termination` で `Recreate` を受ける形ができる。原典ではこのとき
  `faultCreate` の `:160` の assert（`perpetrator == self`）が、`FailedFatally` の `perpetrator` が `null`（`:75-78`）なので破れ、
  `AssertionError` が `handleInvokeFailure` に回る。fraktor の `fault_create` にこの確かめは無い。#301 がその形を決めるときに、この
  節の新しい枝と合わせて読む（この節では書かない）
- **段 4c（#255）**：外から `Recreate`、`Resume` を積む口ができると、届く筋が増える。振る舞いはこの節のとおりである

**見つけた別の差**（この節では直さない。差の一覧の #438 の行「インスタンスのないアクターの再起動・再開を生成に切り替える際の
イベント」。マージの前の読みで見つけた #444〜#446 は、下の「記録」）：原典の `faultRecreate` と `faultResume` は、インスタンスの無いアクターを
作り直しに回すとき、event stream に `Error` を publish する（`dungeon/FaultHandling.scala:94-95` の「changing Recreate into Create
after」、`:138-139` の「changing Resume into Create after」）。fraktor の `fault_recreate`（`:4310-4313`）と `fault_resume`
（`:4250-4253`）は publish しない。止まる途中に限らず、開始の失敗の Restart（`one_for_one_restarting_initialization_failures`）の
たびに出る差である。[#438](https://github.com/fraktor-io/fraktor-rs/issues/438) にした（差の一覧の行は PR #442 で main に入った）。
Pekko v2.0.0 の実測（event stream の `Logging.Error` のうち「into Create」を含むものを数えた。反論型レビュー）：R1 で「changing
Recreate into Create after …ActorInitializationException: …/c1: exception during creation, root cause message: [boom-c1]」が 1 回、
R3 で「changing Resume into Create after null」が 1 回（原因の無い `Resume` なので `null`）。止めない開始の失敗の Restart でも 1 回
出た。この節の R1・R2・R3 は event stream を確かめない。

**テストの担当（Sonnet）への申し送り**：

公開 API の記録で読む。道具立ては 11.13.23 と同じく `executor_value_test.rs` の `stage4a` の `with_catcher`、`new_log`、
`entries`、`dead_letters_of`、`Node`、`spawn`、`WeakActorSystem::spawn_child` を使う形でよい。置く場所と名前はテストの担当が
決める。台帳（`ledger/nodes.yaml`）の移植の数とは結び付けない（fraktor の回帰のテストで、原典のテストの移植ではない。原典の
`SupervisorSpec.scala:548` の「supervise exceptions on child actor initialize」は開始の失敗の Restart だが、止まる途中を組み合わせない）。
台帳との対応のメモに残す近い原典のテストと、期待の違い：`SupervisorSpec.scala:548`（開始に失敗した子を Restart し、子が通常の
メッセージに返すまで。止めない）、`:421`「attempt restart when exception during restart」（再起動の途中の例外のあと、再起動が成功する
ことを期待する。G2 は fraktor の今の止まる形を確かめる）、`ActorSystemSpec.scala:331`「shut down when /user fails」と `:376`「shut down
when /user escalates」（系が終わることを期待する。R4G は止まる途中の子が作り直されたあとでも `/user` の停止で系が終わることを
確かめる）。R1〜R4G、G1、G2 は台帳の移植の数に数えない。

**共通のアクター**（試作の形。記録はすべて 1 つの `Log` に書く）：

- `C1`：`pre_start` で試みの回数を数えて `c1:pre_start <n>` を記録し、1 回目だけ子 `g`（`context.actor_of(<G>, "g")`）を作ってから
  panic する。`receive` は `c1:<text>`、`post_stop` は `c1:post_stop`、`pre_restart` は `c1:pre_restart` を記録して
  `context.stop_children()`、`post_restart` は `c1:post_restart` を記録して `pre_start` を呼ぶ
- `G`：`pre_start` で `g:pre_start` を記録し、子 `gg`（`Node::new("gg", &log)`）を作る。`post_stop` は `g:post_stop`
- `gg` があるのは、`g` の終わりを、親の判断より後にするためである（`g` に子が無いと、手で回す dispatcher では `g` が先に閉じ、
  c1 は `Recreate` の前に `Termination` を終えて閉じる。試作で確かめた）
- decider を記録する戦略：`SupervisorStrategy::one_for_one(10).with_decider(…)` で、Restart なら `decide:restart`、Stop なら
  `decide:stop` を記録して返す。c1 を作るときの戦略に渡す（`spawn_child(&parent, <C1>, Some("c1"), <戦略>)`）。R1・R2 の Restart は
  1 回で、再試行の枠（10）の中である
- `P`（R3・R4・R4G の親）：`receive` で `context.stop(&context.self_ref())` を呼んでから panic する（既存の `StopsItselfThenFails`
  と同じ形）。`post_stop` は `p:post_stop`。`pre_restart` は `p:pre_restart` を記録してから既定の動き（`actor_trait.rs:79-82`：
  `context.stop_children()` と `post_stop_with_context`）を呼び、`post_restart` は `p:post_restart` を記録してから既定の動き
  （`:88-90`：`pre_start`）を呼ぶ。記録は既定の動きを変えない（Pekko の試作の `P` も `p:pre_restart` を記録して
  `super.preRestart` を呼ぶ）

**後の確かめ**（R1・R2 で、`run_until_idle` のあとに続ける）：記録を消し、`c1.tell("hello", c1.clone())`、`run_until_idle`。続けて
記録を消し、`system.stop(&c1)`、`run_until_idle`。

red：

| # | 入力 | 期待（直したあと） | 今の実測 |
|:---|:---|:---|:---|
| R1（条件 (1)） | `p = system.actor_of(Props::empty())`、`run_until_idle`。`c1` を `p` の下に、Restart を記録する戦略で作り、**すぐ** `system.stop(&c1)`（`Terminate` は `Create` の後ろに並ぶ）、`run_until_idle` | 記録が `["c1:pre_start 1", "g:pre_start", "decide:restart", "gg:pre_start", "gg:post_stop", "g:post_stop", "c1:pre_start 2"]`。`is_actor_terminated(&c1)` が偽。後の確かめ：`"hello"` は記録にも dead letters にも無く、c1 は止まっていない。2 回目の停止で記録が `["c1:post_stop"]`、dead letters が `["hello"]`、`is_actor_terminated(&c1)` が真。そのあと `p` の下に `"c1"` の名前で作れる（`try_spawn_child` が `Ok`） | main 4e8ab9f（と #347 の案 A）：記録は `"c1:pre_start 2"` の無い 6 行、c1 は止まり、`"hello"` は dead letters へ |
| R2（条件 (2)。**#347 の本番を要する**） | `p0 = system.actor_of(Props::empty())`。`g0 = spawn(&system, &p0, &Node::new("g0", &log).failing_on("boom").on_pre_restart(\|_\| {}), SupervisorStrategy::default_strategy())`、`run_until_idle`、記録を消す。`g0.tell("boom", g0.clone())`、`c1` を `g0` の下に Restart を記録する戦略で作り、`system.stop(&c1)`、`run_until_idle`（この 3 つの間に `run_until_idle` を挟まない） | 記録が `["c1:pre_start 1", "g:pre_start", "g0:pre_restart", "g0:post_restart", "decide:restart", "gg:pre_start", "gg:post_stop", "g:post_stop", "c1:pre_start 2", "c1:pre_restart", "c1:post_restart", "c1:pre_start 3"]`。c1 は止まらない。後の確かめは R1 と同じ（2 回目の停止で `["c1:post_stop"]`、dead letters に `"hello"`） | #347 の案 A だけ：`"c1:pre_start 2"` から後の 4 行が無く、c1 は止まる。main 4e8ab9f（#347 の前）では、g0 が c1 を待つので `g0:post_restart` が `g:post_stop` のあとに来て、`decide:restart` は記録されない（c1 はもう表にいない） |

green（#347 の本番（main b75608a）の上で、直す前も直したあとも通る。壊さないために置く。G1 の記録の列は、#347 の前の main では
g0 が c1 を待つので成り立たない）：

| # | 入力 | 期待 |
|:---|:---|:---|
| G1（条件 (2) と Stop の判断） | R2 と同じで、c1 の戦略を Stop を記録する戦略にする | 記録が `["c1:pre_start 1", "g:pre_start", "g0:pre_restart", "g0:post_restart", "decide:stop", "gg:pre_start", "gg:post_stop", "g:post_stop"]`、c1 は止まる。`"hello"` は dead letters へ。原典も止まる（上の「(2) と判断の順」）。案 A の上でも main の形でも同じだった |
| G2（11.13.6 の `post_restart` の失敗の停止と #301 の境） | `P = spawn(&system, &p0, &Node::new("P", &log).failing_on("boom").on_pre_restart(\|_\| {}), default)`。`x` を `P` の下に既定の戦略で作る。`x` は `pre_start` で `x:pre_start` を記録して子 `g`（上の `G`）を作り、`"boom-x"` で panic し、`pre_restart` は `x:pre_restart` を記録して `context.stop_children()`、`post_restart` は `x:post_restart` を記録して子 `k`（`Node::new("k", &log)`）を作ってから panic する。`post_stop` は `x:post_stop`。`run_until_idle`、記録を消し、`x.tell("boom-x", x.clone())`、`P.tell("boom", P.clone())`、`run_until_idle` | 記録が `["x:pre_restart", "P:pre_restart", "P:post_restart", "gg:post_stop", "g:post_stop", "x:post_restart", "k:pre_start", "k:post_stop"]`、`x` は止まる。`x:pre_restart` と `x:post_restart` は 1 回ずつ（x は、再起動の待ちの間に取っておいた P の `Suspend` と生き残りの `Recreate` を、`post_restart` の失敗で `Termination` に移ったあとに戻すが、`Recreate` は再起動しない）。案 C では `x:pre_restart` と `x:post_restart` が 2 回ずつになる |

**記録の列の 2 つの読み方**（R1・R2・G1・G2・R3・R4 に共通。G2 だけは原典と共通の期待を持たない：原典の `post_restart` の
失敗は fatal を立てて親の判断に回す（`dungeon/FaultHandling.scala:298-301`）ので、G2 は #301 の前の fraktor の回帰である。G2 で
確かめるのは、`x:pre_restart` と `x:post_restart` が 1 回ずつ、x の終わり、あとで作った k の終わりで、列の全体は手で回す
dispatcher の実測である）：

- **完全な列**（表の「期待」）：fraktor の手で回す dispatcher（FIFO。`manual_executor.rs:87-89`）で決まる。テストは列の全体を
  `assert_eq!` で確かめてよい。dispatcher を変えると変わりうるので、原典の期待ではない
- **原典が決める部分順**：R1 では、`c1:pre_start 2` が `gg:post_stop` と `g:post_stop` のあと（`finishCreate` は最後の停止予定の子の
  終わりで走る）であることと、c1 が止まらず、`"hello"` を処理しないこと。`decide:restart` と `gg:pre_start` の前後は dispatcher が
  決める。R2 では、それに加えて `c1:pre_restart`、`c1:post_restart`、`c1:pre_start 3` が `c1:pre_start 2` のあと（取っておいた
  `Recreate` は `finishCreate` のあとに戻る）であることと、2 回目の停止まで `"hello"` を処理しないこと。Pekko v2.0.0 の R1 の実測
  （`c1:pre_start 1, g:pre_start, decide:restart, g:post_stop, c1:pre_start 2`。`gg` は無く、g の `postStop` をラッチで止めて順を
  決めた）はこの部分順を満たす。R2 は Pekko で流していない（コードの読み）

**R2 の取り置きの確かめ**：二通目の `Recreate`（c1 の判断の Restart）が `Creation` の待ち（状態 2）で取っておかれたことは、公開 API
からは取り置きの列を読めないので、記録の順で読む。`c1:pre_restart` が `c1:pre_start 2` のあとに 1 回だけ来ることが、その印である。
取り置かれずに `Creation` の間に処理されると、`fault_recreate` はインスタンスの無い枝で `fault_create` に進み、`c1:pre_restart` は
来ない（コードの読み。試していない）。状態 2 での取り置きそのものは、Quint の run `aSurvivorThatFailedToStartIsCreatedAgainAndRestartedTest`
（`stash == [Recreate]`）が固定する。

**前提の確かめ**（R1・R2・G1 に入れる）：原典の筋に乗ったことを、記録の順で確かめる。R1 は `decide:restart` が `g:post_stop` より
前（c1 の列で `Recreate` が `g` の `ChildTerminated` より前に積まれた。崩れると、c1 は `Recreate` の前に閉じ、直す前も直したあとも
止まる）。R2・G1 は `g0:post_restart` < `decide:*` < `g:post_stop`（g0 の後半が生き残りの c1 に `Recreate` を送ったあと、同じ実行で
c1 の `Failed` を判断し、そのどちらも `g` の終わりより前）。`g:post_stop` は、fraktor の `finish_terminate` が `post_stop` を走らせて
から親に `ChildTerminated` を送るので（b75608a の `finish_terminate`。`:2526` の `run_post_stop` のあとに `:2537` で送る）、g の終了の知らせが c1 の列に積まれる前の目印になる。そのため G1 の
この確かめは、c1 の列が `Recreate`、`Terminate`、g の終了の知らせの順であること（上の「(2) と判断の順」の、外から見える結果が今と
同じになる順）を示す。どれも fraktor の手で回す dispatcher で実測した順に頼る確かめで、原典の期待ではない。

各テストが捕まえる誤り（試作で、1 つずつ確かめた）：

| 誤り | 捕まえるテスト |
|:---|:---|
| 今の main の `stash_state`（`Termination` も状態 2） | R1、R2、R3（R4・R4G は、R3 の筋に乗らないので確かめにならない） |
| 案 C（`fault_recreate` に止まる途中の枝が無い） | G2、R3（前提の確かめの「`p:pre_restart` と `p:post_restart` が無い」が破れる。反論型の実測）と、既存の 7 本（上の表） |
| `handle_terminate` の早い戻り（今の形。5 を入れない） | R4、R4G（記録が空で、p も c1 も止まらない。この書き手の実測） |
| #347 の本番が無い（`Executor::stop` が呼び手を問わず印を付ける） | R2、G1（と #347 の red。反論型の実測：532b2d7 に 4e8ab9f..b75608a の本番の差を逆に当てた形） |

G1 は、#348 の誤りを捕まえない（守りのテスト。反論型の実測で、上の 3 つの変異のどれでも記録は同じだった）。#347 の本番を戻すと
（表の 4 行目）、G1 も落ちる（G1 の記録の列は、#347 の前の main では g0 が c1 を待つので成り立たない。上の green の前置き）。

**R3**（条件 (3)。既定の戦略のまま。red）：`p` は `system.actor_of(<P>)` で作るトップレベル（上の `P`）。`run_until_idle` のあと、
`c1` を `p` の下に既定の戦略で作り、`p.tell("stop and fail", p.clone())`、`run_until_idle`（間に `run_until_idle` を挟まない）。
`C1` の `g` は `gg` の無い `Node::new("g", &log)` でよい。これは **p がトップレベルのときだけ**である：p を gp の下に置き、g に `gg`
を付けないと、直した形でも記録は `["gp:pre_start", "c1:pre_start 1", "g:pre_start", "g:post_stop", "p:post_stop"]` になり、p も c1 も
止まる（gp の判断の `Recreate` が p に届く前に、c1 と p が閉じる。反論型の実測）。gp の下に置くなら g に `gg` を付ける。順は、
c1 の開始の失敗、p が c1 の `Failed` に既定の Stop を出す、p の `receive` が自分を止めて投げる、`/user` の Restart の `Recreate` が
p の列で `Terminate` の後ろに並ぶ、となる。

- 直したあとの期待：記録が `["c1:pre_start 1", "g:pre_start", "g:post_stop", "c1:pre_start 2"]`。`is_actor_terminated(&p)` と
  `is_actor_terminated(&c1)` が偽（`p:post_stop` は無い）。任意で、c1 が suspend されたままであることを、`c1.tell("hello", …)`、
  `run_until_idle` のあとで記録に `c1:hello` が無いことで確かめてよい
- 今の実測（試作の、`Termination` を状態 2 にする形）：`["c1:pre_start 1", "g:pre_start", "g:post_stop", "p:post_stop"]`、p も c1 も止まる
- 原典が決めるのは、`c1:pre_start 2` が `g:post_stop` のあとであることと、p が止まり終わらない（`p:post_stop` が来ない）ことである。
  **Pekko v2.0.0 で実測**：記録は `c1:pre_start 1, g:pre_start, decide:Stop, g:post_stop, c1:pre_start 2`（Pekko の試作は p の
  decider も記録した）。約 2 秒、p と c1 の `Terminated` は来ず、`p:pre_restart`・`p:post_restart`・`p:post_stop` は無い。Pekko の p
  の失敗は通常の例外なので、`/user` の既定の decider は Restart を返す（`actor/FaultHandling.scala:218-223`）。印の付き方（c1 は
  p の判断の Stop と p の `terminate` で印が付く）は、main と #347 のあとで同じである
- 前提の確かめ：`p:pre_restart` と `p:post_restart` が無い（p の `Recreate` は止まる途中の枝で `fault_resume` に進み、再起動しない）。
  `c1:pre_start 2` があることが、p の `Terminate → Recreate` と c1 の `Terminate → Resume` が g の終了の知らせより先に処理された印で
  ある（c1 が g の終了の知らせを先に処理すると、c1 は閉じ、2 回目の `pre_start` は走らない）。`g:post_stop` が `c1:pre_start 2`
  より前にあることは結果で、前提ではない
- Quint との違い：モデルには「自分を止めてから投げる」action が無いので、run `aStoppingParentsResumeCreatesAFailedStartAgainTest`
  は、p の decider の失敗（escalation）で `Terminate` を `Recreate` の前に並べる。実物のテストは既定の decider と `receive` の panic
  で同じ並びを作る。p の列（`Terminate`、`Recreate`）は同じである。c1 の列と suspend の数は違う：
  - Rust（`a_stopping_parents_resume_reaches_its_failed_start_behind_the_suspend`、
    `a_failed_start_created_again_keeps_two_suspends_and_its_stopping_parent_one`）：c1 の列は `[Terminate, Suspend, Terminate,
    Resume(false)]`（p の判断の Stop、p の `receive` の失敗の `Suspend`、p の停止の `Terminate`、止まる途中の p の `fault_resume`）。
    suspend は開始の失敗で 1、`Terminate` で 2、`Suspend` で 3、2 通目の `Terminate` は足さず、作り直しで 1 つ戻して、最後は 2
  - Quint（`actor_termination.qnt` の `aStoppingParentsResumeCreatesAFailedStartAgainTest`）：p の decider の失敗（escalation）では、
    張本人の c1 に `Suspend` を送らないので、c1 の列は `[Terminate, Resume(false)]`。最後の suspend は 1（上の原典の 7 の収支）
  - 両者で共通なのは、要る部分順（c1 の `Terminate` が `Resume` より前で、どちらも g の終了の知らせより前）と、結果（c1 が作り直され、
    suspend されたまま残り、p は止まり終わらない）だけである

**R4**（再停止。red。5 を入れないと落ちる）：R3 の筋のあと、記録を消し、`system.stop(&p)`、`run_until_idle`。

- 直したあとの期待：記録が `["c1:post_stop", "p:post_stop"]`。`is_actor_terminated(&c1)` と `is_actor_terminated(&p)` が真
- 5 を入れない形（案 A だけ）の実測：記録は空、p も c1 も止まらない。今の main では、p と c1 は R3 の時点で止まっているので、R4 は
  確かめにならない（R3 が落ちる）
- **Pekko v2.0.0 で実測**（R3-again）：`c1:post_stop`、`p:post_stop`。c1 と p の `Terminated` が来る
- 原典が決めるのは、`c1:post_stop` が `p:post_stop` より前であること（p は c1 の終わりで閉じる）

**R4G**（`/user` の停止。red。5 を入れないと落ちる）：R3 の筋のあと、記録を消し、`/user` に `PoisonPill` を送る
（`system.actor_selection(&ActorPath::from_string("pekko://<系の名前>").expect("root").with_child("user")).tell("PoisonPill",
system.dead_letters())`。反論型の試作の形）、`run_until_idle`。

- 直したあとの期待：記録が `["c1:post_stop", "p:post_stop"]`、`system.is_terminated()` が真
- 5 を入れない形の実測：記録は空、`system.is_terminated()` が偽
- **Pekko v2.0.0 で実測**（R3-poison）：`whenTerminated` が 5 秒以内に終わり、記録は `c1:post_stop`、`p:post_stop`

gp > p > c1 で gp を止める形（R4-gp。g に `gg` を付ける）も同じ枝を通り、試作では `["c1:post_stop", "p:post_stop", "gp:post_stop"]`
で 3 つとも止まった（Pekko も同じ）。R4 と同じ誤りしか捕まえないので、テストには入れなくてよい。

**muse への申し送り**：

- 直すのは「直したあとの形」の 1、3、4、5 だけ（2 は足さない）。`should_stash`、`handle_create`、`fault_create`、`finish_create`、
  `fault_resume`、`finish_recreate`、#347 の触る所は変えない
- `handle_terminate`（5）：`was_terminating` を `stop_children_and_wait` より前に読み、2 回目は suspend だけを足さない。早い戻りの中で
  子に止めを送るだけの形でも記録は同じだが、原典の行の並びに合わせて 5 の形にする
- `fault_recreate` の新しい枝は、インスタンスの無い枝の**後**に置く（原典の `:93` が `:97` より前）。先に置いても、`fault_resume`
  がインスタンスの無いアクターを `fault_create` に回す（`:4250-4253`）ので、振る舞いは同じになる（原典でも、違いは `Error` の文言
  だけ）。この順を見分けるテストは無いので、原典の順に合わせて置く
- event stream の `Error`（「changing Recreate into Create」「changing Resume into Create」）は足さない（#438）
- doc：`stash_state`、`system_invoke`、`fault_recreate`、`handle_terminate` の doc を上の 3・4・5 のとおりに直す。`WaitReason::Termination` の doc
  （`:176-177`）に「suspend されているだけで、子を待つ状態（取り置きの状態 2）ではない」を足す

**Quint**（`actor_termination.qnt` を直した。新しくは書かない）：

直すことにした。モデルは、`Termination` を状態 2 にする fraktor の今の形を写していた（`stateOf` が `wait != WNone` で 2。
`faultRecreate` の注記も「原典の `faultResume` の分岐は写さない」と書いていた）。直したのは次である：

- `stateOf(md, a)`：`WCreation` と `WRecreation` だけで 2（原典 `calculateState`、`waitingForChildrenOrNull`）。誤りのモード
  `StashWhileTerminating` では、今の main どおり `WTermination` も 2。呼び手（`runSysWith`、`unstashIfDown`、`stashOnlyWhileSuspended`）
  にモードを渡す
- `faultRecreate`：インスタンスの無い枝のあとに、`wait == WTermination` なら `faultResume(false)`（原典 `:115-117`）。誤りのモード
  `RestartWhileTerminating` では、この枝が無い（案 C）。モデルは `wait == WTermination` で読む。本番の `is_waiting`（どの理由でも）
  とは、届く状態では同じである（`WCreation` と `WRecreation` の `Recreate` は状態 2 で取っておかれる）。`WTermination` に絞るのは、
  `NoStashWhileWaiting` と `HandleRecreateUnderCreation` の負の対照（取り置きの漏れで再起動が入れ子になる）を残すためである
- `Actor.undone`：`faultCreate` が `WTermination` を `WCreation` で上書きした回数（止める要求が消えた回数）
- ghost の `restartedWhileTerminating`（`restartActor` が `WTermination` のアクターで始まった）
- 不変条件を 3 つ足した：`terminationKeepsOnlyFailed`（`WTermination` で取っておくのは `Failed` だけ）、
  `noRestartWhileTerminating`、`undoneStopStaysSuspended`（止める要求の消えたアクターの suspend の数は `undone` 以上。原典の 7）
- 原典どおりの帰結に合わせて、3 つの不変条件の範囲を狭めた（下の「狭めた所」）
- `handleTerminate`（2 本のレビューのあとで足した）：`WTermination` のアクターにもう一度 `Terminate` が届くと、子のすべてに `Terminate`
  を送り直し、`toDie` を子のすべてにし、suspend は足さない（原典 `:188`、`:198-205`）。前は `if (a.wait == WTermination) x` で何も
  しなかった（fraktor の早い戻りを写していた）。誤りのモード `NoRestopWhileTerminating` が前の形（今の `handle_terminate`）
- ghost の `Actor.stoppedSinceUndo`：止める要求の消えたアクター（`undone > 0` で開いている）か、その上のアクターが、最後に消えた
  あとで `Terminate` を処理した。`faultCreate` が止める要求を消すたびに、そのアクターとその上で偽に戻す
- 不変条件を 1 つ足した：`aStopAfterAnUndoEnds`（`settled` なら、`stoppedSinceUndo` の立った、止める要求の消えたアクターは開いて
  いない。原典の 8 と、上の帰結の表の実測）
- run を 2 本足した：`aStuckParentStoppedAgainEndsTest`（R3 の筋のあとで p をもう一度止めると、c1、p の順に閉じ、p の suspend は
  増えない。R4 の写し）、`noRestopWhileTerminatingLeavesTheStuckParentTest`（誤り）
- G1 の run（`aSurvivorThatFailedToStartIsStoppedByTheDecisionTest`）を、c1 が閉じる所まで伸ばした（前は `WTermination` に戻った
  所で終わっていた。g が閉じたあとで c1 は 2 回目の開始なしに閉じ、`postStop` は走らない。助言型の 16）
- 誤りのモードの一覧の注記に `NoRestopWhileTerminating` を足した
- 古くなった注記を直した：3 つの不変条件の「Left out (#348)」（もう一度止められないかぎり、の範囲と、あとの停止を戻ってきた `Recreate`
  がまた消す筋）、`finishRecreate` の注記（`post_restart` の失敗の停止は状態 1 の `Termination` で待つ。助言型の 16）、R3 の run の
  注記
- 証拠のスクリプト：`labelRunSys` の `sys_terminateSkipped` を `sys_terminateAgainStopsTheChildren` に替え、深い状態
  `deep_stoppedAfterAnUndoneStop` を足した
- `handleSys` の `actedAfterAFailedRestart`：`WTermination` で受けた `Recreate` は数えない（`faultResume` で suspend を合わせるだけ。
  上の「状態 2 に頼っていた所」の 11.13.6）。`aFailedRestartOnlyStops` の注記にも書いた
- run：`aChildStoppedFromOutsideIsNotWaitedForTest`（#347）の期待を書き換えた（c1 は `Suspend` と `Recreate` を取っておかず、
  suspend は 1、g に `[Terminate, Suspend, Resume(false)]`）。足した run は 6 本：`aFailedStartStoppedFromOutsideIsCreatedAgainTest`
  （条件 (1)。R1 の写し）、`aSurvivorThatFailedToStartIsStoppedByTheDecisionTest`（条件 (2) と Stop。G1）、
  `aSurvivorThatFailedToStartIsCreatedAgainAndRestartedTest`（条件 (2) と Restart。R2）、`aStoppingParentsResumeCreatesAFailedStartAgainTest`
  （条件 (3)。モデルには「自分を止めてから投げる」action が無いので、p の decider の失敗（escalation）で `Terminate` を `Recreate` の
  前に並べる。R3 の写し）、`stashWhileTerminatingDropsTheRecreateTest`、`restartWhileTerminatingRestartsAStoppingChildTest`（誤り）
- 証拠のスクリプト（`scripts/quint_actor_termination_evidence.py`）：`stateOf` の呼び方、`labelRunSys` の 3 つの枝
  （`sys_recreateUndoesAStop`、`sys_recreateWhileTerminatingResumes`、`sys_resumeUndoesAStop`）、深い状態の 4 つ
  （`deep_aStoppingChildKeepsARecreate` を `deep_aStoppingActorKeepsMoreThanFailed` に替え、`deep_anUndoneStop`、
  `deep_createdAgainAfterAnUndoneStop`、`deep_waitsForAnUndoneStop` を足した）、壊した版を 1 つ（`undoneStopStaysSuspended`）

**狭めた所**（不変条件を、直しだけを入れたモデルで先に流し、反例を 1 つずつ読んで決めた。どれも原典で起きる状態だった）：

| 反例（40 手、seed `0x1`） | 原典の行 | 狭めた不変条件 |
|:---|:---|:---|
| R1 の形：作り直された c1 が suspend 1 のまま、何も進まない | `dungeon/FaultHandling.scala:172`・`:203` | `settledMeansResumed`（前は「suspend 0」） |
| 作り直された p が suspend のまま、子の `Failed` を取っておいたまま | `ActorCell.scala:515-518` | 同上 |
| 止まる途中の p の `Recreate` → `faultResume` → c1 に `Resume` → c1 の `faultCreate`（条件 (3)）。そのあと誰も止めないので、p の `Termination` は終わらない（Pekko v2.0.0 で実測：約 2 秒、p も c1 も終わらない） | `:115-117`、`dungeon/Children.scala:216-222`、`:137-140` | `waitsEnd`、`settledMeansResumed` |
| `/user` が止まり始めたあとで止める要求が消えた形：c1 が `Creation` の待ち（状態 2）で取っておいた `Recreate` が、あとから届いた `/user` 由来の `Terminate` で状態が 1 に下がって戻り、止める要求をもう一度消す。`/user` は一度しか止まらないので、そのあと誰も止めない | `ActorCell.scala:545-548`、`:93-96`、`:200-210` | `aDownGuardianLeavesNoActor` |
| p の再起動が作り直された c1 を待ち続け、兄弟 c2 が p の失敗の `Suspend` のまま | `:114`、`:293-297` | `settledMeansResumed` |

3 つの不変条件は、止める要求の消えたアクター（`undone > 0` で開いている）の周り（`inAnUndoneLine`：そのアクター、その下、その上、
その親のほかの子とその下）を見ない。2 本のレビューのあとで見直した：

- 前の版は `handleTerminate` が送り直さなかったので、「止める要求が消えた**あと**で、そのアクターか上のアクターがもう一度止められた」
  状態も、この範囲に入って見えなかった。原典ではその状態は止まり終わる（帰結の表の実測）。直した版では、その状態は `settled` に
  届くまでに閉じるので、範囲に残らない。それを `aStopAfterAnUndoEnds` が確かめる（`NoRestopWhileTerminating` で破れる。下の (a)）
- 残る範囲は、止める要求が消えたあとで誰も止めていない状態と、あとの停止を取っておいた `Recreate` がもう一度消した状態だけである。
  どちらも原典で起きる（前者は実測、後者はコードの読み）
- `aDownGuardianLeavesNoActor` の狭めを外して流すと、40 手・2 万本（seed `0x1`）で上の表の 4 行目の反例が出た（トレースの seed
  `0xa0b211`。c1 の `Recreate` が 3 通、`Creation` で 2 通を取っておいたところに `/user` の `Terminate` が届き、状態が下がって戻った
  `Recreate` が `undone` を 2 にした）。そのため狭めは残した。`settledMeansResumed` の狭めを外すと、20 手・2 万本（seed `0x1`）で
  表の 1・2 行目の形の反例が出た（作り直された p が suspend 1 のまま。そのあと誰も止めていない）。`waitsEnd` の狭めを外すと、20 手・
  2 万本では出ず、40 手・2 万本（seed `0x1`）で反例が出た。`/user` が 17 手目で止まり、そのあとで c1 の止める要求が 19 手目と 32 手目に
  消え、p が `Termination` で c1 を待ち続ける（`stoppedSinceUndo` は偽。4 行目と同じ筋）。どちらも残した
- 20 手・1 万本（seed `0x1`）で、止める要求が消えた跡のある本数は 464（4.64%。下の (b) の `deep_anUndoneStop`）、そのうち
  あとで止められた跡のある本数は 50（`deep_stoppedAfterAnUndoneStop`）

もとの誤りは、狭めたあとも捕まる（`KeepSuspended`、`NoTerminateToChildren`、`GuardianKeepsSpawning` などが、下の `modes` で 1/1）。

**(a) 壊した版で違反する**（2 本のレビューのあとで流し直し、main 49582f6 に載せ直したあとでもう一度流した。数は載せ直したあとの
もの。quint 0.32.0。この worktree に `node_modules` が無いので、写しの
`QUINT` を PATH の quint に向けた。foreground の 10 分の上限があるので、`mutants`・`modes`・`controls` はスクリプトの関数を 4 本
並べて呼ぶ使い捨ての写しで流し、`witnesses` はスクリプトをそのまま流した。中身と seed はスクリプトと同じ。結果は `UNEXPECTED` 0 行）：

| 確かめ | 結果 |
|:---|:---|
| `modes`（各誤りのモードから `quint run`、20 手・1 万本、seed `0x1`） | 35 のモードのうち 28 が 1/1。0/1 は `DropRecreateWhileWaiting`、`NoChildCheck`、`ResumeWithoutCause`、`SuspendThePerpetrator`、`HandleRecreateUnderCreation`、`DecideUnderADownGuardian` と、足した `NoRestopWhileTerminating` で、どれも run が固定する。`NoRestopWhileTerminating` は 40 手・2 万本（seed `0x1`）なら `aStopAfterAnUndoEnds` が破れる。`StashWhileTerminating`、`RestartWhileTerminating` は 1/1 |
| `controls`（誤りの run のモードを Fixed にした写し） | 39 行がすべて期待どおり（載せ直しで #347 の fc51f1d の `markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest` が加わった）。足した `noRestopWhileTerminatingLeavesTheStuckParentTest` は Fixed で落ちる |
| `mutants`（12 行） | すべて期待どおり（`undoneStopStaysSuspended` は 40 手・2 万本で破れる） |
| 手で 1 つ：2 回目の `Terminate` が suspend を足す写し（`handleTerminate` の送り直しの枝に `suspend: y.suspend + 1`） | `aStuckParentStoppedAgainEndsTest` が落ちる。不変条件はこれを捕まえない（`undoneStopStaysSuspended` は「`undone` 以上」で、多すぎる suspend を見ない。原典でも、止まる途中のアクターの suspend の数は、作り直しのあとの残りでしか外に出ない）。run が固定する |
| 前の版の試し | 直しだけを入れ、不変条件を変えずに流すと、上の「狭めた所」の反例が出た（20 手・2 万本で 1 つ、40 手で残り）。前からある不変条件は、`StashWhileTerminating`（今の main）を誤りとして捕まえない（今の main の形が Fixed だったので）。そのため `terminationKeepsOnlyFailed` を足した |

**(b) 各 action と枝が起きる**（`witnesses --seed 0x1`、20 手・1 万本）：7 つの action はすべて起きる（`spawn` 10000、`send` 9994、
`stop` 9991、`runSys` 10000、`receive` 1986、`tellRest` 7810、`killGuardian` 1388）。#348 の枝：`sys_recreateUndoesAStop` 449、
`sys_recreateWhileTerminatingResumes` 27、`sys_resumeUndoesAStop` 15、`sys_terminateAgainStopsTheChildren` 3500（送り直しの枝。前の
`sys_terminateSkipped`）。数は、その枝の手前の状態に届いた本数で、親の特定の経路の本数ではない（`sys_resumeUndoesAStop` の 15 本が
条件 (3) の筋のどれかは数えない。筋そのものは R3 の run が固定する）。深い状態：`deep_anUndoneStop` 464、
`deep_createdAgainAfterAnUndoneStop` 21、`deep_waitsForAnUndoneStop` 35（待っている状態に届いた本数で、待ちが終わらないことまでは
表さない）、`deep_stoppedAfterAnUndoneStop` 50、`deep_aStoppingActorKeepsMoreThanFailed` 0（Fixed では届かない。
`StashWhileTerminating` の `modes` の 1/1 が、届けば捕まることを示す）。`deep_keepsARecreateWhileWaitingInRecreation` はこの seed では
0 本で、run（`stopAtTheTailRunsAKeptRecreateTest` など）が固定する。`quint test` は 72 本とも通る（前の 68 本、この節で足した 2 本、載せ直しで加わった #347 の fc51f1d の 2 本。
`scripts/quint-check-specs.sh` も通る）。witnesses の数は、載せ直す前と後で同じだった。
`invariant` を 20 手・2 万本（seed `0x1`）と 40 手・2 万本（seed `0x1`・`0x2`・`0x3`）で流し、違反は無かった（載せ直したあとも
同じ）。

**(c) 本番との対応**（行は main 4e8ab9f。`executor_value.rs`。b75608a の行は上の「行の対応」）：

| モデル | 本番（直したあと） |
|:---|:---|
| `stateOf` の 2（`WCreation`、`WRecreation`） | `stash_state`（`:2336-2344`）の `ParentEntry::waits_for_children`（足す） |
| `stateOf` の 1（suspend が 1 以上。`WTermination` を含む） | `stash_state` の `mailbox.suspend_count() > 0` |
| `shouldStash` | `should_stash`（`:2347-2359`） |
| `faultRecreate` の `not(a.inst)` の枝 | `fault_recreate` の `!cell.is_created()`（`:4310-4313`） |
| `faultRecreate` の `WTermination` の枝（`faultResume(false)`） | `fault_recreate` に足す `is_waiting` の枝 |
| `faultResume` の `not(a.inst)` の枝 | `fault_resume` の `:4250-4253` |
| `faultCreate`（`WTermination` を `WCreation` で上書き） | `fault_create`（`:4268-4274`）の `wait_for_all_children`（`:256-263`） |
| `finishCreate`（suspend を 1 つ解く） | `finish_create`（`:4279-4288`） |
| `handleTerminate`（`WCreation` を `WTermination` で上書き、suspend を 1 つ足す。`WTermination` なら子に送り直し、suspend は足さない） | `handle_terminate`（`:2488-2499`）に 5 を入れた形（`was_terminating`） |
| `Actor.undone`、`Actor.stoppedSinceUndo`、ghost の `restartedWhileTerminating`、`inAnUndoneLine` | 本番に無い（確かめのための記録） |
| `StashWhileTerminating` | 今の main の `stash_state`（`:2337` の `is_waiting`） |
| `RestartWhileTerminating` | 案 C |
| `NoRestopWhileTerminating` | 今の `handle_terminate` の早い戻り（`:2490-2492`） |

**(d) 確かめた範囲と、見られないもの**：

- 確かめた範囲：上の run と抜き取りの探索（20 手・1 万〜2 万本、40 手・2 万本を 3 つの seed）。探索で違反が出なかったことは、
  流した範囲で反例を見なかったという意味で、成り立つことの証明ではない
- 見られないもの：event stream の `Error`（モデルは publish を持たない。#438）。`Resume` の判断（fraktor に無い。条件 (1')）。
  モデルの木（p、c1、c2、g の 4 つ）より深い連鎖（R1 の `gg` に当たる孫の孫は無い。モデルでは g の終わりの順を step の選び方で
  遅らせる。R4-gp の祖父の停止も無い）。`/user` の 2 回目の停止（`killGuardian` は 1 回だけで、`system.terminate()` の `/user` への
  2 回目の `Terminate` は持たない）。止める要求が消えたあとで誰も止めない状態の、3 つの不変条件が見ない範囲（上の「狭めた所」。
  あとで止めた状態は `aStopAfterAnUndoEnds` が見る）。2 回目の `Terminate` の suspend の数は不変条件では見ず、run が固定する。
  #301 の、インスタンスの無い fatal のアクター（モデルの `fatal` のアクターはいつもインスタンスを持つ。11.13.6 の本番と同じ）。
  手で回す dispatcher の順（R1・R2 の前提の確かめは Rust 側）。原典の `setFailed(self)` と `Debug`（`:205-206`。下の「記録」）

**差の一覧の行**：`docs/pekko-differences.md` の #348 の行を、「今の main（49582f6）」と「#348 の設計の目標」を分けて書き直した。
2 本のレビューのあとで、目標に `handle_terminate` の送り直しを足し、#438 を参照する形にした（#438 の行「インスタンスのないアクターの
再起動・再開を生成に切り替える際のイベント」は PR #442 で main に入った）。本番（532b2d7）のあと、マージの前の 2 本の読み（助言型の
D1・D4、反論型の 2・5）に合わせて、閉じる文を実装済みの形にし、#348 を直す PR で行をこの文に替えた（`closed`）。終わる説明は、同じ
枝の停止がまた取り消されない R4・R4G の入力に限り、話題にも送り直しを入れ、残る経路は #271・#438・#444 の行とこの節からたどれる
ようにした。閉じる文：

```text
| 一時的（原典どおりに戻す） | 止まる途中で開始に失敗したアクターへの `Recreate` と、止まる途中のアクターへの `Terminate` の送り直し | `dungeon/ChildrenContainer.scala:55-60`、`dungeon/Children.scala:132-145・181-187・203-206`、`ActorCell.scala:501-520・545-551`、`dungeon/FaultHandling.scala:92-117・136-151・158-178・180-211・345-348` | 戻した（#348）。`Termination` で待つアクターは suspend されているだけの状態（取り置くのは `Failed` だけ）になり、`Recreate`・`Suspend`・`Resume` をその場で処理する。インスタンスの無いアクターは `fault_create` に落ちて作り直され、suspend されたまま残る（原典どおり。止める要求は消え、その子を待つ親の停止や再起動は、誰かがもう一度止めるまで終わらない。既定の戦略でも、自分を止めてから失敗する親で起きる）。インスタンスのあるアクターは再起動せず、`fault_resume` で suspend の数を合わせて、子に原因なしの `Resume` を送る（閉じた子に届いた分は `DeadLetter(Resume)` になる。自分を止めてから失敗する親が `Recreate` を受ける筋で、今までの 0 通から 1 通になる。Pekko v2.0.0 も 1 通）。止まる途中のアクターにもう一度 `Terminate` が届くと、毎回、子のすべてに止めを試みる（すでに `Termination` なら suspend は足さず、停止の終わりは 1 回）。そのため、同じ枝の停止がまた取り消されない入力では、作り直された子とその親は止まる：設計 §11.13.24 の R3 のあとで、親をもう一度止める（R4）か、`/user` に初めて `PoisonPill` を送る（R4G）と、子、親の順に止まる（Pekko v2.0.0 で実測）。二重に止めても `post_stop` と `Terminated` の回数は同じで、送り直された `Terminate` を抑制された dead letter（`SuppressedDeadLetter(Terminate)`）として見られることがある（q > k > kk で q を 2 回止めると、0 通から 1 通になる。Pekko と同じ）。残る経路：あとから届く `Recreate` が止める要求をまた消すと、もう一度止めるまで止まらない（原典どおり。設計 §11.13.24 の「狭めた所」）。`/user` が止まり始めたあとで止める要求が消えた順では、系の終わりは `ActorSystem::terminate` の `stop_all` に頼る（原典は `/user` に `Terminate` を送り直す。「システム終了時の終了フックの実行」の行、#271）。entry の消えた子への送り直しは黙って捨てる（#444 の行）。原典の event stream の `Error`（「changing Recreate/Resume into Create」）は publish しない（「インスタンスのないアクターの再起動・再開を生成に切り替える際のイベント」の行、#438） | #348 | ずれを戻す列（`work/design-queue.md` の 6c） | closed |
```

**前の節の #348 への指し**：11.13.6 の「届かない分岐は書かない」の段と、11.13.8 の「`Termination` の状態」の段と、11.13.23 の
「#348」の段（載せ直したあとで足した）に、この節への指しを
足した（中身はこの節に置き、前の節の文は変えない）。ただし、11.12.3 の「停止中のアクターに届いた `Terminate`」の段と「`Terminate`
の処理」の 1・3、11.13.23 の `handle_terminate` の段は、本番（532b2d7）と食い違う「何もしない」を書いていたので、マージの前の読み
（助言型の D2、反論型の 6）に合わせて文を直し、この節への指しを足した。

**記録**（マージの前の 2 本の読みで見つけた、#348 の前からの差。#348 では直さない）：

- 差の一覧に足した 3 つ（どれも今の main の振る舞い。`open`）：閉じた子への止めの送り直しを黙って捨てる（#444。11.12.3 の
  「`Terminate` の処理」の 3）、system message の再生の途中で閉じたときの残りを捨てる（#445。上の「fraktor の今」の `system_invoke`
  の行。メールボックスから取り出し済みの列の順序の差 #323 とは別）、子を待つ停止を始めたときの `Debug`（stopping）を出さない
  （#446。原典 `dungeon/FaultHandling.scala:206`）
- **P3。止まる途中の失敗の記録**（一覧には足さない）：原典の `terminate` は、子を待つ停止の初回に `setFailed(self)`
  （`dungeon/FaultHandling.scala:205`。注記は「do not propagate failures during shutdown to the supervisor」）で自分を張本人として
  記録する。fraktor の `handle_terminate` は張本人の記録を書き換えない。R3 のような通常のメッセージの失敗は、この差に頼らない
  （原典の `handleInvokeFailure` の `skip` は記録があるときも空になり、fraktor の「自分を張本人にする」形と同じになる）。失敗した子が
  張本人として記録に残っている間に止まり始めた場合、そのあとの失敗の扱いが同じとは言い切れない。外から見える差の実測は無い
- **P5。aborting のときのローカルでない子**（一覧には足さない）：原典の `terminate` は、系が aborting のとき、ローカルでない子の
  `DeathWatchNotification` を自分に積む（`dungeon/FaultHandling.scala:190-195`）。fraktor にはローカルでない子が無いので、当たる
  分岐が無い。`Children.stop` の `RepointableRef` の開始の条件（`dungeon/Children.scala:139-142`）も写さない（fraktor の生成には
  `UnstartedCell` に当たる窓が無い。11.13.23）。この節の「原典どおり」は、ローカルの通常の停止の範囲である

### 11.14 段 5 で決めること（[Issue #256](https://github.com/fraktor-io/fraktor-rs/issues/256)）

#### 11.14.1 段 5 の行と main の食い違い（main `5cf96363a`、2026-12-05）

§6 の段 5 の行は、段 4 のあとで mailbox の実行が並んで走れることを前提にしている。main はそうなっていない。

| 項目 | 段 5 の行の前提 | main |
|:---|:---|:---|
| 系に入る口 | 自分のセルと、短いロックの共有の表を借りる | すべての口が、系に 1 つの permit（`GatedExecutor`、`spin::Mutex`）を `Executor::lend` で取る（69 か所）。`receive` も permit の中で走る（`run_until_idle` から `lend`）。別のスレッドは即 panic する（D5、`execution_permit.qnt`） |
| 実行器の port | kernel の `TaskExecutor`（`execute`、`shutdown`） | port には `WakeSignal` しか無い。kernel には `ManualExecutor` だけがある |
| `Dispatchers` | id から dispatcher への表 | id と種類を引くだけの表。実行を持たない |
| permit の扱い | 行に書いていない | 段 5 で何にするかが決まっていない |
| 実行の場所を渡す口 | 行に無い | #267 の設計（PR #1212）が、`ActorSystemSetup` の値として渡す形の実装をこの段に回している |

#### 11.14.2 原典で見えること

- `DispatcherActorsSpec`：遅いアクター（1 件 50ms）が速いアクターを塞がない。throughput 5 で番が回るので、実行が 1 本ずつでも通る見込み（推測。未測）
- `DispatcherActorSpec`：throughput のケースは `fixed-pool-size = 1` で、もともと 1 本ずつ
- `PinnedActorSpec`：tell と ask だけ
- `ConsistencySpec`：実行が重ならなくても通る。原典に「同時に実行中の mailbox の最大数」を読む公開の口は無い。足すと試験専用の口になるので足さない
- 必須になるのは、別のスレッドから系を呼べること（拒まない）と、プールのスレッドが mailbox を回すことである

#### 11.14.3 分け方（オーナー裁定、2026-12-05）

| 段 | issue | 中身 |
|:---|:---|:---|
| 5a | #256 | permit を『待つ』にできるようにする。port の `DispatcherExecutor`、adaptor-std の `ThreadPoolExecutor`・Pinned・スレッドの名前・`scaled_pool_size`、`Dispatchers` の登録表と dispatcher ごとの実行、断られたときの扱い（I15）、`BootstrapSetup` に当たる実行の場所の口。mailbox の実行は、プールのスレッドが permit を取って 1 本ずつ回す |
| 5b | #1223 | `BlockingBoundedQueue`（`pushTimeOut > 0`）、§11.8 の L2、bounded が満杯のときのアクターのレベルの試験 |
| 5c | #1224 | permit をなくし、mailbox の実行を並べる。`ExecutorState` の洗い出しと、`execution_permit.qnt` を置き換える仕様 |
| 別 | #1225 | EventStream の設定の操作の原子性 |
| 別 | #1226 | ReceiveTimeout と FSM のタイマを Scheduler の port で予約する |

5a は #1191（ガーディアンに `StopChild` を tell する口。送り手のスレッドで permit を取らない）のマージの後の main に載せる（運用担当、2026-12-05）。

オーナーが 5a に付けた条件（2026-12-05）：

1. permit を『待つ』にしても、即 panic がデッドロックに変わらない。permit を持ったまま待つことが起きないことを、MBT（不変条件、Rust の再生、負の対照）で確かめる（11.14.5）。MBT で確かめるのは、系のライブラリが入る待ち（permit どうしの待ちと、`await_envelope` などライブラリ自身の眠り）である。利用者のコードが `receive` の中で入る待ち（ラッチ、blocking の ask）は、ライブラリからは見えず、下の「残る差」に置く
2. 5a の直列の実行は、原典の並列度との一時的なずれとして `docs/pekko-differences.md` に載せ、#1224 を参照する。台帳では移植済みに数えない
3. 原典の DispatcherActorsSpec と ConsistencySpec を 5a で実際に移して、直列でも通ることを確かめる。通らなければ、観測できる意味論の差があるので、止めて運用担当へ上げる
「同時に実行中の mailbox の最大数」は足さない（11.14.2）。§7.5 の S1〜S7 と P1〜P3 は、ローカルの Rust のビルドが止まっている間は未測と書く。

#### 11.14.4 5a の形

**実行の場所の口（#267 の問い1）**：原典は `BootstrapSetup.defaultExecutionContext: Option[ExecutionContext]`
（`ActorSystem.scala:154-163`）で、与えられると既定の dispatcher がそれで mailbox を回す
（`AbstractDispatcher.scala:597-622` の `DefaultExecutorServiceConfigurator`）。fraktor の `ExecutionContext` に当たる型は、
すでに公開の `kernel::scheduler::TaskExecutor`（`execute(Box<dyn FnOnce() + Send>)`）である。原典と一対一の
`BootstrapSetup`（`default_execution_context: Option<Arc<dyn TaskExecutor>>`）を `Setup` として足し、
`ActorSystemSetup` で渡す。与えられないとき（`ActorSystem::new` の既定）は、今の手で回す dispatcher のまま。

**dispatcher の実行器**：原典の dispatcher は `ExecutorService` を持ち、`execute` は `RejectedExecutionException` で断りうる
（`Dispatcher.scala:146-172`）。この設計の時点では、公開の `TaskExecutor::execute` は断りを返せなかった。#3040 からは
`Result<(), ExecutionFailure>` を返す。これとは別に、port に `DispatcherExecutor`（`execute(task) -> Result<(), RejectedExecution>`、`shutdown`）を
足す。名前の `…Service` は syn-check の `ambiguous-suffix` に当たるので、Java の `ExecutorService` の名前は使わない。`TaskExecutor` を包む実装は、`execute` が返したものをそのまま返す（原典の `ec.execute(command)` が呼び手に投げるのと同じ）。

| 置き場所 | 型 | 中身 |
|:---|:---|:---|
| port（crate の根） | trait `DispatcherExecutor` と `Runnable` と `RejectedExecution` | `execute`、`offer`、`shutdown`。Java の `ExecutorService`、`Runnable`、`RejectedExecutionException` の役。断るときは仕事を返し、理由を添えられる（#2480） |
| kernel `dispatch` | `MessageDispatcher` の `register_for_execution` | `canBeScheduledForExecution` と `setAsScheduled` のあと `execute`。断られたら 1 回だけ試し直し、それも断られたら `set_as_idle`、event stream に `Error`（`"registerForExecution was rejected twice!"`）、呼び手にエラー。§3.5 と I15 |
| kernel `dispatch` | `Dispatchers` | 今の引くだけの表に、id から dispatcher（実行器と throughput と期限）への登録を足す。§3.2 の表の行 |
| adaptor-std | `ThreadPoolExecutor` | N 本まで。仕事が来ると起こし、暇なら終わらせる（[#2399](https://github.com/fraktor-io/fraktor-rs/issues/2399)）。1 本の列と `Mutex` と `Condvar`。スレッドの名前は `<システム名>-<dispatcher id>-<番号>` |
| adaptor-std | `scaled_pool_size(min, factor, max)` | `ThreadPoolConfig.scaledPoolSize` と同じ式 |
| adaptor-std | Pinned | スレッド 1 本、throughput `u32::MAX`。持ち主以外の登録を断る（`PinnedDispatcher.scala`） |

**permit を『待つ』にする**：プールのスレッドは、1 回の mailbox の実行の間、系の permit を取る。permit は今の
`spin::Mutex` の `try_lock` のままにし、取れなかったときに待つかどうかを系の実行の場所で分ける。

- 実行の場所を与えない系（`ActorSystem::new`、no_std）：今のまま、別のスレッドを即 panic で断る（D5）。既存の
  `already borrowed` の試験はそのまま通る
- 実行の場所を与えた系：permit が外れるのを、port の `WakeSignal` で待つ。permit を返す呼び手が `notify` する。
  kernel は止まって待たない。待つのは adaptor が渡した signal である

**permit を待っても止まらないこと（W1〜W3）**：

| 番号 | 起きうる止まり | 決まり |
|:---|:---|:---|
| W1 | 系をまたぐ入れ子：スレッド A が系 1 の permit を持ったまま系 2 を待ち、B が系 2 を持ったまま系 1 を待つ | 待ってよいのは、どの系の permit も持たないスレッドだけ。1 つでも持っていれば、今のとおり即座に断る。持っているかどうかは、各 gate の `holder`（実行の場所の ID）を、kernel の静的な表（持ち手の数を数える）で引く |
| W2 | 同じスレッドの再入 | 今のとおり `holder` で見分けて使い回す。待たない |
| W3 | permit を持ったまま、ほかのロック（§3.2 の 1〜4）を取ってから permit を取りに行く | permit は §3.2 の順序の 0 番（いちばん外）。`LockCell::with` の中で系に入らない（I16）ので起きない |

W1 により、待っているスレッドは何も持たないので、待ちの向きの環はできない。

**残る差（`docs/pekko-differences.md` に一時的として載せる）**：利用者のコードが `receive` の中で入る待ちは、5a では
permit を持ったままになる。5c（#1224）で permit をなくして直す。原典は別々のアクターを並べて走らせるので、どれも止まらない。

- 別のスレッドが系を呼んで初めて解ける待ち（利用者のラッチなど）：今は相手が panic するが、5a では止まったままになる
- 同じ系のアクターへの blocking の ask：`WaitDrivers` が待つスレッドで系を回すのは、そのスレッドが `attach_wait_driver`
  で登録されているときだけである。プールのスレッドは登録しない（運用確認、2026-12-05：プールのある系では blocking の
  待ちは系を回さない。5a-2 で入れる）。そのため、プールのスレッドの `receive` の中の ask は、応答側の mailbox が permit を取れず、期限まで
  応答を受け取れない。原典では、応答側は別のスレッドで動く

#### 11.14.5 5a の Quint と MBT

- `execution_permit.qnt` に `wait` の手と、待っているスレッドの表 `waiting: int -> int` を足す。不変条件は
  `waiterHoldsNothing`（待つスレッドはどの系の permit も持たない）と `noWaitCycle`（待ちの向きのグラフに環が無い）。
  負の対照は、permit を持ったまま待たせる版で、2 スレッド 2 系の 4 手で `noWaitCycle` が破れる
- ライブラリ自身の眠りも同じモデルに入れる（11.14.3 の条件 1）。今の `ActorSystem::await_envelope` は `Executor::lend` の中、
  つまり permit を持ったまま到着を待つ。手は、到着を待って眠る `sleep` と、到着で起きる `wake` を足す。到着を運ぶのは、
  permit を取って mailbox を回すプールのスレッドである。`waiterHoldsNothing` を、眠っているスレッドにも広げる。
  待ちの向きのグラフには、眠るスレッドから到着を運ぶスレッドへの辺を足す。負の対照は、permit を持ったまま眠る今の形で、
  眠るスレッドとプールのスレッドの 2 本で `noWaitCycle` が破れる（眠る側は到着を待ち、プールの側は permit を待つ）。
  Rust の再生では、`await_envelope` が permit を返してから眠ることを確かめる
- 実行の場所を与えない系では `wait` に行かず、今の `REFUSED` のままであることを run で確かめる
- Rust の再生は既存の `execution_permit_mbt_test.rs`（と `tools/no-std-reentry-verify`）を延ばし、壊した版を退ける
- `mailbox_scheduling.qnt` に `reject` と I15（断られて試し直しも断られたら、scheduled の bit が下りている）を足す。
  負の対照は bit を下ろさない版。Rust の再生は `mailbox_scheduling_mbt_test.rs` を延ばす

#### 11.14.6 5a-2 の配線の形（原典との対応）

| 原典 | 5a-2 の形 |
|:---|:---|
| `Dispatcher.registerForExecution`（`Dispatcher.scala:146-172`） | `MailboxRun::hand_over` が、mailbox の dispatcher に実行器があれば `DispatcherExecutor::execute` へ、無ければ `ManualExecutor` の列へ、mailbox を渡す。#101 からは、mailbox が実行器と系を持ち（`ExecutorLink`）、断られたときだけ dispatcher に聞き直す。task は系の gate を `Weak` で持ち、permit を待って取り、今の `run_task` で 1 回の実行をする。断られたら 1 回だけ試し直し、それも断られたら `set_as_idle`、event stream に `Error`（`"registerForExecution was rejected twice!"`）を出し、run を捨てる（予約の数も返る） |
| `MailboxRun` の `Again` | プールでは、`ExecutorLink::hand_over` が同じ実行器へもう一度渡す（#101）。それ以外では `ManualExecutor::submit_queued` を通る |
| `Dispatchers.registerConfigurator`（`Dispatchers.scala`） | `Dispatchers` のメソッドで、id ごとの実行器の作り方（固定の本数、`scaled_pool_size` の 3 つの値、Pinned）と throughput と期限を登録する。`DispatcherConfig` にフィールドは足さない（11.14.4） |
| `BootstrapSetup.defaultExecutionContext` | 既定の dispatcher の実行器にする |
| `MonitorableThreadFactory` の名前 | `<系の名前>-<dispatcher の id>` を `ThreadPoolExecutor::new` に渡す |

`ManualExecutor` の列は、プールのある系でも、Run 以外の仕事（境界から来た封筒、`/user` の番、debug の公開の続き）に使う。
その列が空でなくなったら、既定の dispatcher の実行器に、permit を取って列を空になるまで回す task を 1 つ渡す
（重ねて渡さない印を持つ）。

プールのある系で、今の `manual.is_empty()` で待つ「予約された終了」は、プールに渡した run も数える。数えるのは今の
`ReservationTracker`（run が生きている間の予約の数）で、`MailboxRun` が drop されるまで数に入っている。

blocking の待ち（`WaitDrivers`）は、プールのある系では系を回さず、待つだけにする（運用確認、2026-12-05。原典の
`Await.result` も呼び手のスレッドで系を回さない）。

#### 11.14.7 5a-2a で 11.14.4 から変えたこと（2026-12-06）

5a-2 を 2 つの PR に分けた（運用担当、2026-12-06）。5a-2a は permit を待つ gate と、その Quint・MBT である。
5a-2b は Run を `DispatcherExecutor` へ渡すこと、I15、`Dispatchers` の登録、Pinned、スレッドの名前、
`BootstrapSetup` である。`mailbox_scheduling.qnt` の `reject` と I15 は、Rust の再生と 1:1 にするため 5a-2b へ回した。

11.14.4 は、「実行の場所を与えた系」で permit を待つとした。実行の場所の口（`BootstrapSetup`）は 5a-2b で入るので、
5a-2a では待つかどうかを別の setup の値で決める。

| 11.14.4 | 5a-2a | 変えた理由 |
|:---|:---|:---|
| 実行の場所（`BootstrapSetup.default_execution_context`）を与えた系が待つ | `DispatcherPrerequisites` を setup に入れた系が待つ | 待つために kernel が要るのは、待つスレッドを眠らせる signal を作る口である。実行の場所の口には、その役が無い。原典の `DispatcherPrerequisites`（`AbstractDispatcher.scala`）は、dispatcher に platform の `ThreadFactory` などを渡す値で、役が近い。5a-2b で、実行器もこの値から渡すかを決める |
| port の `WakeSignal` で待つ | port に `WakeSignalFactory`（待つスレッドごとに `WakeSignal` を作る）を足し、adaptor-std に `CondvarSignalFactory` を足す | 待つスレッドは 1 つの系に何本もありうる。1 つの signal を共有すると、渡された 1 本を起こせない。待つ順は先着で、許可を返す呼び手が先頭の 1 本に渡して、その signal だけを起こす |
| `await_envelope` が permit を返してから眠る | `GatedExecutor::sleep_released`。permit を取った呼び出しの中（使い回しの中ではない）で、ほかの待つ系の permit を持たないときだけ返して眠り、起きたら先着の後ろに並んで取り直す | 使い回しの中で返すと、外の呼び出しが持っているつもりの permit を手放す。ほかの permit を持ったまま取り直しを待つと W1 が破れる |

変わる公開の口：

- `fraktor-actor-port`：trait `WakeSignalFactory`
- `fraktor-actor-adaptor-std`：`CondvarSignalFactory`
- `fraktor-actor-kernel`：`kernel::dispatch::DispatcherPrerequisites`（`Setup`）

`execution_permit.qnt` の新しい手（`wait` の結果の `WAITING`、渡しの `HANDED`、`sleep` と `wake`）は、
`execution_permit_mbt_test.rs` が本物の `GatedExecutor` で再生する。負の対照は、許可を持ったまま待つ版
（`waits-while-holding`）、返した許可を空けて後から来た呼び手に取らせる版（`leave-barges`）、許可を持ったまま眠る版
（`sleeps-holding`）の 3 つで、どれも再生が最初に食い違う手で退ける。

`execution_permit.qnt` の Apalache の検査（`quint-verify.json`）は、待つ手と眠る手を足して状態空間が大きくなり、
PR の 5 手が 60 秒に収まらなくなった（手元で約 390 秒。足す前は 20 秒）。2 スレッドでは 1 つの系を待つスレッドは高々 1 本
（持ち主は自分の系を待たない）なので、待ちの列を 1 枠（`waiters: int -> int`）で表し、`unwindAll` の渡し先を集合の畳み込みから
`waiting` の直接の参照に変えた（意味は同じ）。それでも 5 手は約 190 秒かかるので、PR の検査を 4 手・90 秒、full を 5 手・
300 秒にした（4 手で約 36 秒）。W1 の破れ（2 スレッド 2 系で許可を持ったまま待つ）は 4 手で起き、眠りの破れは 3 手で起きる
ので、負の対照の深さは 4 手に収まる。それより深い道は、`quint run` の 100 本 × 30 手のランダムな再生（MBT）が受け持つ。

`await_envelope` の眠りの 2 つの直し（PR #1376 のレビュー）：

- 到着の通知（`ArrivalNotice`）を持たない境界では、境界を permit を持ったまま 1 回 `POLL_SLICE`（1 ms）だけ見て、見るたびに
  長さ 0 の `sleep_released` で待っている呼び手に permit を渡す。permit を返したまま境界から取り出すと、取り出した封筒を列に
  積む前に別の呼び手が同じ境界から後の封筒を取り出して先に届けられ、同じ送り手から同じ宛先への順序（I9）が崩れる。待った時間は
  時計があれば時計で数え、permit を取り直すのに掛かった時間も待ちに含める
- permit を待つ系では、到着の通知の 1 回の眠りを 10 ms（`SHARED_ARRIVAL_SLICE`）までにする。通知の旗は 1 つなので、同時に眠る
  呼び手のうち 1 人が旗を取ると、ほかは通知を受けずに眠り続ける。短く眠って仕事があるかを見直す

#### 11.14.8 5a-2b の形（2026-12-06）

| 置き場所 | 型・口 | 中身（原典） |
|:---|:---|:---|
| port | trait `DispatcherExecutorFactory`（`create(name) -> Box<dyn DispatcherExecutor>`） | `ExecutorServiceFactoryProvider`。kernel は std のスレッドを作れず、スレッドの名前（`<系の名前>-<dispatcher の id>`）は系を作るときに決まるので、作り方を受け取る |
| adaptor-std | `ThreadPoolExecutorFactory`（固定の本数） | `ThreadPoolExecutorConfigurator`（`fixed-pool-size`）。本数は `scaled_pool_size` で決めてよい |
| kernel `dispatch` | `Dispatchers::with_executor(id, factory, throughput)`、`with_pinned(id, factory)` | `registerConfigurator`。`DispatcherConfig` にフィールドは足さない。Pinned は throughput `u32::MAX` で、アクターごとに 1 本の実行器を作り、mailbox が閉じたら shutdown する（`PinnedDispatcher`） |
| kernel `setup` | `BootstrapSetup`（`with_default_execution_context`） | `BootstrapSetup.defaultExecutionContext`。与えると既定の dispatcher がそれで mailbox を回す（断らない。throughput は `reference.conf` の 5） |
| kernel `dispatch` | `DispatcherPool`（`ManualExecutor` に入れる） | 下の「切符」 |

> [#105](issue-105-direct-hand-over.md) で変わった。系が動いている間、mailbox の run は mailbox の中で待ち、実行器はその mailbox を受け取る。ここに書いた列を使うのは、mailbox の無い仕事、手で回す系、系の終了だけである。

**切符で回す**：原典は mailbox そのものを実行器に渡す（`Dispatcher.registerForExecution`）。5a は permit を残すので、仕事は今の
`ManualExecutor` の列に置いたままにし、列の順序の決まり（`/user` の番、`UserGuardianFailure` の `after_run`、`prioritize_run`、
閉じた mailbox の `take_runs_of`、終了の `close`、予約された終了の `is_empty`）をそのまま使う。仕事を列に積んだ呼び手は、その
仕事の dispatcher の実行器に「切符」を 1 枚渡す。切符は系の gate を `Weak` で持ち、permit を待って取り、その dispatcher の
走れる最初の仕事を 1 つ走らせる。走れる仕事が無い切符は何もしない。列が「走れない」から「走れる」に変わったとき
（`/user` の番が終わったときなど）は、仕事の残る dispatcher のそれぞれに切符を渡し直す。余った切符は害が無い。

- Run の仕事は mailbox の dispatcher、それ以外（境界から来た封筒など）は既定の dispatcher のもの。既定の dispatcher に実行器が無い系では、それ以外の仕事は今のとおり手で回す
- 手で回す呼び手（`run_until_idle`、`run_one`、`await_envelope` の「仕事があるか」）は、実行器の無い仕事だけを見る。実行器の仕事を呼び手のスレッドで走らせると、スレッドの名前が変わる。待つ呼び手は `sleep_released` で permit を返して眠る（11.14.7）
- 終了の途中で回す呼び手（`drive_termination_hooks`、`drive_branch`、`deliver_pending_notices`）は、permit を持ったまま同期で終わらせるので、どの仕事も走らせる（`pop_any`）
- 系の終了（`close`）で、すべての実行器を shutdown する。積まれた切符は走るが、列は閉じているので何もしない
- 実行器が切符を断ったら 1 回だけ試し直し、それも断られたら、その mailbox の Run を列から取り出し、取り出せたときだけ scheduled の bit を下ろし、event stream に `Error`（`"registerForExecution was rejected twice!"`、源は `org.apache.pekko.dispatch.Dispatcher`）を出す（I15）。取り出せなかったのは、余った切符がすでに走らせたときで、bit はその run が下ろす。mailbox か列がもう閉じていれば、切符が走らせるものは残っていないので、何も出さない（原典は閉じた mailbox を実行器に渡さない。`Mailbox.scala:255-260`、[Issue #2628](https://github.com/fraktor-io/fraktor-rs/issues/2628)）。断られた呼び手は、どの場合も system の終了の世話をする。その切符が、終了を進める最後のきっかけだったかもしれないため（`dispatcher_direct_run_impl.qnt`）

実行器のある系は、permit を待つ gate が要る（11.14.7）。実行器を登録して `DispatcherPrerequisites` を入れない setup は、
系を作るときに panic で断る（`with_setup` は `Self` を返し、断る口が無い）。

**Quint と MBT**：`mailbox_scheduling.qnt` の `shutdownPool` と、断られた予約（I15）を、`mailbox_scheduling_mbt_test.rs` が
本物の `Mailbox` と `ManualExecutor` と `DispatcherPool` で再生する。予約が勝った run は本物の列に積まれ、本物の切符の渡しが
断られると、列から取り出して bit を下ろす本物の道を通る。負の対照は、断られても bit を立てたままにする版
（`reject-keeps-scheduled`）。

**原典の Spec での確かめ（11.14.3 の条件 3）**：ConsistencySpec（`consistency-dispatcher`、throughput 1、`scaled_pool_size(1, 1.5, 2000)`
本）と DispatcherActorsSpec（既定の dispatcher、throughput 5）を、直列の実行のまま移して通した。観測できる意味論の差は
見つからなかった。

5a-2b のレビュー（PR #1508）で足した決まり：

- 切符は仕事 1 つに 1 枚で、原典の `registerForExecution` が仕事ごとに `execute` するのと同じに数える。走れる仕事が無い切符
  （`/user` の番が走っている間の次の番など）は、その dispatcher の預かりにして、列が変わったとき（番の終わり、run の返却、
  仕事の追加）に渡し直す。`enqueue_user_failure` で積む仕事にも切符を渡す
- 境界から届いた宛先のある封筒は、宛先の mailbox が実行器を持つなら、その run を実行器へ渡し、呼び手のスレッドで回さない
- 境界の封筒を列へ移すのは、封筒の順を守るため、呼び手 1 つずつにする。1 回の番は、境界から取り出して列に積むところまで。切符の
  渡し、待っている呼び手を起こす合図、断りの報告、閉じた列が断った封筒の `Drop` は、番を返してから行う。実行器、合図、
  購読者、`Drop` は、番を待つスレッドを待つことがあるため（[Issue #2628](https://github.com/fraktor-io/fraktor-rs/issues/2628)、`boundary_turn.qnt`）
- 容量を指定して作る内部のアクター（既定の dead letter listener）も、既定の dispatcher の実行器で回す
- `BootstrapSetup` の実行の場所が呼び手のスレッドで仕事を走らせるとき、run が次の run を中から渡すと呼び出しが深くなるので、
  渡しを、呼び出し元ごとの輪で順に行う（原典の `BatchingExecutor` のスレッドローカルな
  batch に当たる。`BatchingExecutor.scala:67-75`）。システム全体で 1 つの輪にすると、
  メッセージは輪の中のスレッドに任され、そのスレッドはアクターの中で止まっている
  ことがある（#2992）
- 断りの報告の中で、同じ場所で断りがまた起きたら、event stream ではなく標準出力に出す（`DispatcherPool::publish_once` の再入の印。原典の `DispatchFailureReporting` に当たる、#2398）
- 断られた切符がアクター宛てのメッセージか system message の送信のものなら、2 つ目の `Error`（`"swallowing exception during message send"`）で受け手のアクターを知らせる（原典の `Dispatch.handleException`、#2398）
- 断られた切符が、run の終わりに予約した次の run のものなら、2 つ目は `"Uncaught error from thread [<スレッドの名前>]"` の `Error` で、出どころは系のログである。ここには送り手がいないので、原典では断りが `Mailbox.run` の外へ出て（`Mailbox.scala:262-272`）、スレッドの未処理例外の受け手に届く（`ForkJoinExecutorConfigurator.scala:82-96`、`ActorSystem.scala:875-880`）。スレッドの名前が分からない環境では、かっこの中を空にする（#2398）
- 断られた切符がアクターの開始のものなら、1 つ目だけを出す。原典では、開始した側（`context.actorOf` の呼び手か、`system.actorOf` のあとのガーディアン）も失敗する。これはまだ行わない（#2483）
- Pinned の実行器は、作るときに 1 本のスレッドにする（`DispatcherExecutorFactory::create_pinned`。原典の `PinnedDispatcher` が
  `corePoolSize` と `maxPoolSize` を 1 にするのに当たる）。mailbox ができる前の失敗と、表に載らずに捨てる routee の mailbox でも、
  その実行器を止める

#### 11.14.9 停止の予約と実行器の作り直し（[Issue #1513](https://github.com/fraktor-io/fraktor-rs/issues/1513)、2026-12-10）

§4.3 の T9〜T11 を入れる。原典は `AbstractDispatcher.scala:196-305`（住人の数、`ifSensibleToDoSoThenScheduleShutdown`、`shutdownAction`）、`Dispatcher.scala:52-56, 103-113, 146-150`（`LazyExecutorServiceDelegate`、`executeTask`、`shutdown`）、`reference.conf:617-618`（`shutdown-timeout = 1s`）である。

| 置き場所 | 型・口 | 中身（原典） |
|:---|:---|:---|
| kernel-domain `dispatch` | `DispatcherLifecycle`、`ShutdownSchedule`、`LifecycleStep` | 住人の数、UNSCHEDULED／SCHEDULED／RESCHEDULED、実行器の有無の純粋な状態機械。手ごとに kernel がロックの外ですること（予約、停止、作成）を返す |
| kernel `dispatch` | `LazyDispatcherExecutor` | `Dispatcher` と `LazyExecutorServiceDelegate`。判断を上の型でロックの中で取り、作る・止める・予約するはロックの外で行う |
| kernel `dispatch` | `PoolAttachment` | mailbox が作られてから閉じる（か落とされる）までの住人（`attach`／`detach`） |
| kernel `dispatch` | `Dispatchers::with_shutdown_timeout`、`shutdown_timeout_of`、`DEFAULT_SHUTDOWN_TIMEOUT` | dispatcher ごとの `shutdown-timeout`。無い dispatcher は既定の dispatcher の値、それも無ければ 1 秒（原典の設定は `default-dispatcher` に倒れる） |

決めたこと：

- **住人**：共有のプールの slot の mailbox（作ってから閉じるまで）と、`execute_default`・系の `execution_context` のタスク（渡してから終わるか落とされるまで）。mailbox の run の切符は数えない（原典も `registerForExecution` は数えない）
- **既定の slot は系が住人を 1 つ持つ**：ガーディアンの番は既定の slot で回り、mailbox を持たない。原典ではガーディアンのアクターが既定の dispatcher に付いていて、系が動く間は止まらない。同じにするため、系はプールを作るときに既定の slot の住人を 1 つ取り、系の終了（`DispatcherPool::shutdown`）で放す
- **実行器は最初の住人が求めたときに作る**：原典の委譲は lazy で、使われない dispatcher はスレッドを持たない。系を作るときに実行器を作らない
- **同じ世代の実行器は 1 つずつ作る**。生成を引き受けた呼び出しは、ロックの外で factory を呼ぶ。待機中の呼び出しは、生成が終わるか世代が変わった時点で、使える実行器があるかを確かめ直す
- **生成中の停止**では、最後の住人が去ったときと系が終了したときに世代を更新する。生成を始めたときと世代が一致する場合だけ実行器を登録する。登録できなかった実行器はロックの外で止める。系の終了後に新たに受け付けるのは `execution_context` のタスクである
- **生成時の panic** では、生成の予約を解除して待機中の呼び出しを起こす。渡せなかった run を取り戻して mailbox を idle にする。別の切符がすでに run を取った場合は、同じ slot に切符を戻す
- **予約が断られたとき**は、scheduler が閉じているか失われていれば、住人のいない実行器をその場で止める。scheduler の上限を超える `shutdown-timeout` は系の起動時に設定エラーになる
- **予約が実行されずに落とされたとき**：断られたのと同じに扱う（`ShutdownTimer` の `Drop`）。予約を待ったまま止まらない dispatcher を残さないため（Rust 固有の「未実行 Drop」）
- **系の終了**：scheduler を閉じると待っている停止が走り（`TaskRunOnClose`）、mailbox が閉じて住人が去ると予約は断られてその場で止まる。そのあと `DispatcherPool::shutdown` が既定の slot の住人を放し、残る実行器も止める（T7）。終了のあとに `execution_context` へ渡したタスクは実行器を作り直し、終わると予約が断られてその場で止まる（DispatcherShutdownSpec）
- **scheduler の駆動**には専用の待機シグナルを使う。`DispatcherPrerequisites` があればその factory を使う。`ChannelBoundary` を使う `ActorSystem::new` では、プラットフォームの時計とスレッドを使い、実行ホストから待機シグナルを得る。この経路で `set_clock` を呼ぶと、以降は `run_one` や `run_until_idle` で wheel を進める。スレッドを持たない系も同じ方法で手動駆動する
- **Pinned**：アクターごとの実行器は mailbox が閉じたときに止める（#1565）。既定の dispatcher が Pinned の場合、mailbox に属さない仕事の実行器はシステムの終了時に止める（#1566）
- **`dispatcher_execution_context.qnt` の直し**：停止のあとのタスクが 2 回断られる run（`shutdownCausesDoubleRejectionTest`）は原典と違っていた。作り直して走る run（`shutdownRecreatesExecutorTest`）に替えた

**形式検証**は `crates/actor/kernel/specs/impl/dispatcher_lifecycle_impl.qnt` が停止予約と住人の関係を定義し、`tools/lean/product/DispatcherLifecycle` が Rust の状態遷移との対応と不変条件を証明する。MBT は本物の実行器と scheduler で 8 本を再生する。scheduler を破棄した後に再度アイドルになったときも、予約数と停止回数を比較する。負の対照は `noRecreate`、`ignoreInhabitants`、`forgetSchedule` の 3 本である。

### 11.15 段 7b の配送を段 6 より先に入れる（[Issue #259](https://github.com/fraktor-io/fraktor-rs/issues/259)）

オーナーの可否（2026-12-07、可）により、段 7b のうち CallingThread の配送だけを、段 6（#257）より先に入れる。寿命（住人の数、自動停止、作り直し、システムの終了で止める）は #257 に残す。独立レビューの担当は立てない（オーナー 2026-12-03）。代わりに、下の Quint の確かめを書く。仕様は `crates/actor/kernel/specs/impl/calling_thread_dispatch_impl.qnt`。

#### 配送が寿命に頼らないこと

原典の `CallingThreadDispatcher`（Pekko v2.0.0 `testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala`）の寿命の口は、どれも配送に関わらない。

- `shutdown(): Unit = {}`（:172）：何もしない。`shutdownTimeout`（:181）を読む場所も無い。
- `registerForExecution` は常に `false`（:176-179）：スレッドプールに予約しない。段 6 の住人の数と自動停止は、予約の数を数える仕組みなので、CallingThread では動かない。
- `register`（:183-191）は `super.register` のあと `runQueue` を呼ぶ。生成の system message を、生成した側のスレッドで処理するだけで、これは下の配送の道そのものである。
- `unregister`（:193-200）は、スレッドごとのキューの表（`CallingThreadDispatcherQueues`、:53-134）から外す。fraktor はキューをスレッドごとに分けない（下の対応表）ので、外すものが無い。

#### 原典の3つの場面と、fraktor の形

| 場面 | 原典 | fraktor（#259） |
| --- | --- | --- |
| 1 送り手のスレッドで処理する | `dispatch`（:232-246）が積み、`suspendSwitch.fold` で止まっていなければ `runQueue`（:258-338）。`process`（:279-306）が system message をすべて処理し（:282）、通常のメッセージを 1 件ずつ、キューが空になるまで処理する（throughput は 0、:174） | CallingThread のメールボックスの `schedule` は、予約に勝ったら、`ManualTask::Run` を積む代わりに、送り手のスレッドで系の実行の許可を取り（外側で持っていれば使い回す）、その場で run を回し尽くす。1 回の run は空になるか止まるまで処理する |
| 1' 別のスレッドから届いた tell | アクターが別のスレッドで処理中なら、`ctdLock.tryLock(50ms)` で待ってから回す（:310-336）。処理中でなければ、届いたスレッドが自分で回す | 許可が空いていれば、届いたスレッドが自分で回す（原典と同じ）。許可を別のスレッドが持つときは、待たずに `ManualTask::Run` を積んで戻り、許可を持つスレッドが後で回す。待つと、届いたスレッドを join で待つ中継のアクター（#1257）と止め合う。系に入ると #1257 の失敗になる。**この場合だけ原典と違う**（下の「残るずれ」） |
| 2 処理中の再入 | 同じスレッドがすでに回しているなら（`ctdLock.isHeldByCurrentThread`、:310）積むだけで、上の呼び出しが受信から戻ったあとに処理する（クラスの説明、:140-161） | 実行中の run がメールボックスの scheduled の bit を持つので、再入の送りは予約に負けて積むだけになり、外側の run が受信から戻ったあとに取る。スレッドごとの印は要らない（§3.2 の改め） |
| 3 suspend 中のアクターへの tell | `suspendSwitch` が入っていれば積むだけ（:236-242）。`resume`（:209-221）が、ほかのスレッドのキューを集め（:214）、再開したスレッドで回す | suspend と resume は system message で届く。suspended のメールボックスは予約されないので、送りは積むだけになる。resume を送ったスレッドが（場面 1 の道で）run を回し、積まれたものを処理する |

スレッドごとのキュー（`CallingThreadMailbox.q`、:356-362、`gatherFromAllOtherQueues`、:117-133）は写さない。fraktor のメールボックスはキューを 1 本持ち、どのスレッドから積んでも同じ run が取る。原典がスレッドごとに分けるのは、スレッドごとに処理を閉じるためで、`gather` はその分かれを resume で 1 本に戻している。1 本のキューでは同じ送り手の順が保たれ、resume で戻すものが無い。

#### この段で写すものと、#257 に残すもの

| 写す（#259） | #257 に残す |
| --- | --- |
| 場面 1・1'・2・3 の配送。`register` の生成の処理（場面 1 の道で起きる） | dispatcher の住人の数・自動停止・作り直し・システムの終了で止める口。CallingThread では何もしない（:172・:176-179）ので、#257 が入っても配送の振る舞いは変わらない。`CallingThreadDispatcherModelSpec` と一緒に入れた。原典で何もしないのは `shutdown` だけで、`register`（:184）・`detach`・`executeTask` は `MessageDispatcher` の住人の数と停止の予約（`AbstractDispatcher.scala:196-305`）を保つ。そのため、渡したスレッドで仕事をその場で動かす executor を持つ、同じ `LazyDispatcherExecutor` を使う |
| testkit の test actor（#1213）と `TestActorRef`・`TestFsmRef` を CallingThread の dispatcher に載せる | `CallingThreadDispatcherModelSpec`（`ActorModelSpec` の共通のケース。dispatcher の stops・registers の数を数える口が要る、§8 の表）。移した：`Dispatchers::with_interceptor` が CallingThread の dispatcher を受け取る |

#### 別のスレッドの CallingThread の run が許可を持つ間の待ち（運用判断、案A）

送り手のスレッドが許可を取って run を回す間に、ほかのスレッドが系を駆動すると、DispatcherPrerequisites の無い系では `Executor::lend` が「already borrowed」で panic していた（`crates/actor/bundle/tests/calling_thread_drive_test.rs` が示す）。原典はアクターごとのロック（`ctdLock`、:310-336）を待ち、ほかの仕事を動かすスレッドは失敗しない。

- `Executor::try_lend_calling_thread` が、許可を新しく取る CallingThread の run を `GatedExecutor::enter_calling_thread_run` で印す。印は許可より長く持ち、印が下りたときには許可は返っている。
- 待ちの無い系の `take_permit` は、印が立っている間だけ、許可が空くまで待つ（`take_refusing_permit`）。待つのは、名前の付いた文脈で、ほかに待たれる許可を持たない呼び出しだけ（W1）。印の run を持つ文脈は、待たれる許可を持つ文脈として `WAITING_HOLDS` に数え、ほかの系で待たずに断られる。同じスレッドの再入と、印の無い同時の使用は、今までどおり「already borrowed」で見つける（`kernel/sync.rs` は変えない）。
- 止まり合い：許可を持つ側（送り手のスレッドの run）が、待つ側の進みを待つ kernel の道は無い。run の中の系への呼び出しは同じ文脈なので許可を使い回し、ほかの系の印の run とは W1 で互いに断る。利用者の受信が、待つスレッドの次の手を待つ場合は止まり合うが、原典で `ctdLock` を待つスレッドの次の手を待つ場合と同じである。
- 仕様：`crates/actor/bundle/specs/execution_permit.qnt` に `ctOwner`（印の run の持ち主）と `callCallingThread` を足し、印の間の呼び出しが待つこと（`callingThreadRunIsWaitedFor`）、印の持ち主が許可の持ち主であること（`ctOwnerHolds`）、待ちの輪が無いこと（既存の `noWaitCycle`・`waiterHoldsNothing` を印の許可に広げた）を不変条件にした。負の対照は、印を見ずに断る版（`refuses-calling-thread-waiter`）と、印の run が許可を待つ者に渡さず空ける版（`calling-thread-run-leaves-it-free`）で、kernel の MBT（`execution_permit_mbt_test.rs`）の再生が退ける。
- 待ちは系全体の許可を待つので、原典がそのアクターだけを待つのと違う。これは #1831 の行に含める（#1224 で戻す）。
- 印の run が取る許可は1つとして数える（`ctOwner` は系ごとに1つ）。待ちの無い系では印が `WAITING_HOLDS` に1つ数え、待ちのある系では許可そのものが数え、印は数えない。印も数えると、同じ系の許可を2つ持つと見なされ、`sleep_released` が許可を返さずに眠る（PR #1980 のレビュー。`gated_executor_test.rs` の `a_calling_thread_run_that_sleeps_gives_the_permit_to_a_waiter` と、`execution_permit.qnt` の `stepCallingThreadSleep` を固定して再生する `calling_thread_run_sleep_matches_quint`。無作為の trace はこの順にほとんど届かない）。
- 待つ側は、許可を取れなかったときに、取る前と後で印の数と印の入った回数（`calling_thread_entries`）を読み比べ、印が無く回数も変わらないときだけ「already borrowed」で panic する。印は許可の取る前から返した後まで立つので、これで印の run が続けて許可を取る間も待ち続ける（`a_driver_keeps_waiting_while_calling_thread_runs_follow_each_other`）。待つ者の数は許可を取ってから減らす。

#### 残るずれ（`docs/pekko-differences.md` に書く）

- 場面 1'：許可を別のスレッドが持つ間に届いた tell は、届いたスレッドで処理されず、積まれて次に系を駆動するスレッドが回す。原典は送ったスレッドが `ctdLock` を待って自分で処理する（:144-150・:310-330）。許可を持つのが送り手のスレッドの CallingThread の run でも、その run は自分の mailbox しか回さない。この延期で予約が残ったアクターは、suspend の後の resume でも resume したスレッドで回らず、次の drive まで残る（原典は resume したスレッドが走らせる、:152-160。仕様の `resumeAfterDeferralWaitsForADriveTest`）。CallingThread の test actor の生成の間は、系のすべての CallingThread の run を止めて生成の後に回すので、生成の途中の別の CallingThread のアクターへの送りは受信の前に戻る（原典の `dispatch` は送ったスレッドで回す、:232-246）。3点とも系に許可が 1 つしか無い所有権の決め（`docs/guides/porting-rules.md`）と #1257 から来る。#1831 で追い、#259 の実装 PR で行を足す。戻す段は #1224（#234 段5c：系の permit をなくす）。台帳ではその行に当たるノードを移植済みに数えない。観測する原典の Spec のケースは無い。
- 解消：`CallingThreadDispatcherModelSpec` は #257 の口を待っていたが、移した（`crates/actor/bundle/tests/calling_thread_dispatcher_model_spec.rs`）。

#### 行103・行186 を閉じる条件

- 行103：`TestFSMRefSpec` の「allow access to state data」（`TestFSMRefSpec.scala:38-40`）が、`tell` の後の `settle` なしで通る（Neon の RED、`crates/actor-testkit/bundle/tests/test_fsm_ref_spec.rs` の `allows_access_to_state_data`）。
- 行186：test actor を CallingThread の dispatcher に載せ、`TestProbeSpec` の「reply to futures」（:32-39）・「reply to messages」（:41-48）・「properly send and reply to messages」（:50-57）が `expect_msg_within(0, ..)` のまま、時間切れの settle に頼らずに通る。AutoPilot が `tell` から戻る前に走ることを、送った直後に AutoPilot の副作用を読む試験で確かめる。
- testkit の dispatcher（`pekko.test.calling-thread-dispatcher`）を定義しない系（`FraktorSpec` を使わない `ActorSystem::new`）では、test actor は既定の dispatcher で動き、時間切れの待ちが系を settle する（#1213 の形）。原典では testkit の `reference.conf` が常にこの dispatcher を定義するので、定義の無い系で `TestKit` を使えない（`Dispatcher [pekko.test.calling-thread-dispatcher] not configured`）。fraktor はこの場合も動く拡張で、定義のある系の振る舞いは原典と同じ。
- 送り手のスレッドで回す run の中でメールボックスの queue が panic したとき、その巻き戻りでの予約し直しは送り手のスレッドで回さずに積む（`submit_queued`）。回すと巻き戻りの中で同じ `dequeue` に入り直す（`calling_thread_unwind_test.rs`）。原典の `runQueue` は失敗で止まり、送り手に投げ直す（:279-306）。test actor の生成の間に止めておいた run も、生成が巻き戻ったときは積み、系の終わりには `stop_all` が集めてロックの外で捨てる。止めるかどうかの判断と止めた run の追加は、取り出しと同じロックの中で行う。
- suspend された親が作る CallingThread の子は、`Create` のうしろに親の suspend の数だけ `Suspend` を積んでから予約する（`Children.scala:339-349` が `actor.start()` の前に `suspend` する）。`Create` を送ってから `Suspend` を送ると、子は送り手のスレッドですぐに回り、`pre_start` で自分に送ったメッセージを `Suspend` より先に処理する（`calling_thread_child_suspend_test.rs`。仕様は `actor_termination.qnt` の `noReceiveUnderAFailedParent`、負の対照 `NoSuspendInheritance`）。
- 場面 2・3 は、本物のアクターで、受信の中で自分に送ったメッセージが送ったあとに処理されることと、suspend 中に送ったメッセージが resume を送ったスレッドで処理されることを試験で確かめる。場面 1' は、#1257 の中継のアクターの形で、送り手が失敗せず、許可を持つスレッドの後の run で処理されることを確かめる。

#### Quint の確かめ（`calling_thread_dispatch.qnt`）

1. **壊すと不変条件が破れる。** 設計が避ける誤りを mode にし、`run` で1つずつ破れを示す（`quint test` で 15 件通過）。

   | mode | 誤り | 破れる不変条件 | run |
   | --- | --- | --- | --- |
   | `AlwaysSubmit` | 送りが積むだけで、送り手が回せても回さない（#259 の前の振る舞い） | `deferredOnlyWhenPermitTaken` | `bugAlwaysSubmitTest` |
   | `NestedRun` | 再入の送りが、受信の中でアクターをもう一度回す | `echoAfterItsSender` | `bugNestedRunTest` |
   | `RunWhileSuspended` | suspend 中の送りがアクターを回す | `nothingWhileSuspended` | `bugRunWhileSuspendedTest`（Rust の再生は `finishRun` で退ける） |
   | `ResumeIdle` | resume が積まれたものを回さない（原典の :217-218 を落とす） | `noStrandedMessages` | `bugResumeIdleTest` |
   | `SenderEnters` | 許可を持たない送り手が系に入って失敗する（**過去の bug #1257 の持ち込み**） | `senderNeverFails` | `bugSenderEntersTest` |

2. **すべての遷移に届く。** `quint run --mbt --max-steps 12 --n-traces 3000` の `mbt::actionTaken` を数え、`holdPermit`・`releasePermit`・`send`・`drive`・`process`・`finishRun`・`suspend`・`resume`・`idle` がどれも 500 回以上起きた（2026-12-07）。
3. **状態と action と、本番の関数の対応表。**

   | 仕様 | 本番（#259 で足すもの・使うもの） |
   | --- | --- |
   | `outerHolder` | `GatedExecutor` の許可の持ち主（`Executor::lend`・`try_lend`、外側で持つスレッドの使い回し） |
   | `runner`・`scheduled` | メールボックスの run とセルの取り出し、`MailboxStatus` の scheduled の bit（`Mailbox::try_schedule`） |
   | `submitted`・`drive` | `ManualTask::Run` を `ManualExecutor::submit` に積むことと、`run_one`・`run_until_idle` がそれを回すこと |
   | `send` | `ActorRef::send_message` → `Mailbox::send` → `Mailbox::schedule`。CallingThread のときの分かれ道を足す |
   | `process`・`finishRun` | run の 1 件の `invoke` と、`set_as_idle` |
   | `suspend`・`resume` | system message の `Suspend`・`Resume`（場面 3） |
   | `queue`・`processed` | メールボックスのキューと、再生の試験が記録する受信の順 |
   | `senderFailed` | 送り手のスレッドの panic（#1257 の再生の `senderFailed` と同じ） |

4. **検査の大きさと、見られないもの。** `quint verify --max-steps 8` と `quint run --max-steps 12 --max-samples 3000` で違反なし。スレッドは2本、外から送るのは3通まで。見られないもの：3本以上のスレッド、bounded のキューが満ちる場合、system message の種類ごとの順（`mailbox_scheduling.qnt` が見る）、停止と閉じたメールボックス（`mailbox_close_drain.qnt`）、許可を待つ（#256 の `take_permit`）系の公平さ。
5. **原典の振る舞いとの対応（仕様の漏れの確かめ）。** 上の「原典の3つの場面」の表の行ごとに、仕様の action と不変条件が1つ以上ある：場面 1 は `send` の回す枝と `syncSendIsProcessed`（同期の送りが未処理のまま戻るのは理由を記録したときだけ。PR #1980 のレビューで `invariant` に入れた）・`sendRunsOnTheSenderTest`・`syncSendStoppedBySuspendTest`、別のスレッドが回す間の送りは `sendWhileAnotherThreadRunsTest`（実行の途中で止めるので Rust では再生せず、`calling_thread_drive_test`・`calling_thread_cross_thread_stress_test` が見る）、1' は `holdPermit` と `deferredOnlyWhenPermitTaken`・`sendFromAnotherThreadWhilePermitTakenTest`、2 は `process` の echo と `echoAfterItsSender`・`reentrantSendIsDeferredTest`、3 は `suspend`・`resume` と `nothingWhileSuspended`・`noStrandedMessages`・`suspendedSendRunsOnResumeTest`。
6. **過去の bug の持ち込み。** #1257（許可を持たない送り手が系に入って失敗する）を `SenderEnters` として持ち込み、`senderNeverFails` が破れる（上の表）。

#### 実装の順と、重なる PR

実装は `executor/executor_value.rs`（run を回す口）と `dispatch/mailbox.rs`（`schedule` の分かれ道）に触る。#1820（#256 段5a-3）と #1741（#1286 の段）が `executor_value.rs` を変えるので、両方のマージ後の main の上で作る。MBT は `calling_thread_dispatch.qnt` の run を本物のアクターと2本のスレッドで再生し、上の5つの mode の負の対照を Rust の再生が退けることを同じ PR に入れる。
