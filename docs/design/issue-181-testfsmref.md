# 設計：#181 TestFSMRefSpec（testkit の TestFSMRef を用意する）

[Issue #181](https://github.com/fraktor-io/fraktor-rs/issues/181) の第1段（設計だけ）の記録である。実装は、別の担当がこの設計をレビューして通ってから、別途指示を受けて行う。この文書は実装を含まない。

対象は Pekko v2.0.0 の `testkit/src/test/scala/org/apache/pekko/testkit/TestFSMRefSpec.scala` である。原典の本体は `testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala`（`TestActorRef` を継承し、`stateName`、`stateData`、`setState`、タイマの proxy を足したもの）と、`actor/src/main/scala/org/apache/pekko/actor/FSM.scala` である。

台帳の対象ノードは `testkit/src/test/scala/org/apache/pekko/testkit/TestFSMRefSpec.scala`（`testkit:TestFSMRefSpec`、`test_cases_approx: 6`、`status: unported`、`needs.testkit: ['extends-pekko-spec', 'pekko-spec', 'within', 'await-cond', 'test-fsm-ref']`）の1件だけである。第2段でこのノードを green にする。

## 1. 原典のケースを数え直した結果と、移す先の対応表

原典を `" in {"` の数で数え直した。`ignore` と `pending` は無い。

- 「A TestFSMRef must」の下に2件
- 「A TestFSMRef Companion Object must」の下に4件
- 合計6件。台帳の目安6件と一致する

移す先は `crates/actor/testkit/tests/test_fsm_ref_spec.rs`（ノード1件＝ファイル1件、冒頭に出典のコメントを残す）である。

| 番号 | 原典のケース | Rust のテスト名 | 区分 |
|:---:|:---|:---|:---|
| 1 | allow access to state data | `allows_access_to_state_data` | 移す。ただし下の注1と注2の条件が付く |
| 2 | allow access to timers | `allows_access_to_timers` | 移す |
| 3 | allow creation of a TestFSMRef with a default supervisor | `allows_creation_with_a_default_supervisor` | 移す |
| 4 | allow creation of a TestFSMRef with a specified name | `allows_creation_with_a_specified_name` | 移す |
| 5 | allow creation of a TestFSMRef with a specified supervisor | `allows_creation_with_a_specified_supervisor` | 移す |
| 6 | allow creation of a TestFSMRef with a specified supervisor and name | `allows_creation_with_a_specified_supervisor_and_a_name` | 移す |

作らない・除外の提案は0件である。本 Spec には、provider をクラス名で選ぶケースのような、JVM や設定ファイルに固有のケースは無い。HOCON の設定を写す部分も本 Spec には無い（`PekkoSpec` の設定は土台の話で、本 Spec のケースは設定値を見ていない）。そのため、前例（#154 の D1、G0b の決定 E）の「HOCON は型付きの入力にする」という判断は、本件では生成の選択肢（名前と supervisor）を型付きの引数で受ける形にだけ効く（§3）。

注1（ケース1とケース2の同期性）：原典は `fsm ! "go"` の直後の行で `stateName` を読む。ケース2の「タイマを開始した後に `isTimerActive` が真」「取り消した後に偽」も、移植では制御メッセージを通るので同じく非同期である。原典の `TestActorRef` は CallingThreadDispatcher で動くので、送信がその場で処理される。今の fraktor-rs の実行器では送信はキューに入り、待ちの運転手が処理するので、直後に読むと古い状態が見えうる。移植のテストは、送信の後で `awaitCond` に当たる `FraktorSpec::await_cond` で状態が変わるまで待ってから確かめる形にする。待ちは、ハンドルが持つ「処理を終えた制御メッセージの通し番号」が、送った最後の番号に達することでも待てるようにし、値の一致だけでは空振りで通らないようにする（§3.1、§4 の I6）。送信したその場で処理されるという強い同期性そのものを確かめる形への書き戻しは、testkit の CallingThreadDispatcher（[Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) の段7b、[Issue #259](https://github.com/fraktor-io/fraktor-rs/issues/259)）の後とする。これはケースの除外ではなく、待ち方の違いである。アサーションの内容（状態名と状態データの遷移）は弱めない。

注2（ケース1の状態タイムアウト）：ケース1の後半は `setState(timeout = 100.millis)` の後、80〜500ミリ秒の範囲で状態タイムアウトが発火し、`StateTimeout` のイベントで状態2へ移ることを見る。今の `Fsm` にはタイマも状態タイムアウトも無い（§2）。この部分は §3.4 のタイマ発火の案（案Aか案Bか）をレビューで確定してから実装する。確定できない場合は、ケース1を「状態データの読み書き（タイムアウト以外）」と「状態タイムアウト」に分け、後者だけを保留として報告し、台帳を green にしない。

## 2. 対応する本体が fraktor-rs にすでにあるか

2026-11-26 の main（`f08cc4a`）で確かめた。

| 原典の本体 | fraktor-rs の現状 |
|:---|:---|
| `FSM`（状態関数、`goto`、`stay`、`using`、遷移の通知） | ある。`crates/actor/bundle/src/kernel/actor/fsm.rs` の `Fsm<S, D>` と `fsm_state.rs` の `FsmState<S, D>`（[Issue #194](https://github.com/fraktor-io/fraktor-rs/issues/194)、PR #244 で `FsmView` が入った）。状態関数は `Props` の factory の中で `Fsm` の値として組み立てる形である |
| `FSM.stateName`、`FSM.stateData`（本体の外から読む口） | 無い。`Fsm::current` は非公開で、外から読めるのは状態関数へ渡す `FsmView<S>`（`listener_count` と `state_name` だけ、データは無い）だけである |
| `FSM.applyState`（`TestFSMRef.setState` の実体） | 無い。遷移は `Fsm::make_transition`（非公開）がイベント処理の中でだけ行う |
| FSM のタイマ（`startTimerWithFixedDelay`、`startTimerAtFixedRate`、`startSingleTimer`、`cancelTimer`、`isTimerActive`、`isStateTimerActive`） | 無い。`fsm.rs` のモジュール文書が「Timers, state timeouts, and `onTermination` are not part of it」と明記している |
| `StateTimeout` | 無い。`crates/` の全体に同名の型は無い |
| `ActorContext` から scheduler を取る口 | 無い。`ActorContext` の公開メソッドにスケジューリングは無く、`ActorSystem` にも scheduler の公開口は無い（testkit には `ManualScheduler` があるが、アクターへはつながっていない） |
| `TestActorRef`（`TestFSMRef` の親クラス） | 無い。`crates/actor/testkit` に同名の型は無い。[Issue #182](https://github.com/fraktor-io/fraktor-rs/issues/182) で別に移す対象である |
| `TestFSMRef` | 無い。台帳の `needs` の `test-fsm-ref` が未充足である |
| 任意の親の下に子を作る口（ケース5と6の supervisor 指定） | ある。`ActorSystem::downgrade()` が返す `WeakActorSystem::spawn_child(parent, props, name, strategy)` が、親と名前を指定した生成を持つ |
| guardian（ケース3の既定の supervisor） | ある。`ActorSystem::resolve_actor_ref` で `/user` のパスを解決できる |
| テストの土台（`within`、`awaitCond`） | ある。`FraktorSpec::within`、`within_range`、`await_cond`（台帳の `needs` の `within` と `await-cond` は充足済み） |

所有権モデルとの関係が、本件の設計の中心である。決定文書 `docs/guides/porting-rules.md` の項目10が記録するとおり、executor がアクター本体を単独所有する決定の下で、`underlyingActor` が本体そのものを返す Pekko の API をどう表すかは未決である。したがって本件は、本体への `&mut` を返す形は採らない。代わりに、状態の複製を持つ共有ハンドルと、本体への制御メッセージで表す（§3）。この形は #194 で入った `FsmView` の形（状態関数へは読み取り専用の面だけを渡す）とも重ならない。`FsmView` はイベント処理の最中に状態関数へ渡す面であり、本件のハンドルはテスト側がイベント処理の外から読む面で、役割が違う。

## 3. 新しく足すものと、公開 API の形

置き場所の決め方を先に書く。`TestFSMRef` は testkit の型なので `crates/actor/testkit` に置く。`TestActorRef`（#182）と重なる部分は、生成（supervisor と名前の指定、ランダムな名前）と、本体への同期アクセスの土台である。本件では汎用の `TestActorRef` を作らず、FSM 専用の最小の土台（共有ハンドルと制御メッセージ）に閉じる。理由は2つある。第一に、#182 の対象は `TestActorRefSpec` の23件で、要求する面が本件より広く、本件に引き込むと範囲が膨らむ。第二に、土台の形（本体を返さず、複製と制御メッセージで表すこと）自体は #182 と共有できるので、#182 の設計のときに、本件の `FsmHandle` と制御メッセージの置き場所を共有化の候補として引き継げるよう、この文書に形を残す。

### 3.1 fraktor-actor（kernel）に足すもの

新しい型は、syn チェッカーの型ごとに1ファイルの決まりに従い、1型1ファイルで置く。シグネチャは設計の形であり、名前の細部は実装のときに既存の命名へ合わせる。

```rust
// crates/actor/bundle/src/kernel/actor/fsm_handle.rs
/// 状態とデータの複製と、タイマの有効な名前の集合を持つ共有ハンドル。
/// `Fsm` が遷移のたびに書き、テスト側がいつでも読む。
#[derive(Clone)]
pub struct FsmHandle<S, D> { /* Arc<spin::Mutex<FsmSnapshot<S, D>>> */ }

impl<S: Clone, D: Clone> FsmHandle<S, D> {
  pub fn state_name(&self) -> Option<S>;
  pub fn state_data(&self) -> Option<D>;
  pub fn is_timer_active(&self, name: &str) -> bool;
  pub fn is_state_timer_active(&self) -> bool;
  /// 何もしない番号付きの制御メッセージ（番兵）を送り、その番号を返す。
  pub fn send_sentinel(&self) -> u64;
  /// ハンドルが持つ、処理を終えた制御メッセージの通し番号の最大値を返す。
  pub fn processed_sequence(&self) -> u64;
}
```

`send_sentinel` と `processed_sequence` は、§3.1 の番兵と通し番号をテスト側から使う口である。テストは `let n = fsm.send_sentinel(); spec.await_cond(|| fsm.processed_sequence() >= n, max)` の形で待ってから読む。kernel 側の番兵の組み立てと処理済みの番号の読み取りは、ほかの読み取りの口と同じく feature `test-support` の下に置く。

- ハンドルは、外から受け取って付ける形にする。`Fsm::attach_handle(&mut self, handle: FsmHandle<S, D>)` を足し、`D: Clone` の境界はこのメソッドにだけ付ける。`Fsm::new()` で作った通常の機械はハンドルを持たず、既存の利用者にコストと制約を足さない。
- ハンドルは `TestFsmRef` が1つ作り、包んだ factory が機械を作るたびに複製を渡す（§3.3）。再起動で factory が呼ばれ直しても、同じハンドルが新しい個体に付き直す。
- スナップショットは、次の時点で書く。(1) `attach_handle` の時点と `start_with` の時点で、その時点の開始状態を書く。`initialize()` を呼ばない機械（原典のケース1とケース2は呼ばない）でも、生成の直後から `state_name` が読める。(2) `make_transition` が `current` を置いたら、通知の有無によらず書く（`stay().using(d)` でデータだけが変わる場合を含む）。移る先に状態関数が無いときだけ書かない。アクター自身から見た名前と親は、ハンドルではなく、テストの機械の状態関数が記録した `self_ref` で確かめる（§3.3）。
- ハンドルは「処理を終えた制御メッセージの通し番号の最大値」を持つ。番号は `TestFsmRef` が送るときに振り、制御メッセージに載せて運ぶ。ハンドルは、処理した制御メッセージの番号で最大値を更新する。発火の印は番号を持たず、番号を進めない（印で進むと、繰り返しタイマのケースで、取り消しの処理より先に待ちが抜けてしまう）。番号は、再起動と、停止でスナップショットを空に戻す操作をまたいで保つ（ハンドルのうち、空に戻す対象はスナップショットとタイマの記録だけであり、番号とタイマの世代の数えは戻さない）。テストと性質ベーステストは、送った最後の番号まで進んだことを待ってから読む（値の一致で待つと、途中の状態が最後と同じ値の操作列で空振りするため）。
- ハンドルが状態データの複製を返すため、`D: Clone` が要る。原典の `stateData` は参照を返すので、これは Rust 側の制約として API 文書に書く。`Clone` でないデータの機械は、ハンドル無しの通常の形で使う。
- ハンドルの共有には、kernel の `Arc`（`kernel::sync` のもの。ポインタ幅の原子操作が無いターゲットでは `portable-atomic-util` から来る）と `spin::Mutex` を使う。

```rust
// crates/actor/bundle/src/kernel/actor/state_timeout.rs
/// 状態タイムアウトが発火したときに、機械が自分へ届けるイベント。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateTimeout;
```

```rust
// crates/actor/bundle/src/kernel/actor/fsm.rs への追加（形）
impl<S, D> Fsm<S, D> {
  /// 状態関数の無い状態への移動を含む、原典の `applyState` に当たる遷移を、
  /// 制御メッセージ経由で受け付けるための内部の入り口（公開しない）。
  pub(crate) fn apply_state(&mut self, context: &mut ActorContext<'_>,
                            name: Option<S>, data: Option<D>,
                            timeout: Option<Duration> /* stop reason は §3.5 */);
  // 名前とデータは Option で受け、kernel の中で None を今の値に置き換えてから、
  // goto として（常に通知する形で）適用する。テスト側は今の状態を知らないので、
  // FsmState を組み立てて渡す形にはしない
}
```

制御メッセージの組み立てと送信は、別のクレートである `fraktor-testkit` の `TestFsmRef` が行うので、`pub(crate)` では届かない。公開の経路は1つに決める。`fraktor-actor` に cargo の feature `test-support` を足し、testkit 向けの面をすべて、その feature の下でだけ公開する。対象は、制御メッセージの型と組み立て（状態の設定、タイマの開始と取り消し、番兵、発火の印）だけではなく、`FsmHandle` とその読み取りの口、`Fsm::attach_handle`、期限のスレッドが読む「張った、取り消した」の記録まで含む。置き方は次の形にする。`pub(crate)` の型を `pub use` で再公開する形は、rustc の E0364 でコンパイルできず、syn-check の module-wiring の決まり（末端モジュールへの `pub mod` の禁止、`pub use` は直属の子モジュールからだけ）にも反するので採らない。

- `kernel/actor/test_support.rs` を、子モジュールを持つ非末端モジュールとして置き、`#[cfg(feature = "test-support")] pub mod test_support;` で出す。
- その配下に非公開の子モジュール（例：`test_support/fsm_handle.rs`）を置き、中身の型とメソッドは `pub` で書く。`test_support.rs` は直属の子モジュールだけを `pub use` する。feature が切れているときは、このモジュール自体が存在せず、外部のクレートからは到達できない。
- `Fsm::attach_handle` は、`Fsm` が常時公開の型なのでモジュールでは隠せない。メソッド自体を `#[cfg(feature = "test-support")]` で囲う。
- feature が切れているときに未使用の警告が出ないよう、`Fsm` のハンドルの保持、制御メッセージの分岐、testkit 専用のコードも、同じく `#[cfg(feature = "test-support")]` で囲う。

この形は、一時ディレクトリで rustc と cargo を流して確かめた。feature を切った形では自クレートが警告なしで通り、外のクレートからは到達できず（E0433）、feature を入れた形では外のクレートから `FsmHandle` を使えた。`fraktor-testkit` がこの feature を有効にする。原典で `applyState` が `private[pekko]` であることに合わせ、既定の公開 API には出さない（約束を足さないため）。`Fsm::receive` が通常のイベントより前に処理する。制御メッセージはメールボックスの中で利用者のメッセージと同列に並ぶので、順序は「送った順」に保たれる。

制御メッセージの種類によって、状態タイマと世代への扱いが違う。通常のイベントと同じ扱い（前の状態タイマの取り消しと世代を上げること）をするのは、状態の設定だけである。タイマの開始と取り消しは、原典の proxy が `receive` を通らず状態タイマに触れないことに合わせ、世代を上げず、状態タイマも取り消さない。

### 3.2 fraktor-actor（kernel）に足すタイマの表

`Fsm` の中に、名前からタイマへの表を持つ。

```rust
// crates/actor/bundle/src/kernel/actor/fsm_timer.rs（形）
pub(crate) struct FsmTimer {
  name: String,            // 空文字も許す（§5）
  message: Message,        // 発火時に自分へ送るメッセージ
  kind: FsmTimerKind,      // Single / FixedDelay(Duration) / FixedRate(Duration)
  generation: u64,         // 名前付きタイマの取り消しと置き換えの判定に使う（振り方は §3.2）
}
```

- 同じ名前で開始すると、前のタイマを取り消して置き換える（原典の `setTimer` の意味論）。
- 名前付きタイマの世代は、表の行ごとに振らない。機械全体で単調に増える1本の数えから振る（原典の `timerGen` と同じ）。数えは共有のハンドルに置き、再起動をまたいで続ける。状態タイマの世代（機械の世代）も同じく、共有のハンドル側で進め、再起動で戻さない。再起動前の状態タイマの印が、再起動後の個体の世代に一致してしまうためである。行ごとに振ると、取り消して同じ名前で張り直したときに世代が振り直され、古い印が新しい行に通ってしまう。包んだメッセージは表の行だけが持ち、印は (名前, 世代) だけを持つ（古い印が古いメッセージを運ぶ余地を無くすため）。
- 存在しない名前の取り消しは、何もしない（原典の `cancelTimer` は存在しない名前でも例外を投げない）。
- `is_timer_active(name)` は表に名前があることと等しい。状態タイマは別の1枠で持ち、`is_state_timer_active()` が見る。
- 世代は kernel の `Fsm` が振る。発火は、生のメッセージではなく、世代を載せた内部の印で届く（名前付きタイマは (名前, 世代)、状態タイマは世代）。`Fsm::receive` が受信の中で判定する。表にあって世代が合うときだけ受け付け、単一タイマなら表から消してから、表の行が持つ包んだメッセージを取り出してイベントとして処理する。送る側で判定する形（判定と到着の間に取り消しや遷移が割り込む競合がある）は採らない。
- 停止のとき（`post_stop`）は、原典の `terminate` と同じく、すべてのタイマを取り消して表を空にし、状態タイマも消し、ハンドルのスナップショットも空に戻す。再起動では、新しい個体が空の表から始まる（§3.3 の factory の形で、ハンドルは開始状態で書き直される）。
- タイマの表の操作（開始、取り消し、有効か）は、この表だけで完結する。発火の仕組みは §3.4 で分ける。

### 3.3 fraktor-testkit に足す `TestFsmRef`

```rust
// crates/actor/testkit/src/test_fsm_ref.rs と test_fsm_ref/test_fsm_ref_value.rs
pub struct TestFsmRef<S, D> {
  actor: ActorRef,
  handle: FsmHandle<S, D>,
  supervisor: ActorRef,   // 生成時に決まった親
  name: String,
}

`TestFsmRef` は `Fsm` の値を直接は受け取らない。`Props::new` が `Fn() -> A` を取り、`Fsm` は `Clone` ではないので、値では再起動のたびに作り直せない。factory を受け取り、ハンドルは `TestFsmRef` が1つ作って、包んだ factory が機械を作るたびに `attach_handle` で付け直す。

impl<S, D> TestFsmRef<S, D>
where S: Clone + PartialEq + Send + Sync + 'static, D: Clone + Send + 'static {
  /// 既定の supervisor（guardian）とランダムな名前で作る。原典の `TestFSMRef(factory)`。
  pub fn new<F>(system: &mut ActorSystem, factory: F) -> Self
  where F: Fn() -> Fsm<S, D> + Send + Sync + 'static;
  /// 名前を指定して作る。原典の `TestFSMRef(factory, name)`。
  /// 名前が不正か使用中なら `Err`（原典は例外）。
  pub fn with_name<F>(system: &mut ActorSystem, factory: F, name: &str)
    -> Result<Self, ActorCreationError>
  where F: Fn() -> Fsm<S, D> + Send + Sync + 'static;
  /// supervisor を指定して作る。原典の `TestFSMRef(factory, supervisor)`。
  /// その親の子として作る。
  pub fn with_supervisor<F>(system: &mut ActorSystem, factory: F, supervisor: &ActorRef) -> Self
  where F: Fn() -> Fsm<S, D> + Send + Sync + 'static;
  /// supervisor と名前を指定して作る。原典の `TestFSMRef(factory, supervisor, name)`。
  pub fn with_supervisor_and_name<F>(system: &mut ActorSystem, factory: F,
    supervisor: &ActorRef, name: &str) -> Result<Self, ActorCreationError>
  where F: Fn() -> Fsm<S, D> + Send + Sync + 'static;

  pub fn actor_ref(&self) -> ActorRef;
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef); // 原典の `!`
  pub fn name(&self) -> &str;
  pub fn supervisor(&self) -> ActorRef;

  pub fn state_name(&self) -> S;   // 開始前は panic（§5）
  pub fn state_data(&self) -> D;
  /// 原典の `setState`。`None` の要素は今の値を保つ（原典の既定引数と同じ）。
  /// `timeout` の `None` は状態タイマを張らないことを表す。
  pub fn set_state(&self, state_name: Option<S>, state_data: Option<D>, timeout: Option<Duration>);
  pub fn start_timer_with_fixed_delay(&self, name: &str, message: Message, delay: Duration);
  pub fn start_timer_at_fixed_rate(&self, name: &str, message: Message, interval: Duration);
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration);
  pub fn cancel_timer(&self, name: &str);
  pub fn is_timer_active(&self, name: &str) -> bool;
  pub fn is_state_timer_active(&self) -> bool;
}
```

supervisor を指定する生成には、名前の拒否を `Result` で返す口が要る。既存の口を探した結果、`WeakActorSystem::spawn_child` は名前を拒否されると panic する形しかなく、`ActorSystem` 側には `try_actor_of`（トップレベル用）があるが、任意の親の下で `Result` を返す口は無い。並行の PR にも同じ口は無いことを確かめたうえで、kernel に `WeakActorSystem::try_spawn_child(parent, props, name, strategy) -> Result<ActorRef, ActorCreationError>` を足し、`spawn_child` はその上に panic する形で残す。渡す監督戦略は既定の戦略である。新しい公開 API なので、§8 の確認点に挙げる。

子の生成の経路は、今は名前の検査だけであり、トップレベルの生成が通る設定の検証（dispatcher とルーターの検証）を通らない。戻り値を `ActorCreationError` にすると、設定の検証もされると読める形になるので、子の経路にも同じ検証を通す。入口によって検査が違う形は、[Issue #278](https://github.com/fraktor-io/fraktor-rs/issues/278) がトップレベルで直している欠陥の型であり、子の側で同じ形を作らない。実装の段では、既存の検証の関数を探して子の経路からも使う。`try_spawn_child` の名前の引数は、既存の `spawn_child` と `try_actor_of` に揃えて `Option<&str>` とする。名前なしの生成（ケース5の、supervisor を指定して名前は自動採番の形）が要るためである。`spawn_child` は、名前ありと名前なしの両方を `try_spawn_child` へ委譲し、誤りでは panic する形に載せ替える。親がもう生きていない場合と、システムが終了している場合は、`try_spawn_child` では `Err` を返し（トップレベルの `try_spawn_user` が終了を `Err` で返す形に揃える）、`spawn_child` の panic はその上に残る。

既存の公開 API である `ActorContext::actor_of`（名前ありの子の生成で、`InvalidActorNameException` を返す）は、戻り値の型を変えない。設定の検証は、issue #247（ https://github.com/fraktor-io/fraktor-rs/issues/247 ）が直すまでは名前の検査だけとする（既知のずれであり、理由は §9 の末尾に書く）。#247 で、`actor_of` も設定の検証を通す形に `try_spawn_child` とそろえる。

ケース3〜6が原典で確かめる `underlyingActor.supervisor` と `underlyingActor.name` は、原典ではアクターが構築時に `context.parent` と `context.self.path.name` を自分のフィールドへ記録したものである。移植では、本体を返さないので、`TestFsmRef` が生成時に決まった supervisor と名前を保持して返す。ただし、それだけをテストで引数と比べるのは、自分の入力を返すだけの同語反復になり、実際にその親の子としてその名前で作られたことを確かめていない。そこで、パスでの確認を必須にする。`actor_ref().path().parent()` が supervisor のパス（ケース3では `resolve_actor_ref` で解決した `/user` の guardian のパス）と等しいことと、`actor_ref().path()` の名前が指定の名前であることを、ケース3〜6のすべてで見る。加えて、テストの機械の状態関数がメッセージを受けたときに `context.self_ref()`（アクター自身から見た参照）を記録し、その path の親と名前も同じであることを確かめる。原典のアクターが `context.parent` と `context.self.path.name` を自分のフィールドへ記録する形と同じで、面は増やさない。

ランダムな名前は、原典の `TestActorRef.randomName` と同じく、既存の名前と衝突しない生成名を使う。既存の生成名の仕組み（`actor_of` が採番する名前）に乗り、独自の採番は作らない。

### 3.4 タイマの発火をどうするか（レビューで確定してほしい点）

ケース2は発火を見ていない（開始して有効を確かめ、取り消して無効を確かめるだけである）。発火が要るのは、ケース1の状態タイムアウトだけである。

決めた形は案Aである（運用判断、2026-11-26。設計レビューの推奨と同じ）。ただし、最初の版の案A（送る側のスレッドが世代を判定し、生のメッセージを送る形）は採らない。競合（判定と到着の間に取り消しや受信が割り込む）と、単一タイマを表から消せない問題があるためである。決めた形は次のとおりである。

- 名前からタイマへの表、状態タイマ、世代、`StateTimeout`、受信の中での判定は、kernel の `Fsm` に置く（§3.2）。
- kernel は時間を数えない。発火の要求の出口を1つだけ作る。ハンドルが「張った、取り消した」の記録を持ち、testkit の期限のスレッドがそれを読んで、期限が来たら世代を載せた印を送り返すだけにする。判定は受信の中で行う。
- 期限のスレッドは、`TestFsmRef` の drop と、対象のアクターの停止で止める。

案B（`ActorContext` に scheduler の口を足す形）は採らない。kernel の `Scheduler` の port は [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) の段6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）が持ち主であり、いま本件がその port の形と公開 API を先に決めると二重になる。案Aでも kernel は時間を数えず、Scheduler の port 越しに時刻へ触れるという移植の規約に反しない。kernel の `Fsm` に公開のタイマ API を足さない限り、案Aは「testkit の外では発火しない」という約束を足すことにはならず、未移植の機能が無いだけである。その代わり、API 文書で「タイマは `TestFsmRef` の下でだけ動く」と約束しないことと、`fsm.rs` のモジュール文書の「Timers … are not part of it」を、表と判定はあるが発火は段6の port の後である、という正確な文へ直すことが条件である。

後追いを別件として切る。段6（#257）が入ったら、発火の要求の出口を Scheduler の port へ差し替え、そのときに FSM の内側からのタイマの公開 API を足して、FSMTimingSpec と FSMActorSpec へ進む。kernel の表と判定は作り直さずに済む形にしてある。

範囲の外を1つ記録する。FSMActorSpec も台帳で `test-fsm-ref` を要求している。そこでは FSM の内側（遷移ハンドラの中）から単一タイマを開始し、状態ごとのタイムアウトも使う。ハンドルが見せるタイマは、誰が張ったかによらず kernel の表を写す形にする。ただし、FSM の内側からのタイマの API そのものは本件では作らず、上の後追いの件で扱う。

### 3.5 `setState` の `stopReason` と `onTermination`

原典の `setState` は `stopReason: Option[FSM.Reason]` も取るが、本 Spec のケースは使っていない。今の `Fsm` には `onTermination` も停止理由の処理も無い。本件では `stopReason` の引数は作らず、ケースが使う範囲（状態名、データ、タイムアウト）に限る。停止理由で止める振る舞いは、本体の `Fsm` に停止の意味論が入るときに一緒に扱う。これはケースの除外ではなく、本体の未移植部分の切り分けである。

同期の `TestFsmRef::set_state` は、Pekko の `TestFSMRef.setState` と同じく旧予約と世代を保つ（#370）。明示した有限期限は同じ世代に追加する。たとえば旧50 ms、新200 msなら、各期限にその時点の状態へ `StateTimeout` が届く。公開の `FsmControl::SetState` をメールボックスに送る場合と汎用の直接受信に渡す場合は、先に旧予約を取り消し、世代を進める。

同期経路では、`test-support` の `FsmHandle::set_state_on_caller` が呼び出し固有の確認メッセージを送り、先行メッセージの処理を待つ。executor の貸出中に確認を再検査し、遷移とタイマ操作の反映を終えてから、その要求専用の返信で超過を返す。遷移やタイマ操作の失敗、本体の停止は超過より先に呼び手へ伝わる。期限を省略すると旧予約は残る。遷移先の既定期限を追加する仕様は #375 で追跡する。固定版 `5114e7e` に、その[設計](https://github.com/fraktor-io/fraktor-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/docs/design/issue-370-375-set-state-timer.md)と[Quint モデル](https://github.com/fraktor-io/fraktor-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/crates/fraktor-actor/specs/test_fsm_ref.qnt)を保存している。

### 3.6 no_std で書けるか

- fraktor-actor 側の追加（ハンドル、タイマの表、制御メッセージ、`StateTimeout`）は `core` と `alloc` と、kernel がすでに使う `spin::Mutex`（`kernel::sync::lock`）だけで書ける。`std` の import は足さない。時刻は `core::time::Duration` で表し、実時間の計測は持たない（期限の管理は案Aでは testkit 側、案Bでは scheduler の port 側にある）。
- fraktor-testkit 側は、もともと `std` のクレートである（`FraktorSpec` が `std::time::Instant` などを使う）。案Aの期限スレッドも `std` の範囲で書ける。
- ハンドルのスナップショットは kernel の `Arc` と `spin::Mutex` で持ち、スレッド境界を越えられる（`S` と `D` に既存の `Send` の境界がある）。

## 4. 守る性質（不変条件）

| 番号 | 不変条件 |
|:---:|:---|
| I1 | スナップショットの一致：ハンドルの状態名とデータは、機械が最後に完了した遷移の後の `current` と等しい。スナップショットは、`attach_handle` と `start_with` の時点で開始状態を書き、`make_transition` が `current` を置いたら通知の有無によらず書く（`stay().using(d)` でデータだけが変わる場合を含む）。書かないのは、移る先に状態関数が無いときだけである |
| I2 | `set_state` の既定：`None` の要素は今の値を保つ。状態名だけを変えてもデータは変わらず、データだけを変えても状態名は変わらない（ケース1が両方向を見る） |
| I3 | `set_state` の遷移の扱い：状態の設定は `goto(状態名.unwrap_or(今の状態)).using(データ.unwrap_or(今のデータ))` と等価で、常に通知する。同じ状態への設定でも、遷移ハンドラと購読者に遷移が届く（原典の `State` の `notifies` の既定が真であるため）。遷移は通常と同じ経路（`make_transition`）で起きる。移る先に状態関数が無い場合は、通常の移動と同じく、状態は変わらない |
| I4 | タイマの表：名前ごとにタイマは最大で1つである。同じ名前の開始は置き換えである。`is_timer_active(name)` は、開始の後で真、取り消しと（単一タイマの）発火の後で偽である。存在しない名前の取り消しは表を変えない |
| I5 | 状態タイマは受信を単位に扱う。通常受信が取り消すのは最新の状態予約である。同期の `set_state` で追加した旧予約の印も、世代が進めば捨てる。通常のメッセージと、受け付けた名前付きタイマの印を受信するたびに、張ってある状態タイマを取り消し、世代を1つ上げる（原典の `FSM.receive` の意味論。購読の系統と ListenerTerminated と TimeoutMarker の受信では、どちらもしない）。そのうえで、遷移が次の状態のタイムアウト（明示の値、無ければその状態の既定）を持つときだけ張り直す。したがって、`stay()` で受けたメッセージの後では、状態が同じでも状態タイマは残らない。TimeoutMarker の受信は世代の一致だけを見て、世代を上げず、状態タイマの枠も空にしない。そのため、発火の直後は、次の通常のメッセージが来るまで `is_state_timer_active()` は真のままである（原典の癖を写す。FSMActorSpec がこの値を読むため） |
| I8 | 古い印は処理されない：取り消したタイマ、置き換えたタイマ、世代がずれた状態タイマの印は、届いてもイベントとして処理されない |
| I9 | 単一タイマは、受け付けた後で表から消える。繰り返しのタイマは表に残る |
| I10 | 停止したらタイマの表は空になる。状態タイマも消え、ハンドルのスナップショットも空に戻る。再起動した個体は、空の表と開始状態から始まる |
| I6 | 制御と利用者のメッセージの順序：制御メッセージはメールボックスの中で送った順に処理される。利用者のメッセージの合間に送った `set_state` は、その前後のイベントに対して送った順の位置で効く |
| I7 | ハンドル無しの機械の不変：ハンドルを有効にしない `Fsm` の振る舞いは、既存のテスト（`fsm_transition_spec` など）が見る範囲で変わらない |

## 5. 壊しうる入力

| 入力 | 何が起きうるか | 扱い |
|:---|:---|:---|
| 空文字のタイマ名 | 原典は名前を検証しないので、空文字も1つの名前として動く | 拒否しない。空文字をキーとして表に入れる。テストに1件足す（原典外） |
| 空文字のアクター名（ケース4と6） | 既存の名前の検証（`actor_of_named`、つまり `try_actor_of` の経路）が拒否する | `Err` を返す。原典は例外を投げるので、対応する失敗として扱う。`with_name` は、名前付き生成を1本化する [PR #281](https://github.com/fraktor-io/fraktor-rs/pull/281)（#278）のマージの後に、その経路へ乗せる |
| ワイルドカードを含む名前 | アクター名の検証は既存の経路の仕事である。タイマ名にはワイルドカードの意味論は無い（完全一致のキーである） | タイマ名は展開や照合をしない。連続したワイルドカード文字もただの文字列として扱う |
| 非常に長いタイマ名・状態名 | 確保は文字列の長さに比例する | 上限は設けない（原典も設けない）。PBT の抽選に長い文字列を含める |
| タイムアウト `Duration::ZERO` | 期限が即時になる | 状態タイマは次の機会に発火する。テストでは `await_cond` で届くことを確かめる |
| タイムアウト `Duration::MAX` に近い値 | 期限の加算があふれうる | 期限は飽和加算で持ち、あふれた場合は「事実上発火しない」として扱う。panic しない |
| 開始前の `state_name` の読み取り（`start_with` の前） | 原典では構築の失敗に当たる | ハンドルは `None` を返し、`TestFsmRef::state_name` は理由を書いて panic する（原典の例外に対応する失敗として、API 文書に書く） |
| 存在しない状態への `set_state` | I3 のとおり、状態は変わらない | 既存の `make_transition` の意味論に合わせ、エラーにはしない |
| 存在しないタイマの取り消し、同じ名前の再開始 | I4 のとおり | 何もしない、置き換える。どちらも panic しない |
| 停止したアクターへの `set_state` とタイマ操作 | 制御メッセージは dead letters へ行き、スナップショットは変わらない | 例外にしない。テスト側は `await_cond` の時間切れで気づく |
| 印が送られてから届くまでの間に、取り消し・置き換え・通常の受信が割り込む | 古い印が届く | 受信の中で世代を見て捨てる（I8）。Quint のモデルでも、発行と受信を分けてこの割り込みを置く（§6） |
| 状態タイマを張った後に、`stay()` で受けるイベントが来る | 原典では状態タイマが取り消され、張り直されない | I5 のとおり受信で取り消す。ケース1の形（張った後に何も来なければ発火する）と合わせて、PBT のモデルにも入れる |
| `initialize()` を呼ばない機械 | 開始状態がスナップショットに入らないと、最初の読み取りで panic する | `attach_handle` と `start_with` の時点で書く（I1） |
| 状態関数が panic して再起動する | ハンドルが止まった個体の状態を返し続ける | factory が作るたびに同じハンドルを付け直し、開始状態で書き直す（§3.3） |
| 状態関数が `stay().using(d)` を返す | 通知が無いので、スナップショットの書き忘れが起きうる | I1 のとおり、`current` を置いたら通知の有無によらず書く |
| 同じ状態への `set_state` に購読者が付いている | 通知しない形に写すと `Transition(1, 1)` が届かない | I3 のとおり常に通知する |
| 途中の状態が最後の状態と同じ値になる操作列（例：1、2、1） | 値の一致で待つと、途中で条件が成り立ち、残りの操作を落とす実装でも通る | 通し番号が最後まで進むことを待つ（§3.1） |
| 状態関数が `context.change_behavior` で振る舞いを替える | それ以降の制御メッセージは `Fsm::receive` に届かず、失われる | 本件のケースには関係しない。制御メッセージを使う機械では振る舞いを替えないことを、API 文書に書く |

## 6. PBT と Quint

### PBT は足す

原典外の性質テストを `crates/actor/testkit/tests/test_fsm_ref_property_test.rs` に足す。依存は足さず、既存の移植（#177 など）と同じく固定 seed の SplitMix64 で抽選する（`proptest` の採否は [Issue #212](https://github.com/fraktor-io/fraktor-rs/issues/212) の判断に従う）。

| 番号 | 性質 | 確かめる不変条件 |
|:---:|:---|:---|
| P1 | ランダムな操作列（イベント送信、`set_state`、タイマの開始と取り消し、`stay().using` を含む）の後で、通し番号が最後まで進むのを待った後のスナップショットが、同じ操作列を単純なモデルで追った状態名とデータに等しい。モデルは原典の意味論で追う（すべての通常の受信で状態タイマを取り消すこと、`set_state` は常に通知すること、`stay().using` でデータが変わること）。操作列の最後には、番号付きの番兵（何もしない制御メッセージ）を送ってから待つ。メールボックスが FIFO なので、番兵より前の利用者のメッセージ（番号が付かないもの）も処理済みになる | I1、I2、I3、I5、I6 |
| P1 の範囲の注意 | P1 の操作列で `set_state` に渡すタイムアウトは、`None` か十分に長い値に限る。状態タイマの発火は実時間に依存し、ランダムな操作列のモデルでは発火したかを当てられないためである。I5（受信で状態タイマを取り消すこと）は、決まった手順の固定テストで見る。長いタイムアウトで状態を設定し、`stay()` で受けるメッセージを送り、番兵で待ってから、状態タイマが有効でないことを確かめる | I5 |
| P2 | 任意の名前の列（空文字、長い文字列、重複を含む）について、開始と取り消しの後の `is_timer_active` が、名前の集合のモデルと等しい | I4 |
| P3 | 任意のタイムアウト値（`ZERO`、境界、非常に大きい値を含む）で `set_state` しても panic せず、状態名とデータは指定どおりになる | I2、§5 |

### Quint は書く

判断：書く。理由は、`set_state` がイベント処理を通らない外部からの状態の書き換えであり、既存の `crates/actor/kernel/specs/interface/fsm_transition_contract.qnt`（#194）はイベントによる遷移だけをモデルにしていて、外部からの書き換えとタイマの表と状態タイマの世代を取りこぼすためである。固定のテストは I4 と I5 の列の性質（置き換え、取り消し、古い世代の発火の抑止）を狭い範囲でしか見ない。

範囲は小さく絞る。仕様が扱う状態は kernel の `Fsm` のものなので、置き場所は既存の `fsm_transition.qnt` と並ぶ `crates/actor/testkit/specs/interface/test_fsm_ref_contract.qnt` の1ファイルだけとする。CI の検査スクリプト（`scripts/quint-check-specs.sh`）はファイルを1本ずつ確かめ（typecheck、`Test` で終わる run の存在と全件の通過、`invariant` での模擬実行で歩数が1を超えること）、2ファイルに分けると、run が無い側と init や step が無い側が落ちるためである。書き方は CI の決まり（`docs/design/quint-in-ci.md`）に合わせ、不変条件は `val invariant` を1つにまとめ、`run` の名前は `Test` で終え、負の対照は `run bug…Test` で `.expect(not(...))` を期待する形にする（`fsm_transition.qnt` の前例どおり。バグの遷移自体は実行できて不変条件を破るため）。

- 状態：今の状態名とデータ、タイマの表（名前から、世代と繰り返しの区分と個体 ID への対応）、状態タイマの有無と世代、機械の世代、届く前の印の集合（名前付きタイマの印は (名前, 世代, 個体 ID)、状態タイマの印は世代）
- 表の個体 ID は、モデルの判定用の単調な識別子である（実装の世代とは別に持つ）。世代が衝突する誤り（行ごとに振り直す形）では、古い印と新しい行の世代が同じ値になり、世代だけでは古い印の誤受理を不変条件で区別できないためである。受信の判定は世代だけで行い、不変条件は、受け付けた印の個体 ID が今の行の個体 ID と一致すること（古い印を受け付けていないこと）を確かめる。表の行には繰り返しの区分も持たせ、単一タイマが受け付けの後で消えること（I9）を表せるようにする。再起動の遷移（`restart`。表を空にし、開始状態へ戻し、世代の数えは戻さない）も遷移に含める
- 遷移：`sendEvent`（受信で状態タイマを取り消し、世代を上げる）、`setState`（要素の `Option` を非決定的に選ぶ。通常の受信と同じく取り消しと世代の更新をしてから適用する）、`startTimer`、`cancelTimer`、印の発行（`timerDue`）と受信（`receiveMarker`）を分けた2つの手。発行と受信の間に `sendEvent`、`setState`、`cancelTimer` が割り込める
- 不変条件：`snapshotMatches`（I1）、`oneTimerPerName`（I4）、状態タイムアウトが処理されるのは、張ってから通常のイベントを受けていないときだけであること（I5）、取り消し・置き換えたタイマの印はイベントとして処理されないこと（I8）、単一タイマは受け付けた後で表から消えること（I9）
- 遷移のうち `receiveMarker` は、名前付きタイマの印を受け付けたときにも、通常の受信と同じく、状態タイマを取り消して機械の世代を上げる（I5）
- 負の対照：世代の判定を落とした `bugStaleStateTimer`、取り消しを落とした `bugCancelKeepsTimer`、送る側で判定し受信では判定しない `bugSenderSideCheck`、遷移のときだけ世代を上げる `bugGenerationOnTransitionOnly`、名前付きタイマの世代を行ごとに振り直す `bugPerEntryGeneration` を置き、それぞれ狙った不変条件が落ちることを確かめる

モデルにしないもの：実時間そのもの（期限は「発火してよいか」の真偽で表す）、ハンドラと購読者への通知の順序（既存の `fsm_transition.qnt` の範囲）、名前の文字列の中身（集合の要素としてだけ扱う）。

## 7. 第2段の進め方（この設計が通ってから）

1. red：`crates/actor/testkit/tests/test_fsm_ref_spec.rs` に6件を書き、台帳の対象ノードを red にする。失敗が「型が無い」ことによることを確かめる。
2. 本体：§3 の順に、fraktor-actor のハンドルと制御メッセージとタイマの表、fraktor-testkit の `TestFsmRef` を足す。新しいファイルには、自作のものも含めて Apache-2.0 のヘッダーを付ける。タイマの発火は §3.4 で確定した形で実装する。新しい関数や公開 API を足す前に、同じ働きの既存の関数を探し、並行の別の PR と同じ口を足していないかも確かめる（本件では `try_spawn_child` について確かめた記録が §3.3 にある）。レビューの経過をコードのコメントに書かない。理由は設計の文書と PR に書く。
3. green：6件を通し、台帳の対象ノードを green（6/6/6、`verified_against: v2.0.0`）にする。ケース1の状態タイムアウトが案の確定待ちで保留になった場合は、その時点で止めて報告する（台帳を green にしない）。
4. 検査：CI と同じ検査を流す（`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、ledger/tools の Python テスト、Quint の typecheck と run と負の対照、syn チェッカー）。加えて、dev-dependency を引かない `cargo clippy -p fraktor-actor --lib -- -D warnings` を流す。ワークスペースの検査は dev-dependency 経由で `test-support` が有効になってしまうため、feature を切った形（既定の公開 API に testkit 向けの面が出ていないこと）は、この1本で確かめる。
5. 多重スレッドの実行器（#234）との関係：本件の6件は、段7b（#259）の CallingThreadDispatcher を前提にしない。注1の同期性だけが段7b の後で直線の形に戻せるもので、本件の green を妨げない。

## 8. レビューで見てほしい点

- 本体を返さず、共有ハンドル（複製）と制御メッセージで表す形（§3）が、所有権モデルの決定と #182 の土台の共有化の進め方として妥当か
- `D: Clone` の制約（`attach_handle` にだけ付ける）を、`state_data` が複製を返すことの代償として妥当と見るか
- kernel に足す2つの口（feature `test-support` の下に置く testkit 向けの面一式。制御メッセージと `FsmHandle` と `attach_handle` と発火の記録を含む。と、`WeakActorSystem::try_spawn_child`）を妥当と見るか
- `set_state` と前の状態タイマの関係で、同期経路と公開制御の扱い（§3.5）
- 発火の直後に `is_state_timer_active()` が真のままになる原典の癖を写すこと（§4 の I5）
- `stopReason` と `onTermination` を本件の範囲の外に置くこと（§3.5）
- Quint の範囲（§6）が、既存の `fsm_transition.qnt` と重ならず、足りているか

タイマ発火の案Aと案Bは、§3.4 のとおり案A（kernel に表・世代・受信の中での判定を置き、発火だけを testkit が担う形）で決まった。

## 9. 設計レビュー（PR #275）への回答表

レビューレポート `pr275-design-review.md`（判定：要修正、高5件・中7件・低6件）の指摘ごとに、扱いと直した場所を書く。高の4件目（状態タイマの意味論）は、原典の `FSM.scala`（v2.0.0）の `receive` と `makeTransition` と `terminate` を読み直して確かめたうえで直した。

| 指摘 | 扱い | 内容と直した場所 |
|:---:|:---:|:---|
| 高1 | 直す | 開始状態がスナップショットに入らない問題。`attach_handle` と `start_with` の時点で開始状態を書く形に変えた（§3.1、§4 の I1、§5） |
| 高2 | 直す | `TestFsmRef` は `Fsm` の値ではなく factory を受け取り、ハンドルは `TestFsmRef` が1つ作って作るたびに付け直す形に変えた。再起動でも同じハンドルが新しい個体に付く（§3.1、§3.3） |
| 高3 | 直す | 制御メッセージの公開経路を、cargo の feature `test-support` の下でのみ `pub` にする形に決めた（§3.1） |
| 高4 | 直す | 状態タイマは遷移ではなく受信を単位に扱う形へ、I5 と P1 と Quint を書き直した（§4 の I5、§5、§6）。`set_state` と前の状態タイマの関係は、文書の約束のほうを採る選択を §3.5 に記録した |
| 高5 | 直す | 発火は世代を載せた印で届け、判定は受信の中で行う形に変えた。単一タイマは受け付けた後で表から消える（§3.2、§3.4、§4 の I8 と I9） |
| 中1 | 直す | ケース3〜6で、パス（親と名前）の確認を必須にした。加えて `pre_start` でハンドルへ書かれた `self_ref` からも名前を確かめる（§3.3） |
| 中2 | 直す | kernel に `try_spawn_child`（`Result` を返す）を足す形に決め、既存の口と並行の PR を確かめた記録と、渡す監督戦略（既定）を書いた（§3.3） |
| 中3 | 直す | `set_state` は常に通知する、と I3 を書き直した（§4 の I3） |
| 中4 | 直す | ハンドルに処理を終えた制御メッセージの通し番号を持たせ、最後の番号まで待つ形にした（§3.1、§1 の注1、§5） |
| 中5 | 直す | `stay().using(d)` でもスナップショットを書く、と I1 を書き直し、P1 の操作列にも入れた（§4 の I1、§6） |
| 中6 | 直す | 制御メッセージのうち状態タイマと世代に触れるのは状態の設定だけ、と §3.1 に書いた。停止と再起動での表の後始末も §3.2 と I10 に書いた |
| 中7 | 直す | Quint のモデルで印の発行と受信を分け、届く前の印の集合と、割り込みの手と、不変条件3件と負の対照2件を足した（§6） |
| 低1 | 直す | ハンドルの共有は kernel の `Arc` と `spin::Mutex` を使う、と §3.1 に書いた |
| 低2 | 直す | Quint の置き場所を `crates/actor/bundle/specs/` へ移し、CI の決まりに合わせた書き方を §6 に書いた |
| 低3 | 直す | 発火の直後は次の通常のメッセージまで `is_state_timer_active()` が真のままになる原典の癖を写す、と I5 に決めた |
| 低4 | 直す | FSMActorSpec との関係を §3.4 の範囲の外に書いた。ハンドルは kernel の表を写し、FSM の内側からのタイマの API は後追いの件で扱う |
| 低5 | 直す | 同期性の注をケース2にも広げ、待ちを通し番号でも待てる形にした（§1 の注1） |
| 低6 | 直す | `change_behavior` で振る舞いを替えると制御メッセージが失われることを、§5 の表に足した |
| 案A／案B | 決まった | 案A（kernel に表・世代・受信の中での判定を置き、発火だけを testkit が担う形）で決まった（運用判断）。案Bは段6（#257）の Scheduler の port と二重になるため採らない（§3.4） |
| 後追い | 別件 | 段6（#257）の後に、発火の出口を Scheduler の port へ差し替え、FSM の内側からのタイマの公開 API を足す件を、別件として切る（§3.4） |

採らないとした指摘は無い。

### 再レビュー（PR #275、HEAD 247de68）への回答

再レビューレポート `pr275-design-rereview.md`（判定：要修正（軽い）、高1件・中3件・低5件）への回答である。前回の指摘はすべて直っていることが確認された。

| 指摘 | 扱い | 内容と直した場所 |
|:---:|:---:|:---|
| 高1 | 直す | 通し番号は `TestFsmRef` が送るときに振って制御メッセージに載せて運び、ハンドルは処理した最大値を保つ形に変えた。発火の印は番号を持たず進めない。番号は再起動と空に戻す操作をまたいで保つ。P1 は最後に番号付きの番兵を送って待つ形にした（§3.1、§1 の注1、§6 の P1） |
| 中1 | 直す | 名前付きタイマの世代は、機械全体で単調に増える1本の数え（共有のハンドルに置き、再起動をまたぐ）から振る形に決めた。Quint の表を名前から世代への対応にし、印は (名前, 世代) を持ち、負の対照に `bugPerEntryGeneration` を足した（§3.2、§6） |
| 中2 | 直す | `FsmHandle` とその読み取りの口、`attach_handle`、発火の記録まで、testkit 向けの面をすべて `test-support` の下に置く形に決め、置き方（`pub(crate)` の型を `test_support` モジュールで `pub use` する）を書いた。第2段の検査に、feature を切った形の clippy を1本足した（§3.1、§7） |
| 中3 | 直す | 子の生成の経路にも、トップレベルと同じ設定の検証を通して `ActorCreationError` を返す形に決めた。名前の無い生成は本件の口に無く、親が生きていない場合は `Err` を返すことも書いた（§3.3） |
| 低1 | 直す | §5 の名前の検証の経路を `actor_of_named`（`try_actor_of`）に直し、`with_name` は PR #281 のマージの後にその経路へ乗せることを書いた（§5） |
| 低2 | 直す | 状態の設定の入り口の引数を `Option<S>` と `Option<D>` にし、kernel の中で今の値に置き換えてから通知する形に直した（§3.1） |
| 低3 | 直す | P1 のタイムアウトを `None` か十分に長い値に限り、I5 は決まった手順の固定テストで見る形にした（§6） |
| 低4 | 直す | 世代のコメントを名前付きタイマ用に直し、包んだメッセージは表の行だけが持ち、印は (名前, 世代) だけを持つ形にした（§3.1、§3.2） |
| 低5 | 直す | Quint の `receiveMarker` が、名前付きタイマの印を受け付けたときにも状態タイマを取り消して世代を上げることを、遷移の説明に明記した（§6） |

採らないとした指摘は無い。

### 3回目の確認（PR #275、HEAD 0150c98）への回答

3回目の確認レポート `pr275-design-rereview2.md`（判定：要修正（軽い））への回答である。高の1件目（公開の置き方）は、一時ディレクトリで rustc と cargo を流して、通る形を確かめてから直した。中2件目（Quint の構成）は、CI の検査スクリプト `scripts/quint-check-specs.sh` と既存の `fsm_transition.qnt` を手元で読み直して確かめた。

| 指摘 | 扱い | 内容と直した場所 |
|:---:|:---:|:---|
| 高1 | 直す | `pub(crate)` の型を `pub use` で再公開する形をやめた。`test_support` を子モジュールを持つ非末端モジュールとして feature の下で出し、中身は非公開の子モジュールに `pub` で置いて直属だけを再公開する形にし、`attach_handle` はメソッド自体を feature で囲い、ハンドルの保持と制御メッセージの分岐も feature で囲って未使用の警告を避ける形に決めた。一時ディレクトリで確かめた結果（feature を切ると外からは到達できず、自クレートは警告なし。入れると外から使える）を §3.1 に記録した |
| 中1 | 直す | `try_spawn_child` の名前の引数を `Option<&str>` に揃え、`spawn_child` は名前ありと名前なしの両方を委譲する形に直した。親の停止とシステムの終了は `Err` で返すことも書いた。`ActorContext::actor_of` は戻り値の型を変えず、設定の検証の誤りは panic する形にして文書に書くことを §3.3 に明記した |
| 中2 | 直す | Quint は1ファイル構成に直し、負の対照の期待を `.expect(not(...))` に揃えた。表に繰り返しの区分と判定用の個体 ID を持たせ、印にも個体 ID を載せ、不変条件で古い印の誤受理を区別できる形にした。再起動の遷移も足した（§6） |
| 低1 | 直す | §3.2 の矛盾していた文から「と包んだメッセージ」を削り、受信時に表の行からメッセージを取り出す形に揃えた（§3.2） |
| 低2 | 直す | 状態タイマの世代（機械の世代）も再起動で戻さず、共有のハンドル側で進めることを §3.2 に明記した |
| 低3 | 直す | §3.1 の制御メッセージの一覧に番兵を足し、§8 の確認点を testkit 向けの面一式に揃えた（§3.1、§8） |

採らないとした指摘は無い。

テストの担当が足した面：`TestFsmRef::send_sentinel` と `TestFsmRef::processed_sequence`（kernel 側の番兵の組み立てと処理済みの番号の読み取りは feature `test-support` の下）。理由：§3.1・P1・I5 の番兵の待ちを書くため。

実装で設計から変えた点：`ActorContext::actor_of` へ設定の検証を足すと、移植済みの SupervisorMiscSpec（設定に無いディスパッチャ名で子を作るケース）が壊れるため、検証の追加を取り下げた。定義に無いディスパッチャ名を受け入れるのは既知のずれとして issue #247（ https://github.com/fraktor-io/fraktor-rs/issues/247 ）で直す（運用判断、2026-11-27）。

## 10. #390：`set_state` を呼んだ側で動かす（2026-11-29）

[Issue #390](https://github.com/fraktor-io/fraktor-rs/issues/390) の設計である。`TestFsmRef::set_state` の遷移と上限の判定が、非同期に書かれるスナップショットに頼っている。原典は、呼んだ側のスレッドで機械を直接動かす。この節は、その約束を利用者に見える形で写す。同じ所にある [#380](https://github.com/fraktor-io/fraktor-rs/issues/380)（遷移で張ったタイマをその場で届けない）も同じ実装 PR で閉じる（§10.6、§10.8 の D4）。

行番号は、断らない限り main `3204849` のものである。原典は Apache Pekko v2.0.0 で、`git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>` で読んだ。

### 10.1 原典の振る舞い

- **呼ばれ方**：`TestFSMRef.setState`（`testkit/.../TestFSMRef.scala:66-72`）は `fsm.applyState(FSM.State(stateName, stateData, Option(timeout), stopReason))` を呼ぶだけである（`:71`）。`fsm` は `underlyingActor`（`:48`）で、アクターの個体そのものを返す。FSM の遷移はメールボックスも dispatcher も通らない。そのため、dispatcher の種類に関係なく、遷移は呼んだ側のスレッドで、この呼び出しの中で起きる。既定の引数 `stateName = fsm.stateName`・`stateData = fsm.stateData`（`:67-68`）も、呼んだ時点の機械の値を呼んだ側で読む。
- **止まっていたら**：`underlyingActor` は `isTerminated` なら `IllegalActorStateException("underlying actor is terminated")` を投げる（`TestActorRef.scala:124-126`）。`TestActorRef` の dispatcher は既定で CallingThread なので（`TestActorRef.scala:58-60`）、先に `!` で送ったものは、`setState` を呼ぶ時点で処理し終わっている（通常の外部呼び出しの場合）。その処理の中で機械が `context.stop(self)` を呼べば、止まるところまで同じスレッドで済む（#182 の設計 §3.5 の 4）。一方、`system.stop(ref)` は、`/user` の子なら guardian へ `StopChild` を送るだけである（`actor/.../ActorSystem.scala:970-979`）。guardian の dispatcher で処理されるので、すぐあとの `setState` が投げるかどうかは決まらない。
- **遷移**：`applyState`（`actor/.../FSM.scala:874-884`）は、停止の理由が無ければ `makeTransition` へ行く（`:876`）。`makeTransition`（`:886-914`）は次の順で動く。
  1. 遷移先に状態関数が無ければ `terminate` へ行き、上限検査には進まない（`:887-888`）。登録済みの終了フックが投げれば、その例外は呼んだ側に届く（`:933-945`）。
  2. 返事を送る（`:890-892`）。
  3. 名前が変わるか通知つきなら、`handleTransition`（`:895`。中身は `:785-788`）と `gossip`（`:896`）を呼ぶ。
  4. そのあとで `currentState = nextState` にする（`:899`）。手順 3 のハンドラが投げれば `:899` に届かないので、状態は元のままである。
- **名前付きタイマ**：遷移ハンドラの中の `startTimer`（`:596-605`）は、その場で `timer.schedule` で予約し（`:603`）、`timers(name)` に入れる（`:604`）。`isTimerActive` は `timers contains name`（`:625`）なので、`setState` から戻った直後に真になる。予約に送り手は渡らない。
- **上限の判定**：`currentState = nextState` のあとで、状態タイマを選ぶ（`:906-912`）。`SomeMaxFiniteDuration` なら何も張らない（`:907`）。`Some(d)` で d が非負なら `scheduleTimeout`（`:901-904`）が `scheduleOnce` を呼び、上限を超えればここで投げる。例外は `setState` の呼び出し元へそのまま抜ける。監督へは行かない。メッセージの処理の中ではないからである。省略または負値なら状態別既定値を使う（`:909-911`、#375）。
- **戻った直後に読める値**：`stateName`・`stateData`（`TestFSMRef.scala:53`・`:58`）、`isTimerActive`（`:100`）、`isStateTimerActive`（`:105`）は、どれも個体のフィールドをその場で読む。`setState` と同じスレッドから呼べば、`setState` が書いた値が見える。
- **タイマの口**：`startTimerWithFixedDelay`・`startTimerAtFixedRate`・`startSingleTimer`・`cancelTimer`（`:77-95`）も、個体のメソッドを呼んだ側で直接呼ぶ。`setState` と同じ形である。
- **原典のテスト**：`TestFSMRefSpec.scala:25-51` の「allow access to state data」は、`fsm ! "go"` の直後（`:38-40`）、`setState(stateName = 1)` の直後（`:41-43`）、`setState(stateData = "buh")` の直後（`:44-46`）に、待たずに読む。`setState(timeout = 100.millis)` だけは、時間切れの遷移を `within(80.millis, 500.millis)` の `awaitCond` で待つ（`:47-50`）。`:53-65` の「allow access to timers」は、`startTimerWithFixedDelay` の直後（`:61-62`）と `cancelTimer` の直後（`:63-64`）に、待たずに `isTimerActive` を読む。

### 10.2 実装前の fraktor（3204849）

- `TestFsmRef::set_state`（`crates/actor/testkit/src/test_fsm_ref/test_fsm_ref_value.rs:319-334`）は、遷移先を先に決める（`:321-324`）。`state_name` が `None` なら、`FsmHandle::state_name`（`crates/actor/bundle/src/kernel/actor/test_support/fsm_handle.rs:102`）のスナップショットから決める。次に `FsmControl::SetState` を `send_control`（`:252-254`）で送る（`:327`）。送るだけなので、遷移はまだ起きていない。
- 上限の判定は、送ったあとに呼んだ側で行う（`:328-333`）。上で決めた遷移先に `has_state_function`（`fsm_handle.rs:257`）があり、長さが上限を超え、`i64::MAX` ナノ秒でなければ panic する。`None` のときの遷移先は、まだ回っていない制御メッセージを反映していない。
- 遷移は、系を回して制御メッセージが処理されたとき（テストの `settle`）に起きる。場所は `Fsm::handle_control` の `SetState` の枝（`crates/actor/bundle/src/kernel/actor/fsm.rs:833-864`）である。最初に状態タイマを取り消し（`:838`、#370 の差）、`make_transition` を呼ぶ（`:846`）。成り立てば、上限以下で `i64::MAX` ナノ秒でない長さのときだけ状態タイマを張る（`:848-857`）。成り立たなければ `terminate` を呼ぶ（`:858-861`）。アクターの側は panic しない。
- この枝は、`make_transition` のあとに `flush_timer_ops`（`:382-416`）を呼ばない。遷移ハンドラが `FsmView` で張ったタイマは `pending_ops` に残る。`Executor` にも `FsmHandle` の記録にも届かないので、`is_timer_active` は偽のままで、タイマは撃たない（#380）。ふつうのイベントの道 `apply_next` は、遷移の前後で flush する（`:489`・`:491`）。
- タイマの口 `start_timer`（`:372-390`）と `cancel_timer`（`:398-402`）も、制御メッセージを送るだけである。
- そのため、移植のテストは `set_state`・`start_timer_with_fixed_delay`・`cancel_timer` の直後に状態や登録を読む前に `settle` を挟む（`crates/actor/testkit/tests/test_fsm_ref_spec.rs:177`・`:181`・`:199`・`:202`）。ファイル冒頭の注（`:25-29`）と §1 の注1がその理由を書いている。台帳の `testkit:TestFSMRefSpec`（`ledger/nodes.yaml:33617-33642`）は `unported`（ported 5／6）で、triage の理由は「原典 :41-46 は setState のすぐ次で読む。移植は settle を挟む（#390）」（`:33627`）である。
- `make_transition`（`fsm.rs:665-732`）は、最初に `self.current.take()` で今の状態を抜き出す（`:673`）。遷移ハンドラを回してから、`self.current` に戻す（`:703`・`:720`）。今の道では、ハンドラが panic すると監督が個体を作り直すので、抜けたままの個体は残らない。

原典と違う所は次の 4 つである。

1. 遷移が呼んだ時点で起きない。戻った直後に読むと、遷移の前の値が見える。
2. `state_name` が `None` のとき、上限で panic するかを古いスナップショットで決める。
3. 遷移で張ったタイマが届かない（#380）。
4. 遷移ハンドラが `set_state` の中で投げると、例外は呼んだ側へ届かず、監督が機械を再起動する。原典では呼んだ側へ抜け、状態は元のままである。

### 10.3 試作で比べた形

使い捨ての worktree（main `832f0f2` から作り、比べたあとに消した）で、3 つの形を作って比べた。3 つとも、`Fsm` の `SetState` の枝に flush を足した（#380）。`set_state`・`start_timer`・`cancel_timer` の 3 つの口は、同じ道を通す。

- **A（その場で直接）**：`WeakActorSystem::receive_directly`（`weak_actor_system.rs:164-166`）で、制御メッセージを機械の振る舞いに 1 回だけ直接渡す。メールボックスは通らない。`TestActorRef::receive`（`test_actor_ref_value.rs:411-416`）と同じ口である。
- **B（先に流してから直接）**：番兵を送り、その番兵が処理されるまで系を回す（今のテストの `settle` と同じ待ち）。そのあとで A と同じく直接渡す。
- **C（送って回す）**：今のとおり制御メッセージを送り、それが処理されるまで系を回す（`TestActorRef::sync_with_probe`、`test_actor_ref_value.rs:495-515` と同じ形）。

上限の判定は、3 つとも呼んだ側で、機械を動かしたあとに行う。遷移先は `state_name`、それが `None` なら動かしたあとのスナップショットの状態である。最初の試作では、機械の側で panic させて `RunOutcome::Failed` で呼んだ側へ返す形も試した。しかし、失敗の受け皿（`UnwindCatcher`）の無い系では、panic が実行器の貸し出しを突き抜け、セルがメールボックスへ戻らなかった。そのあとの `set_state` は `underlying actor is terminated` になった。そのため、この形は採らない。

| 入力 | 原典 | main（今） | A | B | C |
|:---|:---|:---|:---|:---|:---|
| P1：ケース1を、`set_state` のあとの settle を抜いて流す（`tell("go")` のあとの settle は残す） | 1/"go"、1/"buh"、時間切れで 2/"timeout" | 2/"go"、2/"go"（古い） | 原典どおり | 原典どおり | 原典どおり |
| P2：ケース2を settle なしで流す | 偽、真、偽 | 偽、偽、偽 | 偽、真、偽 | 偽、真、偽 | 偽、真、偽 |
| P3：issue の入力。状態関数の無い 9 で始め、`set_state(Some(1))`、続けて `set_state(None, None, Some(上限+1ns))` | 投げる。直後の状態は 1、状態タイマ無し | 投げない。直後の状態は 9（settle のあと 1） | 投げる。直後 1 | 投げる。直後 1 | 投げる。直後 1 |
| P4：`tell("go")` のすぐあとに `set_state(Some(1))`（settle なし） | 直後 1/"go" | 直後 1/""、settle のあと 1/"go" | 直後 1/""、settle のあと **2/"go"**（順が逆） | 直後 1/"go" | 直後 1/"go" |
| P5：遷移ハンドラが 1→2 で単一タイマ `s` を張る。`set_state(Some(2))` の直後の `is_timer_active("s")` と、撃ったときの送り手 | 真、送り手は deadLetters | 偽、撃たない（#380） | 真、deadLetters | 真、deadLetters | 真、`/user/$0`（機械自身） |
| P6：ほかのアクターの `receive` の中から `set_state` | 動く | 送るだけ（読むと古い） | 動く | `already borrowed` で panic | `already borrowed` で panic |
| P7：系を回しているのと別のスレッドから `set_state` を 200 回 | 動く（同期なし） | 0 回 panic | 両方のスレッドが `already borrowed`、最後は abort | 200 回とも `already borrowed` | 両方のスレッドが `already borrowed` |
| P8：失敗の受け皿の無い系で、上限を超えて `set_state` | 投げる。機械は生きている | 投げる。そのあとも使える | 投げる。そのあとも使える | 投げる。そのあとも使える | 投げる。そのあとも使える |
| P9：遷移ハンドラが 1→2 で投げる。`set_state(Some(2))` | 呼んだ側へ "boom"。再起動しない | 呼んだ側は何も受けない。監督が再起動する | 呼んだ側へ "boom" | 呼んだ側へ "boom" | 5 秒待って打ち切り。監督が再起動する |
| P10：`system.stop` のすぐあとに `set_state` | 決まらない（`StopChild` は guardian の dispatcher で処理される） | 投げない | 投げない | `underlying actor is terminated` | 投げない |
| P10b：機械が `tell("die")` を受けて `context.stop(self)` を呼ぶ。そのすぐあとに `set_state` | `underlying actor is terminated`（`!` の処理の中で止まり終わっている） | 投げない | （流していない） | `underlying actor is terminated` | （流していない） |
| P11：P9 のあと、もう一度 `set_state(Some(2))` | もう一度 "boom" | ―（P9b を見る） | ― | **投げない**（個体が今の状態を失っている）。§10.4 の 2 の組み替えを入れると、もう一度 "boom" | ― |
| P9b：P9 と P11 を続けて流し、factory が呼ばれた数（＝個体の数）を数える | "boom"、状態 1、"boom"、個体 1 つ | 投げない、状態 1、投げない、個体 3 つ（2 回再起動） | ― | 組み替えを入れた B で "boom"、状態 1、"boom"、個体 1 つ | ― |
| 既存のテスト（`test_fsm_ref_spec` 6、`test_fsm_ref_regression_test` 15、`test_fsm_ref_property_test` 14、変えずに流す） | ― | 全部通る | property の `the_snapshot_follows_the_model_through_random_operations` が落ちる（seed 1、13 手目、データ 357 と 356。イベントと `set_state` の順が逆になる） | 全部通る | 全部通る |

`fraktor-actor` の FSM のテスト（`fsm_test` 23、`fsm_timing_spec` 15、`fsm_timer_max_delay_test` 8、`fsm_transition_spec` 1、`fsm_transition_property_test` 8）は、flush を足した木でも全部通った。

B に §10.4 の 2 の `make_transition` の組み替えを入れた木（2 回目の使い捨ての worktree、main `832f0f2` から作り、比べたあとに消した）でも流し直した。P4・P5・P9b・P10・P10b・P11 は上の表の B の値のとおりだった。既存のテストも全部通った。testkit は `test_fsm_ref_spec` 6、`test_fsm_ref_regression_test` 15、`test_fsm_ref_property_test` 14、lib 97 である。`fraktor-actor` の FSM は、上の 5 本に `abstract_fsm_actor_test` 1、`abstract_fsm_with_stash_actor_test` 1、`fsm_ref_creation_regression_test` 2 を足した 8 本の 59 件と、lib の `fsm` 2 件である。

読み取ったこと：

- A は、先に `tell` で送ったものより前に遷移する（P4）。値は黙って原典と違ってしまう。property のテストもこれで落ちた。
- C は、遷移ハンドラの失敗が監督へ行く（P9）。原典の「呼んだ側へ抜ける」にならない。
- この表で結果の決まる入力では、組み替え後の B は P6・P7 以外で原典と合った。タイマを張ってから失敗する入力は §10.7 の 8 で扱う。P6・P7 は、`Executor::lend` の `try_lock`（`crates/actor/bundle/src/kernel/sync.rs:62`）から来る。#384・#392 と同じ根である（§10.6）。A も P7 では同じく落ちる。
- B の P11 は、`make_transition` が `self.current` を抜いたままハンドラを回すことから来る（§10.2 の最後）。直接の道では、失敗したあとも同じ個体が残るので、目に見える。§10.4 の 2 の組み替えで直ることを、P9b で確かめた。

**採る形：B**。理由は次の 3 つである。

1. P4 で順を守る。原典の既定の `TestFSMRef` では、先に送ったものはもう処理済みである。
2. P9 で遷移ハンドラの失敗を呼んだ側へ返す。
3. P10b で、先に送ったメッセージの中で止まった機械には、原典の文面で panic する。

先に系を回す部分は、CallingThread への差し替え（#420）とその実行基盤（#259）がそろうまで使う。両方が入ったら P4 と P10b を再確認し、番兵を省けるか判断する。

ただし、B は機械だけでなく系全体を回す。そのため、`set_state` のあいだに、ほかのアクターの処理や、期限の来たタイマも進む。原典でも、CallingThread でない dispatcher のアクターはテストと並んで動くので、この進み方は原典が許す範囲に入る。利用者には約束しない（API 文書には書かない）。機械だけを回す口（対象のアクターのメールボックスだけを流す）は、今の kernel に無い。足すなら新しい公開の判断なので、ここでは作らない（§10.8 の D1）。

### 10.4 直したあとの形（本番の担当 muse への申し送り）

以下、§10.6 までの Rust の行番号は、実装前と明記したものを除き 2dcea29 を指す。

#### 1. `fraktor-testkit`：`TestFsmRef`（`test_fsm_ref_value.rs`）

- 構造体に非公開のフィールドを 2 つ足す。`system: WeakActorSystem` と `dead_letters: ActorRef` である。`start`（2dcea29 の `:167-250`）の最後で、`system.downgrade()` と `system.dead_letters()` から入れる。生成の口の形は変えない。どれも初めから `&mut ActorSystem` を受けている。
- 非公開の関数を 1 つ足す。名前は自由だが、ここでは `run_on_caller(&self, control: FsmControl<S, D>)` と呼ぶ。中身は次の順である。
  1. `self.handle.send_sentinel()` の番号が `self.handle.processed_sequence()` に届くか、`self.actor_gone()` が真になるまで、`self.system.run_one()` を回す。回すものが無いときは 1ms 眠る。`TestActorRef` の `PROBE_TIMEOUT`（`test_actor_ref_value.rs:37`、5 秒）と同じ長さを超えたら、`timeout while waiting for the machine at <path> to process what was sent before` で panic する。形は `TestActorRef::sync_with_probe`（`test_actor_ref_value.rs:495-515`）に揃える。
  2. `self.check_not_terminated()` を呼ぶ。止める指示が先に積まれていれば、ここで `underlying actor is terminated` になる（P10b）。
  3. `self.system.receive_directly(&self.actor_ref, Message::new(control), self.dead_letters.clone())` を呼ぶ。送り手を deadLetters にするのは、原典の `startTimer` が送り手を渡さないことに合わせるためである（P5）。
  4. 結果が `RunOutcome::Failed { message, .. }` なら `panic!("{message}")` する（P9）。
- `send_control` は `run_on_caller` に置き換えて消す。`set_state`・`start_timer`・`cancel_timer` の 3 つから呼ぶ。
- `set_state` の新しい形は次のとおりである。
  1. `check_not_terminated` を呼ぶ。
  2. `allocate_sequence` で番号を取り、データを包む。ここまでは今と同じである。
  3. `run_on_caller(FsmControl::SetState { … })` を呼ぶ。
  4. `timeout` が `Some(delay)` で、`delay != SOME_MAX_FINITE_DURATION` かつ `delay > FSM_TIMER_MAX_DELAY` なら、遷移先を決める。遷移先は `state_name.or_else(|| self.handle.state_name())` で、ここで読むスナップショットは、機械を動かした**あと**のものである。その遷移先が `has_state_function` なら、今と同じ文面で panic する。`None` のとき、遷移が成り立っても成り立たなくても状態の名前は変わらないので、動かしたあとのスナップショットは、遷移の時点の機械の状態と同じである。実装前（3204849）の `:321-324` の「送る前に遷移先を決める」部分は消す。
- `start_timer` は今と同じく、間隔 0 の検査を先に行う。そのあと `run_on_caller(FsmControl::StartTimer { … })` を呼び、上限の panic をそのあとで行う。`cancel_timer` は `run_on_caller(FsmControl::CancelTimer { … })` だけになる。
- `send_sentinel` と `processed_sequence` は残す。`tell` のあとの待ちに、テストがまだ使う。
- API 文書を直す。`set_state` には次の 3 点を書く。
  - 先に送ったものを処理し終えてから、呼んだ側で遷移する。戻ったとき、`state_name`・`state_data`・`is_timer_active`・`is_state_timer_active` は新しい値を返す。
  - panic するのは、止まっているとき、上限を超えたとき（遷移のあと）、遷移の中で機械のハンドラが失敗したとき（その文面で）である。
  - 同じ系のアクターの受信中、または別のスレッドが実行器を貸し出し中に呼ぶと `already borrowed` になる（§10.8 の D2）。

  タイマの 3 つの口にも、同じ同期の約束を書く。系全体を回すことは書かない（§10.3）。`start` の中の「Stage 7b's calling-thread dispatcher replaces this loop」の注（`:212-223`）と並べて、`run_on_caller` の 1 の待ちを #420・#259 の完了時に見直す、と書く。

#### 2. `fraktor-actor`：`Fsm`（`fsm.rs`）

- `handle_control` の `SetState` の枝（`:888-930`）では、`if let Some(target)` の中で、`make_transition`（`:906`）のすぐあとに `self.flush_timer_ops_result(context)` を呼ぶ（#380）。状態タイマを張る（`:919-923`）より前である。原典でも、遷移ハンドラの `startTimer` が予約したあとで `scheduleTimeout` が動く。成功時だけの flush では、タイマを張ってからハンドラが panic した場合に予約が残らない。そこで、この枝では FSM と context を一時的に借りる非公開のスコープガードを通して遷移を実行する。ガードの生存期間は `make_transition` の呼び出しまでとする。戻ったらガードを解除して flush し、unwind したらガードの Drop で flush する。どちらも保留中の操作を一度だけ順に反映する。状態タイマは上限を超えたら張らず、この枝では panic もしない。最初の状態タイマの取り消し（`:893`）は #370 の差で、ここでは触らない。
- 原典には単調時計を持たない系に当たるものがない。fraktor ではハンドラの失敗を呼んだ側に届ける（D3）。有限タイマの登録で時計が無い場合（`fsm.rs:435-448`）は、登録から flush まで内部でエラーを返せる形にする。正常終了時の flush はそのエラーを従来の文面の panic にして返す。unwind 中の Drop は flush のエラーをそこで受け止め、元の panic を伝える。これで時計の欠如による二重 panic と abort を防ぐ。時計があるときは、失敗前に張ったタイマも反映する（申し送り 8）。
- `make_transition`（`:728-787`）は、遷移ハンドラか購読者への通知が panic しても、`self.current` を失わないように組み替える。原典は `currentState = nextState` を `handleTransition` と `gossip` のあと（`FSM.scala:899`）で行うので、投げれば状態は元のままである。実装前（3204849）の `:673` の `take()` をやめ、ハンドラを回すあいだは `self.current` を借りて読む。`self.current` と `self.transition_handlers` は別のフィールドなので、同時に借りられる。新しい `(状態, データ)` に入れ替えるのは、通知が終わってからにする。スナップショットを書く位置（`:784`）は、入れ替えのあとのままである。これで P11 が原典どおり、2 回目も投げるようになる（試作 P9b で確かめた。組み替えの形は §10.3 の 2 回目の木のもの）。メールボックスの道では、失敗のあとに個体が作り直されるので、振る舞いは変わらない。既存のテストも組み替えた木で全部通った（§10.3）。
- `FsmHandle`・`FsmControl` の形は変えない。test-support の公開の面は増えない。

#### 3. 公開 API

- `TestFsmRef` の公開の関数の名前・引数・戻り値は変わらない。既存の呼び方（`set_state(Some(1), None, None)` など）は、そのまま通る。試作でも既存の 35 件が全部通った。
- 振る舞いは次の 3 点が変わる。
  1. 戻った直後に新しい値が読める。これがこの issue の目的である。
  2. 遷移ハンドラの失敗が呼んだ側への panic になり、機械を再起動しない（原典どおり）。
  3. 同じ系のアクターの受信中、または別のスレッドが実行器を貸し出し中に呼ぶと `already borrowed` になる。

  2 は既定の catcher を使う系での保証である。3 の条件と記録先は §10.6 の #392 に示す。
- 既存のテストのうち、`settle` を `set_state`・タイマの口のあとに挟むものは、挟んだままでも通る（`settle` の番兵は、次に系を回したときにすぐ処理される）。

### 10.5 Quint

`crates/actor/testkit/specs/interface/test_fsm_ref_contract.qnt` を直した（指示の `crates/actor/testkit/specs/` ではなく、#181 の §6 の決定どおり `fraktor-actor` の下にある）。`fsm_timing.qnt` は直さない。`fsm_timing.qnt` には `set_state` も制御メッセージも無く（`setState` で検索して 0 件）、機械の内側のタイマだけを扱うからである。

**直す理由**：今のモデルの `setState` は、もともと 1 歩で遷移とスナップショットの書き込みを済ませる。直したあとの形と同じである。しかし、状態 9（状態関数が無い）が今の状態になることが無く、上限の判定もモデルに無いので、#390 の割れ目を表せなかった。次のものを足した。

- 開始の状態を 1 と 9 から選ぶ（`init` は `initAt(start)` を非決定的に呼ぶ）。開始の状態は `startState` に持ち、`restart` はそこへ戻る。既存の run は `initAt(InitState)` から始める形に書き換えた（中身は変えていない）。
- `setStateWith(…, over)`：上限を超える長さかどうかを引数に足した。上限を超えたら張らない。呼んだ側の panic を `callerPanics(withTimeout, over, 遷移先)` で決める。遷移先は、名前があればその名前、無ければスナップショットである。機械の側の手（`applySetState`）は、原典の規則（遷移した先に状態関数があり、上限を超える）と食い違う判定を `panicMismatch` に記録する。今までの `setState` は `over = false` の場合として残した。
- 不変条件 `callerPanicMatchesMove`（I11）と `overLimitLeavesTimerInactive`（上限を超えた遷移で状態タイマを張らない）を `invariant` に足した。
- 直す前の形を負の対照として足した。`bugQueueSetState` は、呼んだ時点のスナップショットで判定して、遷移を `pending` に積む。`bugProcessSetState` は、積んだ遷移を 1 つ処理する（settle に当たる）。`bugStep` は `step` にこの 2 つを足したものである。
- run を 4 本足した。`setStateFromAStateWithoutFunctionTest`（issue の入力。panic して状態 1、状態タイマ無し）、`overLimitIntoMissingStateDoesNotPanicTest`、`restartReturnsToTheStartStateTest`、`bugQueuedSetStateTest`（負の対照）である。

main `3204849` を取り込んだ後、(a) の変異と (b) の模擬実行を再実行し、(c) の対応と (d) の限界を照合した（quint 0.32.0、`package-lock.json` の版と同じ）。

**(a) 壊した版で違反するか**：

| 壊し方 | 結果（`quint run --invariant=callerPanicMatchesMove --max-steps=20 --max-samples=10000 --seed=0x1`） |
|:---|:---|
| 直す前の形（`--step=bugStep`） | `[violation]` |
| `bugQueuedSetStateTest`（手で書いた列） | 期待どおり `not(callerPanicMatchesMove)` で通る |
| M1：`None` のときの遷移先を、スナップショットでなく開始の状態で決める | `[violation]` |
| M2：`applySetState` がスナップショットを書かない | `[violation]` |
| M3：遷移先を見ずに、上限だけで panic を決める | `[violation]` |
| M4：panic しない | `[violation]` |
| M5：`panicMismatch' = (panicMismatch or …)` の括弧を外す | `--step=bugStep` でも M4 と組み合わせても `[ok]`（不変条件が空振りする） |
| M6：`arms` から `not(over)` を外し、上限を超えても状態タイマを張る | `--invariant=overLimitLeavesTimerInactive` で `[violation]`。遷移して上限の panic が出た直後は `stActive` が偽でなければならない |

M5 は書いている途中で実際に起きた。Quint では `x' = a or b` が `(x' = a) or b` と読まれるので、括弧が無いと記録が一度も立たない。負の対照の run が落ちたことで気づいた。既存の `acceptNamed` の `staleNamedAccepted' = ( … or … )` が括弧を付けているのも同じ理由である。

**(b) 各 action が起きるか**：状態や呼び出し結果を見る 10 個の witness に加え、各操作が実行された直後の `lastAction` を読む 11 個の witness を置いた。`quint run --invariant=invariant --max-steps=20 --max-samples=10000 --seed=0x1` に全 witness を `--witnesses` で渡した。10000 本のうち、各条件を少なくとも一度満たした列を数えた。0 のものは無い。

- #390 の枝：`witStartedWithoutFunction`（9 で始まる）4994 本、`witMovedAndPanicked`（遷移して panic）4717 本、`witMovedWithoutPanic` 8409 本、`witStayed`（遷移先が無い）6271 本、`witLeftStartStateNine`（9 で開始して現在の状態が 9 以外。移動の原因は問わない）4911 本。
- 開始の状態を変えたあとも、前からの枝が起きること：`witTimerStarted` 9859 本、`witNamedMarkIssued` 5059 本、`witStateTimerArmed` 4737 本、`witStateMarkIssued` 1345 本、`witSingleAccepted` 949 本。trace の長さは max 21、min 21 だった。`quint typecheck` と `quint test`（16 本）が通り、`invariant` の模擬実行は `[ok]` だった。
- 直前の操作別の本数は、`sendEvent` 9806、`setState` 9843、`startTimer` 9859、`cancelTimer` 9805、`timerDue` 5059、`stateTimerDue` 1345、`restart` 9814。印の処理は `acceptNamed` 1738、`dropNamed` 2122、`acceptState` 289、`dropState` 661 だった。

**(c) 本番との対応表**：

| モデル | 本番（直したあと） |
|:---|:---|
| `setStateWith` の 1 歩 | `TestFsmRef::set_state` の `run_on_caller`（先に回す待ちと直接の受信）と、そのあとの上限の判定 |
| `applySetState` | `Fsm::handle_control` の `SetState` の枝（`fsm.rs:888-930`）。`snapState'` の書き込みは `make_transition` の `write_snapshot`（`:784`） |
| `callerPanics(…, if (useName) name else snapState)` | `set_state` の 4：`state_name.or_else(|| self.handle.state_name())` に対する `has_state_function` |
| `overLimitLeavesTimerInactive` | `SetState` の状態タイマの予約条件（`fsm.rs:919-923`） |
| `over` | `delay > FSM_TIMER_MAX_DELAY` かつ `delay != SOME_MAX_FINITE_DURATION` |
| `States`（1、2）と 9 | `FsmHandle::set_state_names` に渡る状態関数の名前と、それ以外の状態 |
| `startState` と `restart` | factory の `start_with` と、再起動で作り直した個体 |
| `bugQueueSetState`／`bugProcessSetState` | 今の main の `send_control` と、settle での処理 |

**(d) 検査の範囲と、見られないもの**：20 手、10000 本の模擬実行である。全状態の網羅ではない。次のものはモデルに無く、§10.3 の試作とテストで見る。

- I11 が比べるのは呼んだ側の判定と遷移先である。I1 がスナップショットと状態の一致を保ち、名前を省略した遷移では名前が変わらない。1 歩の前に読む実装と後に読む実装の差は検出できない。9 での通常イベントは fraktor の振る舞いを写す（#448）。
- `tell` と `set_state` の順（P4）。モデルの `sendEvent` は 1 歩で処理されるので、先に回す待ちを前提にしている。
- 実行器の貸し出しと `already borrowed`（P6・P7）。
- 遷移ハンドラの失敗と `self.current` の保ち方（P9・P11）。
- 遷移ハンドラが張る名前付きタイマ（#380 の flush、P5）。モデルにはハンドラが無い。
- 上限の値そのもの（`over` は真偽だけ）と、panic の文面。
- 時計の有無と unwind 中の flush。モデルには時計の取得もハンドラの失敗もないため、申し送り 10 の二つの入力で確かめる。

### 10.6 ほかの issue との境界

- **#380** を #390 と同じ実装 PR で閉じる。遷移の成否にかかわらず、ハンドラが発行済みのタイマ操作を呼び出し中に反映する（§10.4）。
- **#370（最初に状態タイマを取り消す）と #375（`timeout` が `None` のとき既定のタイムアウトを張らない）**：どちらも同じ枝にあるが、ここでは直さない。§10.7 の red のテストは、どちらにも頼らない入力にした。状態タイムアウトを登録した状態を使わず、取り消しの有無で結果が変わらない並びにしてある。
- **#420（supervisor の戦略と CallingThread）**：独立していて、後でよい。#420 で dispatcher が CallingThread になると、`receive_directly`（`executor_value.rs:2270-2275`）が、呼び出しの中で積まれた機械自身のシステムメッセージ（ハンドラの `context.stop(self)` など）を、戻る前に処理するようになる。その差し替えと #259 の実行基盤がそろうまでは、原典 Spec :38-40 の待ちが残る（D5）。
- **#259（段7b の CallingThread の実行）**：B の「先に回す」待ちは、これの代わりである。#259 が入ったら、`tell` のあとの settle（`test_fsm_ref_spec.rs:171`）と一緒に見直す。
- **#392** に TestFsmRef の場合を追記する。アクターの受信中は、番兵を待つ `run_one` が同じ実行器を再び借りて panic する（P6）。別スレッドの場合は貸し出しが重なったときに `already borrowed` になる（P7）。原典は同一スレッドで直接呼べるが、別スレッドの状態アクセスは同期しない（`testing.md:887-891`）。対象は `set_state` と名前付きタイマの開始・取消で、状態・タイマを読む口は従来どおり使える。

### 10.7 テストの担当（Sonnet）への申し送り

1〜8 は原典との一致を検査し、9 は B の貸し出し制約を再現する。入力と期待は原典に合わせる。上限の文面は、今の `too_far("FSM state timeout")`（`test_fsm_ref_regression_test.rs` のヘルパー）を使う。前置きは #388 の差で、ここでは変えない。

1. **ケース1を原典の形に戻す**（`test_fsm_ref_spec.rs:167-190`）。`:177` と `:181` の `settle` を消し、`set_state` のすぐ次の行で読む。期待は原典の `:42-43`・`:45-46` のとおり、1/"go" と 1/"buh" である。`:173`（`tell("go")` のあと）の `settle` は残し、#420（実行基盤 #259）の注を付ける。main では `:178` が 2 で落ちる（試作 P1 の main は 2/"go"）。
2. **ケース2を原典の形に戻す**（`:194-205`）。`:199` と `:202` の `settle` を消す。期待は原典の `:60-64` のとおり偽、真、偽である。main では `:200` が偽で落ちる。
3. **issue の入力**（新しく `test_fsm_ref_regression_test.rs` に足す）。状態 9 で `start_with` し、状態関数は 1 にだけ付ける。`set_state(Some(1), None, None)` のすぐあとに `set_state(None, None, Some(上限 + 1ns))` を呼ぶ。期待は次の 3 つである。
   - 2 回目が `too_far("FSM state timeout")` の文面で panic する。
   - panic を受けたすぐあと、settle せずに読むと、`state_name() == 1`・`!is_state_timer_active()`。
   - 1 回目は panic しない。

   main では 2 回目が panic しない（試作 P3 の main）。原典の根拠は `FSM.scala:886-912` で、遷移してから `scheduleOnce` が投げる順である。
4. **遷移で張ったタイマ**（#380）。遷移ハンドラ（`on_transition_with_view`）が 1→2 で単一タイマ `s` を張る。`set_state(Some(2), None, None)` のすぐあとで `is_timer_active("s")` が真であることを確かめる。時間を進める前に状態 2 を確認する。#380 の独立した確認では、非同期版でも番兵まで処理させて状態 2 を確認し、その時点で s が有効かを読む。他の通常イベントを送らず時間を進め、タイマが撃ち、状態関数が受けたときの送り手が `dead_letters()` であることも確かめる。main では偽のままで、撃たない。原典の根拠は `FSM.scala:596-605`・`:625`・`:895` である。
5. **送った順**。`tell("go")` のすぐあとに `set_state(Some(1), None, None)` を呼び、settle せずに `state_name() == 1`・`state_data() == "go"` を確かめる。原典では `!` が先に処理されているからである（`TestFSMRefSpec.scala:38-43` の並びを、待ちを抜いて詰めたもの）。main では "" で落ちる。A の形でも落ちる（settle のあと 2/"go"）。B を選んだことを固めるテストである。
6. **遷移ハンドラの失敗（P9b）**。既定の UnwindCatcher が付いた系を使い、factory の呼び出しを数える。`on_transition` が 1→2 で panic する機械を使う。次の 3 つを確かめる。
   - `set_state(Some(2), None, None)` が、その panic の文面で呼んだ側に panic する。
   - 2 回の呼び出しを終えても factory の実行は初回生成の 1 回だけである。
   - そのあと `state_name() == 1` で、もう一度 `set_state(Some(2), …)` を呼ぶと、また同じ panic になる。

   main では、呼んだ側は panic せず、機械が再起動する。原典の根拠は `TestFSMRef.scala:71` と `FSM.scala:895-899` である（例外は呼び出し元へ抜け、`currentState` は入れ替わらない）。2 回目の確かめは、§10.4 の 2（`make_transition`）を固める。
7. **先に送ったメッセージの中で止まったあと**。状態関数が `"die"` を受けて `context.stop(&context.self_ref())` を呼ぶ機械を使う。`tell("die", …)` のすぐあとに `set_state(Some(2), None, None)` を呼ぶと、`underlying actor is terminated` で panic する。main では panic しない（試作 P10b）。原典の根拠は、`!` が CallingThread でその場で処理され、`context.stop(self)` の `Terminate` も同じスレッドで処理されること（`TestActorRef.scala:58-60`、#182 の設計 §3.5 の 4）と、`TestActorRef.scala:124-126` である。`system.stop` を入力にしない。原典の `system.stop` は guardian へ `StopChild` を送るだけで（`ActorSystem.scala:970-979`）、すぐあとの `setState` が投げるとは決まっていないからである（P10）。

8. **タイマを張ってから失敗する遷移**。既定の catcher の下、1→2 の view ハンドラで単発 s を張り、直後に「boom after timer」で panic する。呼んだ側でその文面を受け、settle も別のイベントも挟まずに状態 1、`is_timer_active("s") == true` を確かめる。別のイベントを送らず、期限に一度だけ届くことも確認する。原典（`FSM.scala:596-605,895-899`）の実走は真、成功時だけ flush する試作 B は偽だった。
9. **#392 の制約（P6・P7）**。P6 は同じ系の別アクターの受信中に set_state を呼び、再入の panic を観測する。P7 は別スレッドを受信ハンドラ内で同期点に待たせて貸し出しを保持し、その間の呼び出しで同じ panic を確認してから解放する。試行回数やスレッドの実行順には依存させない。これらは B の制約を記録するテストである。
10. **単調時計がない系での flush**。`restart_limit_zero_no_clock.rs` と同じく時計を返さない `ShardBoundary` と `UnwindCatcher` を使う。各ケースは状態 1 から始め、`set_state(Some(2), None, None)` の 1→2 の view ハンドラで有限の単発タイマ `s` を張る。ハンドラが正常に戻るケースでは、呼んだ側が `FSM timer: a finite FSM timer needs a monotonic clock, but this system has none` を受け、直後の状態は 2 である。張った直後に `boom after timer` で失敗するケースでは、プロセスは abort せず、呼んだ側が `boom after timer` を受け、直後の状態は 1 である。どちらも settle を挟まずに読む。
    - #2486 のあとは、名前つきのタイマを、張る呼び出しの中でスケジューラに頼む（`FSM.scala:603`）。時計がないときの断りもその呼び出しから出るので、遷移そのものが失敗し、直後の状態は 1、`is_timer_active("s")` は偽である。後ろの `boom after timer` には届かないので、失敗するケースは無くなった。

既存のテストは変えずに通る見込みである（試作 B で 35 件が通った）。冒頭の注（`test_fsm_ref_spec.rs:25-29`）は、「メッセージを送ったあとだけ待つ。`set_state` とタイマの口は呼んだ側で動くので待たない」に直す。

### 10.8 テスト前の決定（2026-11-29、未決 0 件）

- **D1**　案 B を採用する。番兵まで処理してから呼んだ側で直接遷移させる。
- **D2**　P6 の再入と P7 の並行使用を既存の #392 に記録する（§10.6）。新規起票は不要。
- **D3**　遷移ハンドラの失敗は呼んだ側への panic とし、監督による再起動を行わない。既定の catcher がセルを返すため、旧状態と予約済みのタイマを読める。catcher の無い系では unwind が貸し出しを抜け、セルが戻らず、次の貸し出しで系全体が停止する（`2dcea29 の executor_value.rs:3576-3587,3601-3613`）。
- **D4**　#380 は成功・失敗両経路のタイマが確認できたら #390 と同じ PR で閉じる。
- **D5**　実装後も台帳の `testkit:TestFSMRefSpec` は `unported` に残す。実装 PR で理由を「原典 :38-40 は tell のすぐ次で読む。移植は CallingThread への差し替えが無く settle を挟む（#420、実行基盤 #259）」に更新する。

### 10.9 差の一覧の #390 の行

実装後の差の一覧では、呼び出し中の遷移と上限判定（#390）、成功時・失敗時のタイマ操作の反映（#380）をともに `closed` とした。期限の起点は #378、再入・並行使用は #392、番兵待ちの5秒の打ち切りは #420 に記録した。
