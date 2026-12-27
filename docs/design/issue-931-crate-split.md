# #931 crate の分割の設計（Port & Adaptor）

- 状態：**一部承認**。レビュー指摘3点を反映した（§2.8 の受け入れ条件、§3.4、§8、§9.7）。D1 は、設計レビューで H4 を採用の候補として条件付きで承認した。その条件を §2.8 に反映した。設計裁定（2026-12-04）で、D0、D2〜D6、D8、D9 は採用された。D7 は、#938 の RED を確かめてから直すという条件つきで採用された。**D1 は保留**で、その比較を §2.8 に書いた。コードは変えていない。cargo は流していない（ローカルのビルドの承認は届いているが、S1 の基点がまだ決まっていないので使っていない）。
- 基点：`fa322b3bc`（この設計を書いた時点の main）。棚卸しは `f447cb643` で読まれている。この設計で使う事実は、`fa322b3bc` で読み直して「確認済」と書く。読み直していないものは「未確認」と書く。
- 材料：
  - [#931](https://github.com/fraktor-io/fraktor-rs/issues/931) の本文（目標と完了条件）
  - 棚卸し `port-inventory.md`（以下「棚卸し」）
  - 旧実装 `j5ik2o/fraktor-rs` の `modules/actor-core-kernel` と `actor-adaptor-std`
  - PR #920（#849）。オーナーの指示で、今の形のままマージされる。その `close()` の形は、この設計で既知の違反として直す（§3.2 の C12、§3.3）

## 目的

`crates/actor/bundle` を、次の5つの crate に組み替える。依存の向きはコンパイラに守らせる。

| crate | 環境 |
|:---|:---|
| `fraktor-actor-port` | no_std |
| `fraktor-actor-kernel` | no_std |
| `fraktor-actor-adaptor-std` | std |
| `fraktor-actor-adaptor-tokio` | std / tokio |
| `fraktor-actor`（バンドル） | 既定 std、tokio は追加 |

守る原則は4つある。

- kernel は adaptor を知らない。
- adaptor は port だけを知る。kernel を知らず、kernel を駆動しない。
- 実行、待ち、終了の進行、完了と期限の判断は kernel が持つ。
- 入力の adaptor も、入力の port から入る。

既存の `fraktor_actor::…` の呼び出し元（fraktor-testkit を含む）は、変えずに保つ。

## 結論

1. **この設計で一番大きな判断は順番である。** 棚卸し §11 の順（先に crate を分け、ask の一族を拡張 trait にする）をとると、公開 API が2回変わる。`.ask(` などを呼ぶ 41 ファイル、`.await_result(` などの 40 ファイル、`.close()` の 28 ファイルを、一度は書き換えることになる。この設計は、それを避ける順を推奨する（§6）。
   - 先に `fraktor-actor-port` と `fraktor-actor-adaptor-std` を分ける。これで「adaptor が kernel を知らない」が、早い段からコンパイラで守られる。
   - ask と終了の待ちは、kernel がまだ `fraktor-actor` の中にある間に kernel へ移す。
   - kernel の crate を分けるのは最後にする。その段は、ほぼファイルを動かすだけになる。
2. **E0116 は、kernel に固有メソッドを置くことで避ける。** `ActorRef::ask`、`ActorSelection::ask`・`resolve_one`、`ActorRef::ask_with_status`、`TerminationFuture::await_result`、`ActorSystem::close` を kernel の固有メソッドにする。中身は kernel が判断する。待つ手段と実時間の時計だけを、port から借りる（§2.3、§3.2）。拡張 trait も `#[doc(hidden)]` の暫定の口も、要らなくなる。
3. **プロセスに1つの能力（panic の捕捉、実行の文脈の名前、待ちの時計と待機）は、新しい port `ExecutionHost` にまとめる。** これは系ごとの boundary から渡さない。テストの boundary 14個は、どれも `ChannelBoundary` を包んでいるだけで、新しい既定メソッドを転送しない（確認済、§2.4）。boundary から渡すと、その14個の振る舞いが変わる。
4. **`ShardBoundary` の型引数と `HostDnsConfiguration` の形は変えない。** どちらも、公開 API を変えない形がある（§2.5、§2.6）。
5. 公開 API の**変更**は2件に絞れる。一つは、`ChannelBoundary` 以外の boundary だけで std の系を組む利用者の振る舞い。もう一つは、本番の std で系の scheduler が進むようになること（不具合の修正。§8）。あとはすべて**追加**である（§5.3）。

---

## 裁定（設計レビュー、2026-12-04）

- **採用**：D0 (B)。S1 で port の crate を作って分割を始めるので、kernel を切り出すのが S10 でもオーナーの指示と合う、という判断である。D2〜D6 と D9 も、提示どおり採用された。
- **D8**：S11 で同期の port まで作る。S12 は別に判断する。
- **子 issue**：作ってよい（§6 の各段）。
- **D1 は保留**：H1 には互換の差がある。自前の `ShardBoundary` だけで std の系を組む既存の利用者が `install_std_host` を呼ばないと、panic の捕捉、permit の判定、待ちの振る舞いが変わる。リポジトリの中に利用例が無くても、互換の差として扱う。既存の呼び出し元を変えずに std の動作を保てる組み立ての案を比べること、という指示である（§2.8）。
- **D7 の条件**：kernel が進め方を持つ方向で進める。ただし先に、#938 が test-support の無い本番相当の組み立てで RED になることを確かめ、確かめてから直す（§8.3）。
- **確かめ方**：
  - feature の確かめには、Cargo の examples を使えない。examples には dev-dependencies が入るからである。外部の利用者と同じ形の、独立した小さな利用側の crate で確かめる（§9.6）。
  - 試験の確かめには、ソースの `#[test]` の名前の一覧を使えない。cfg で消えた試験を見つけられないからである。移す前と後で、実際に選ばれて流れた試験の一覧を、組み立ての条件ごとに照らし合わせる（§9.7）。

## 1. 5つの crate の中身と依存

### 1.1 fraktor の中の crate どうしの依存

```text
fraktor-actor (バンドル) ──┬──> fraktor-actor-kernel ──> fraktor-actor-port
                          ├──> fraktor-actor-adaptor-std ──> fraktor-actor-port
                          ├──> fraktor-actor-adaptor-tokio ──> fraktor-actor-port   (feature "tokio")
                          └──> fraktor-actor-port
fraktor-testkit ──> fraktor-actor (features = ["test-support"])
```

| crate | 本番の依存（fraktor の中） | dev-dependency（fraktor の中） |
|:---|:---|:---|
| `fraktor-actor-port` | なし | なし |
| `fraktor-actor-kernel` | port | **なし**（adaptor にも testkit にも、バンドルにも戻らない） |
| `fraktor-actor-adaptor-std` | port | なし |
| `fraktor-actor-adaptor-tokio` | port | なし |
| `fraktor-actor` | port、kernel、adaptor-std（optional、feature `std`）、adaptor-tokio（optional、feature `tokio`） | fraktor-testkit（今と同じ） |

- 今の `fraktor-actor` は `fraktor-testkit` に dev-dependency している（確認済、`crates/actor/bundle/Cargo.toml`）。testkit はバンドルに依存するので、この dev-dependency をバンドルに残しても循環はしない。ただし kernel の crate には持ち込まない。持ち込むと、testkit からバンドルを経て adaptor へ届くので、「試験でも kernel から adaptor へ依存しない」に反する。
- kernel の単体試験で adaptor の型を使っているのは 18 ファイルである（確認済、`fa322b3bc` を Python で数えた）。内訳は `ChannelBoundary` が 17、`UnwindCatcher` が 4、`SenderThreadTrampoline` が 1 で、testkit を使うものは無い。これらは kernel の中の試験用の代役に置き換える（段 S5）。旧実装の `actor-core-kernel` は `fraktor-actor-adaptor-std-rs` を dev-dependency にしていた（確認済、旧 `Cargo.toml` の `[dev-dependencies]`）。今回はこれを作らない。

### 1.2 外部の crate への依存

| crate | 外部の依存 | 理由 |
|:---|:---|:---|
| port | `portable-atomic-util`（`cfg(not(target_has_atomic = "ptr"))`、alloc） | `Arc` と `Weak` の別名を port に置くため（§2.1） |
| kernel | `linkme`、`portable-atomic`、`spin`、`portable-atomic-util`（同じ cfg）、`critical-section`（`cfg(not(target_has_atomic = "64"))`）。dev は `critical-section`（std）、`itf`、`quint-connect`、`serde` | 今の `fraktor-actor` の no_std 側の依存を、そのまま引き継ぐ |
| adaptor-std | `getrandom`（`RandomIdGenerator`）、`windows-sys`（`cfg(windows)`、`windows_ip_helper.rs`） | 今の std 側の依存 |
| adaptor-tokio | `tokio`（`rt`、`sync`、`time`）。dev は `tokio`（`test-util`、`macros`） | 新規 |
| fraktor-actor | `critical-section`（feature `std` で `critical-section/std`） | 最終のバイナリに critical section の実装を入れるのは、組み立ての側の仕事。今の `std = ["dep:getrandom", "critical-section/std"]` のうち、後ろ半分を引き継ぐ |

### 1.3 中身

| crate | 中身 |
|:---|:---|
| port | §2 の port の trait と、その契約の型。`Arc`・`Weak` の別名。 |
| kernel | 今の `src/kernel` の全部。加えて、ask の protocol と待ち（段 S9）、駆動のループと終了の待ちと `close`（段 S7）。std は使わない。 |
| adaptor-std | port の std の実装：`ChannelBoundary<E>`（運ぶ物を型引数にした channel）、`CondvarSignal`、`SystemClock`、`StdLockFactory`、`UnwindCatcher`、`RandomIdGenerator`、`SenderThreadTrampoline`、`SystemHostDnsConfiguration`、`RevolverSchedulerDriver`、`StdExecutionHost`（新規、§2.3）、Windows の補助。 |
| adaptor-tokio | port の tokio の実装：`TokioChannel<E>`、`TokioSignal`、`TokioClock`、`TokioTickDriver`（§7）。 |
| fraktor-actor | `pub use fraktor_actor_kernel::kernel;`（§4.1）と、`pub mod adaptor`（std の組み立て）、`pub mod tokio`（feature `tokio`）、`library_extension!` と `linkme` の再公開。kernel と adaptor をつなぐのは、ここだけである。 |

---

## 2. port の一覧

「入力」は、外から kernel の公開の口に入る経路である。「出力」は、kernel が port を通して外の能力を使う経路である（棚卸し §10 の分け方）。

### 2.1 出力の port（今ある trait を port に移す）

型と操作は、棚卸し §9.1 を `fa322b3bc` で照らした（確認済：trait の名前と置き場所。シグネチャは棚卸しの表のまま、未確認のものは無い）。

| port | 操作 | 契約の型（一緒に port へ） | 呼び出し元ごとの契約 |
|:---|:---|:---|:---|
| `Clock` | `monotonic(&self) -> Duration` | `Duration` | **系の時計**。`set_clock` で手で進める時計を入れてよい。再起動の窓、scheduler の時刻、mailbox の期限が読む。実時間の待ちの期限には使わない（§2.3） |
| `WakeSignal` | `notify(&self)`、`wait(&self, Duration) -> bool` | — | 待つ側は kernel（`await_envelope`）と、kernel の待ちのループ（段 S7）。`wait` はスレッドを止める。これが契約である（tokio の側の扱いは §7） |
| `LockFactory`、`RawLock` | `new_lock(&self) -> Box<dyn RawLock>`、`lock(&self, &mut dyn FnMut())` | `RawLock`（`unsafe trait`） | 公開のキューの構築子。executor の中は `SpinLockFactory` のまま |
| `FailureCatcher` | `run(&self, &mut dyn FnMut()) -> RunOutcome` | `RunOutcome` | actor の配送ごと。系に無くてもよい（`None`）。**`ExecutionHost` の捕捉とは別物**（§2.3） |
| `DeadLetterTrampoline` | `run(&self, DeadLetterJob)` | `DeadLetterJob` | いつ出すかは kernel が決め、すぐ走らせるか列に積むかは実装が決める（棚卸し §3。直さない） |
| `IdGenerator` | `next_id(&self) -> Result<i16, IdGenerationError>` | `IdGenerationError`、`IdGeneratorPolicy` | 設定の解釈（`IdGeneratorPolicy::from_config_value`、`pub(crate)`）は kernel に残す |
| `HostDnsConfiguration` | `name_servers(&self)`、`resolv_conf(&self)` | `ResolvConf`、`ResolvConfParser`、名前サーバの番地の解析 | §2.6 |

port に移した型は、kernel が今の場所で `pub use` し直す。だから `fraktor_actor::kernel::clock::Clock` などのパスは変わらない。

### 2.2 kernel に残す、外と話す trait

| trait | 残す理由 |
|:---|:---|
| `ShardBoundary` | `post(Envelope)` と `poll() -> Option<Envelope>` が kernel の `Envelope`（中に `ActorRef` と `Message`）を運ぶ。§2.5 の形にすれば、port に要るのは型引数つきの `Transport<E>` だけになる。`ShardBoundary` 自体は kernel の公開の trait のまま残る。そのため、利用者の `impl ShardBoundary for …` は1行も変わらない |
| `Actor`、`Extension`、`MessageQueue`、`Scheduler`、`EventSink` など | 棚卸し §9.1 の「対象外」のとおり。利用者が kernel の領域を広げるための拡張点で、環境の能力ではない |

### 2.3 新しい出力の port：`ExecutionHost`

プロセスの実行環境が持つ能力を、1つの trait にまとめる。いま kernel が `crate::adaptor::…` を名前で呼んでいる所（区分 A）と、adaptor が `Instant` や `Condvar` で待っている所（区分 C の待ち）を、まとめて置き換える。

```rust
// fraktor-actor-port（名前は仮）
pub type PanicPayload = Box<dyn Any + Send>;

pub trait ExecutionHost: Send + Sync {
  /// body を走らせ、巻き戻ったら payload を返す。既定：捕まえない。
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> { body(); Ok(()) }
  /// payload を panic として戻す。既定：出どころを書いた panic。
  fn resume(&self, payload: PanicPayload) -> ! { … }
  /// 呼び手の実行の文脈の名前。std ではスレッドごとに違う値。既定：None。
  fn context_id(&self) -> Option<usize> { None }
  /// 実時間の単調な時刻。呼び手のブロックする待ちの期限だけに使う。既定：None。
  fn wait_time(&self) -> Option<Duration> { None }
  /// 呼び手が1回の待ちに使う信号。既定：None。
  /// S7 で、`Arc` ではなく `Box<dyn WakeSignal>` にした。port を、原子的なポインタの無い
  /// target（thumbv6m、#243）でも組めるようにするためで、共有は kernel の待ちの中で行う。
  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> { None }
}
```

- **既定の実装が、今の no_std のスタブ（`lib.rs:18-76`）と同じ動きになる**（確認済：スタブは捕まえず、文脈を記録せず、`declared_context` は boundary の値をそのまま返す）。no_std の利用者は何もしなくてよい。
- **std の実装 `StdExecutionHost` は adaptor-std に置く。**
  - `catch` と `resume`：`std::panic::catch_unwind` と `resume_unwind`
  - `context_id`：thread-local の連番。`usize::MAX` は使わない
  - `wait_time`：`Instant` から得る
  - `new_wait_signal`：`CondvarSignal`
- kernel の中では、今の `ignore_unwind`、`settle_unwind`、`catch_unwind<R>`、`resume_panic` を、`catch` と `resume` の上に組んだ kernel の私的な関数にする。

**呼び出し元ごとの契約（今の `Clock` のように、呼び手ごとに要るものを分けた）**

| 呼び出し元 | 使う操作 | 要る契約 |
|:---|:---|:---|
| `request_fatal_termination`、`finish_fatal_termination`、`with_permit`、`with_reused_permit`、`impl Drop for ActorSystem`（A1-A4、A7、A9-A15、A17） | `catch`、`resume` | 系に `FailureCatcher` が無くても捕まえる（A9。棚卸し §6 の P1 のとおり、`FailureCatcher` には相乗りしない） |
| `Executor::lend`、`try_lend`、`GatedExecutor::declared_context`（A5、A6、A8、A16） | `context_id` | 同時に生きうる2つの文脈は、同じ値を返さない。`ShardBoundary::reentry_context_id` と同じ契約 |
| 待ちのループ（段 S7）、`AskFuture`・`TerminationFuture` の待ち、`close` | `wait_time`、`new_wait_signal` | **実時間で進み、止まらず戻らない**。`set_clock` で入れた手で進める時計は使えない。`ShardBoundary::monotonic_time` も使えない。`ClocklessBoundary`（`tests/restart_limit_zero_no_clock.rs:54-56`）はこれを読むと panic し、しかもその系で `ask(...).await_result(...)` を呼んでいる（`:114`、確認済） |

**permit の束（P2）は、新しい記録の仕組みを足さずに消せる。**

- `GatedExecutor` は、no_std のためにすでに「permit を持つ文脈」を `holder` に記録している（`gated_executor.rs:49`、`:99-110`、確認済）。
- `declared_context` を `host.context_id().or_else(|| boundary.reentry_context_id())` にする。std ではスレッドの名前で `is_held_by` が働くので、`holds_permit` と `HeldPermit` と thread-local の記録（`held_permits.rs`）は要らなくなる。
- std ではスレッドの名前が先に立つので、boundary が定数を返しても std では読まない。これは #688 の決定と同じ結果になる。棚卸しの P2-a、P2-b のどちらとも違う第3の形で、要判断 D2 に載せる。

**`ExecutionHost` をどこから入れるか（要判断 D1）**

| 案 | 中身 | 判定 |
|:---|:---|:---|
| H1（初版の推奨。裁定で保留） | kernel がプロセスに1つの登録口を持つ（`kernel::host::install(&'static dyn ExecutionHost)`。1回だけ入り、無ければ既定）。登録するのは組み立ての側で、バンドルの `ChannelBoundary::new()`（§4.2）と、バンドルの明示の口 `fraktor_actor::adaptor::install_std_host()` が呼ぶ。kernel の単体試験は、kernel の中の試験用の host を登録する | panic とスレッドはプロセスの事実なので、プロセスに1つという形が実体に合う。リンクの細工が要らない。std の系は、どれも `ChannelBoundary` を作ってから系を作るので、間に合う。**ただし、自前の boundary だけで組む既存の std の利用者には届かない（互換の差。§2.8）** |
| H2 | `ShardBoundary` に既定メソッド `execution_host()` を足す | テストの boundary 14個が転送せず、振る舞いが変わる（§2.4）。採らない |
| H3 | `linkme` の distributed slice で、リンクのときに集める | `library_extension.rs:191-195` の doc のとおり、どの項目も使われない crate は丸ごと落ちる。`ChannelBoundary` を型の別名にすると、型の中身は使う側の crate で単相化されるので、adaptor-std の目的のファイルがリンクに残る保証が無い。採らない |
| **H4（比較し直した後の推奨）** | `critical-section` と同じ、`extern "Rust"` の記号を最終のバイナリが1つだけ定める形 | 確実にリンクされ、boundary に関係なく届く。初版では、記号を定める側の手間を理由に退けた。§2.8 で手間を数え直し、推奨に改めた |

**H1 で結果が順に左右されないようにする決まり**（H1 を採る場合。H4 では順は関係しない）

- kernel は、系を作るとき（`ActorSystem::new` と `with_*`）に、その時点の host を読んで系に持たせる。以後、その系の host は変わらない。系の途中で、捕まえ方や文脈の名前が変わることは無い。
- 系を作る前に、boundary は必ず作られる。バンドルの `ChannelBoundary` か、それを包む boundary を使う系では、`ChannelBoundary::new()` の登録が系を作るより先に終わっている。だから、同じ試験のバイナリでどの試験が先に走っても、結果は変わらない。
- kernel の単体試験（`#[cfg(test)]`）では、何も登録されていないときの既定を、kernel の中の試験用の host にする。kernel の単体試験には、自前の boundary だけで系を組むものがある（下の表）。それでも、走る順で結果は変わらない。
- 順に左右されうるのは、std の系を `ChannelBoundary` を一度も作らずに組む場合だけである。今のリポジトリには、そういう呼び出し元は無い（確認済、§2.4）。その利用者は `install_std_host()` を1回呼べばよい。§5.2 の変更の一覧に入れる。

### 2.4 試験の boundary（確認済）

`crates/*/tests/*.rs` と testkit の中の `impl ShardBoundary for` は 14 個ある。表には、必須の5つ以外にどのメソッドを実装しているかを書いた。「包む」は、その struct がフィールド（tuple struct を含む）に `ChannelBoundary` を持つことを、struct ごとに Python で確かめた結果である。

| ファイル | boundary | 必須の5つ以外 |
|:---|:---|:---|
| boundary_close_failure_test.rs | CloseFailingBoundary | monotonic_time、failure_catcher |
| boundary_close_failure_test.rs | PollFailingBoundary | monotonic_time |
| boundary_close_replay_test.rs | CloseFailingBoundary | monotonic_time、failure_catcher |
| fatal_delivery_replay_test.rs | ExitRecordingBoundary | monotonic_time、exit_on_fatal_error |
| guardian_supervisor_strategy_test.rs | ClocklessBoundary | monotonic_time、failure_catcher |
| receive_timeout_clock_test.rs | FadingBoundary | monotonic_time |
| receive_timeout_clock_test.rs | ChatteringBoundary | monotonic_time、wake_signal |
| restart_limit_zero_no_clock.rs | ClocklessBoundary | monotonic_time |
| scheduler_settings_max_delay_test.rs | NoCatcherBoundary | monotonic_time、wake_signal |
| supervision_resume_spec.rs | ClocklessBoundary | monotonic_time |
| system_reentry_test.rs | OneContextBoundary | failure_catcher、reentry_context_id |
| when_terminated_test.rs | CountingExitBoundary | monotonic_time、exit_on_fatal_error |
| when_terminated_test.rs | CloseUnwindsOnce | monotonic_time |
| testkit test_kit_value_test.rs | SlowBoundary | なし |

14個とも、struct のフィールドに `ChannelBoundary` を持っている。`NoCatcherBoundary` と `OneContextBoundary` は `struct X(ChannelBoundary)` の形である。新しい既定メソッドを転送するものは1つも無い。H1 なら、どれも書き換えずに済む。

`tests/` と testkit の中で、`ActorSystem::new` か `with_*` を呼んでいて、しかも `ChannelBoundary` を一度も作らないファイルは無い（確認済）。1つだけ引っかかった `test_actor_ref_value.rs` は、doc の文に `ActorSystem::new` と書いてあるだけだった。

kernel の単体試験にも `impl ShardBoundary for` が6個ある。`SilentBoundary`、`QueueBoundary` が2個、`EndlessBoundary` の4つは、自前の列で運ぶ。`HoldingBoundary`、`ObservedBoundary` の2つは `ChannelBoundary` を包む。前の4つは、kernel の試験用の host を既定にすることで動きを保つ。後の2つは、S5 で kernel の試験用の代役に包み直す。

### 2.5 `ShardBoundary` と `Envelope`：型引数を公開 API に出さない形

棚卸し §9.2 は、`ShardBoundary<E>` に型引数を付ける案（公開 API の変更）だった。この設計では、次の形で変更をなくす。

- port に `Transport<E: Send>` を置く。操作は `post(E)`、`poll() -> Option<E>`、`poll_within(Duration) -> Option<E>`、`has_pending()`、`close()`、`wake_signal()`、`monotonic_time()` の7つ。
- adaptor-std は `ChannelBoundary<E>` として、どの `E` にも `Transport<E>` を実装する。中身は見ない。今の実装も `envelope.is_some()` しか見ていない（棚卸し §9.2、`channel_boundary.rs:69`）。
- kernel の `ShardBoundary` は、今の形（`Envelope` を運ぶ、型引数なし）のまま残す。
- バンドルの `fraktor_actor::adaptor::ChannelBoundary` は、`adaptor_std::ChannelBoundary<Envelope>` を包む**バンドルの newtype** にする。
  - kernel の `ShardBoundary` を実装し、各メソッドは中身へ転送する。`failure_catcher` は `UnwindCatcher`、`exit_on_fatal_error` は `process::exit` を返す。
  - H1 を採る場合だけ、`new()` と `Default` で std の host を登録する。H4 では登録は要らない。
- 今の公開の形は `pub struct ChannelBoundary`、`new()`、`Default`、`impl ShardBoundary` だけである（確認済、`channel_boundary.rs:37-82`）。newtype でも、同じパスに同じ形で出せる。
- 型の別名（`type ChannelBoundary = adaptor_std::ChannelBoundary<Envelope>`）は採らない。この形だと、kernel に `impl<T: Transport<Envelope>> ShardBoundary for T` の blanket impl が要る。そのとき、下流の crate の `impl ShardBoundary for 自前の型` と重ならないかを、試作で確かめる必要がある。それに、H1 の登録を差し込む所が無い。

### 2.6 `HostDnsConfiguration`：解析を port の契約の型に寄せる

棚卸し §9.2 の条件 (b)：`SystemHostDnsConfiguration` は、kernel の `ResolvConfParser::parse_lines`（`system_host_dns_configuration.rs:154`）と `DnsSettings::parse_nameserver_address`（`:277`）を呼んでいる（確認済）。

- **推奨（D4-a）**：`ResolvConf` と `ResolvConfParser`、名前サーバの番地の解析（`NameserverAddressError` と一緒に）を、port の契約の型と、その構築の関数として移す。
  - kernel は今のパスで `pub use` し直す。`DnsSettings::parse_nameserver_address` は port の関数へ委ねる。
  - trait の形は変わらないので、公開 API は変わらない。
  - resolv.conf の書式は、`resolv_conf()` が返す `ResolvConf` の契約そのものなので、port に置いてよい。
- 代案（D4-b）：port を「生の内容を返す」形にする（棚卸しの案。trait の形が変わる）。
- 代案（D4-c）：`SystemHostDnsConfiguration` をバンドルに置く（暫定）。

### 2.7 入力の port

| # | 入力 | 口 | 変えること |
|:---|:---|:---|:---|
| I1 | メッセージの到着 | `ActorRef::tell` | なし |
| I2 | 系の1歩 | `ActorSystem::run_one`、`run_until_idle` | なし。ただし adaptor からは呼ばない。待ちのループは kernel に入る（S7） |
| I4 | scheduler の刻み | **新しい port `SchedulerTick`**：`next_tick(&self) -> TickOutcome`、`close(&self)`、`is_closed(&self) -> bool`。`TickOutcome` も port に置く | `LightArrayRevolverScheduler` が実装する。`RevolverSchedulerDriver::start` は `start<S: SchedulerTick + 'static>(scheduler: Arc<S>)` にし、中で `Arc<dyn SchedulerTick>` に変える。引数を `Arc<dyn SchedulerTick>` にすると、`Arc::clone(&x)` の呼び方で `T = dyn SchedulerTick` と推論されて型が合わない。呼び出し元7か所（`ask_future.rs:306`、`revolver_scheduler_driver_test.rs:34`、`:63`、`tests/scheduler_spec.rs:513`、`:1414`、`:1608`、`:1636`、確認済）のうち、6か所がこの形である。ジェネリックにすれば、どれも書き換えずに通る（S6b。S3 から移した） |
| I5 | 系の scheduler の刻み | 今は test-support の `advance_scheduler_tick` だけ | §8 |
| I6 | 終了 | `ActorSystem::terminate` | なし。待ちと上限は kernel へ（S7） |
| I7、I8、I9 | ask の期限と、DeathWatch の配達 | 今は adaptor の常駐スレッドと static な scheduler | 経路そのものを消す（S8、S9） |

### 2.8 D1 の比較（裁定を受けて）

**条件**：自前の `ShardBoundary`（`ChannelBoundary` を包まない）で std の系を組む既存の利用者が、新しい呼び出しを何も足さずに、今の std の3つの振る舞いを保つこと。3つとは、次のものである。

- (a) `with_permit` などが、系に catcher が無くても panic を捕まえる
- (b) `receive` から同じスレッドで系を呼び戻すと、permit を使い回す（#688）
- (c) `ask(...).await_result(...)`、`TerminationFuture::await_result`、`close` がブロックして待つ

| 案 | 中身 | 条件 | 依存の規則 | 確かさ | 手間と危険 |
|:---|:---|:---:|:---|:---|:---|
| H1 | プロセスに1つの登録口。バンドルの `ChannelBoundary::new()` と `install_std_host()` が登録する | **満たさない** | 守る | 系を作るときに写し取れば、順に左右されない | 自前の boundary の利用者は、1行足す必要がある |
| H1' | H1 の登録を、バンドルのあらゆる入口（std の adaptor の型を全部 newtype にする、`attach_wait_driver` など）に広げる | **満たさない**（std の adaptor の型を1つも使わない利用者が残る） | 守る | 同上 | newtype が増える |
| H2 | `ShardBoundary` の既定メソッド | **満たさない**（既定は `None`。試験の boundary 14個も転送しない） | 守る | — | 試験 14 ファイルを書き換える |
| H3 | `linkme` の slice に、adaptor-std が登録する | **満たさない見込み**（`library_extension.rs:191-195` のとおり、項目を1つも使わない crate はリンクで丸ごと落ちる。kernel の再公開だけを使う利用者では、adaptor-std が落ちうる） | 守る | リンカに左右される | 試作しないと分からない |
| **H4** | kernel が `extern "Rust"` の記号（たとえば `__fraktor_execution_host`）を参照する。最終のバイナリの中で、ちょうど1つの crate がそれを定める。`#[panic_handler]`、`#[global_allocator]`、`critical-section` の `set_impl!` と同じ形 | **満たす見込み（仮説）**。kernel が記号を参照するので、リンカが定義を引き込むはずである。そうなれば、boundary が何であっても std の host が入る。S2 と S6b の試作で確かめるまでは仮説として扱う | 守る。kernel は port の記号だけを知る。adaptor-std は記号を定めるだけで、kernel を知らない。どれを定めるかはバンドルの feature で決まる（組み立てのとき） | リンクのときに決まる。順に左右されない。ただし、定義が2つあっても、リンクの誤りになるとは限らない（下の「定義の重複の実測」、#999） | 下の表 |
| H5 | `ActorSystem` に host の型引数を付ける | 満たさない（公開 API が全面的に変わる） | 守る | — | 大きすぎる |
| H6 | kernel か port に `std` の feature を置く | 満たす | **破る**（no_std を厳密に守る、というオーナーの指定） | — | — |

**H4 で、誰が記号を定めるか**

| 組み立て | 定める crate | 中身 |
|:---|:---|:---|
| バンドル、feature `std`（既定）か `tokio` | adaptor-std（feature `execution-host`。バンドルの `std` が有効にする） | `StdExecutionHost` |
| バンドル、`--no-default-features` | バンドル | 既定の host（今の no_std のスタブと同じ動き）。`tools/no-std-reentry-verify` も、これで今のまま通る見込み |
| kernel の単体試験 | kernel（`#[cfg(test)]`） | 試験用の host（std の代役） |
| kernel の doctest | doctest の中の隠した1行（kernel の試験用の定義を呼ぶ、`#[doc(hidden)]` のマクロ） | 系を作る doctest は1つだけ（`library_extension.rs:172`、確認済）。ほかの4つは系を作らない |

**H4 の手間と危険**

- `unsafe` の extern の呼び出しが1か所要る。理由は doc に書く。
- 記号が無いとリンクの誤りになる。誤りの文で記号の名前が分かるようにし、doc に、その名前からどの feature を見ればよいかを書く。2つが定める場合は、リンクの誤りにならないことがある（下の「定義の重複の実測」）。
- **no_std で独自の host を入れる口（`custom-execution-host`）は、#931 の必須から外す**（承認条件5）。既存の互換を保つのには要らない。そのうえ、新しい公開の口になり、`std` との feature の統合で記号が衝突しうる。#953（architecture、question）で別に判断する。
- kernel の crate を直接使う新しい利用者（今はいない）は、自分で記号を定める必要がある。新しい API なので、互換の差ではない。
**定義の重複の実測**（#999、設計裁定）

同名の定義が別の rlib にある場合、アーカイブの取り出し方によっては片方が取り込まれず、誤った host でもリンクが成功し得る。H4 は、サポートする Fraktor の依存構成で、定義元をバンドルに一元化し、cfg で定義が1つになることを保証する設計を試す。

- 実測は `tools/execution-host-link-check/`（#946 の確かめの2段目）。run [47294682719](https://github.com/fraktor-io/fraktor-rs/actions/runs/47294682719) と [47296129449](https://github.com/fraktor-io/fraktor-rs/actions/runs/47296129449)。表の全体は、その README と #999 にある。

| 定義する crate が2つの構成 | ubuntu debug | ubuntu release | macOS debug | macOS release |
|:--|:--|:--|:--|:--|
| バンドルの noop と adaptor-std の std | duplicate symbol で落ちる | **noop で動く** | **noop で動く** | **noop で動く** |
| 利用側の自前の host と adaptor-std の std | duplicate symbol で落ちる | **利用側の host で動く** | **利用側の host で動く** | **利用側の host で動く** |

- 理由：rlib はアーカイブで、リンカは未解決の記号を埋めるためにしか中身を取り込まない。2つめの定義の入った目的のファイルが、ほかの記号のために取り込まれない限り、重複は数えられない。
- 試作（`single-definer/`）：記号を定めるのはバンドルだけで、`std` では adaptor-std の `StdExecutionHost`、no_std では noop を、cfg で排他に定める。バンドルには `links = "fraktor_actor_execution_host"`（空の `build.rs` つき）を付ける。両 OS・両 profile で、std、std+tokio、no_std、直接の依存、ライブラリを通した依存、feature の統合（自分は no_std を、依存が std を求める）のどれでも、正しい host がちょうど1つ選ばれた（`nm` の定義の数と、host の振る舞いの両方）。thumbv7em の最終のバイナリのリンクも通った。欠落と版の不一致の診断は、元の構成（`scenarios()`）で確かめたもので、試作の構成には、その行を置いていない。版の違うバンドルが2つ並ぶと、Cargo が解決の時点で `links` の値を名指しして拒否した。
- `links` が検査するのは、解決グラフの上で同じ `links` の値を持つパッケージどうしの競合だけである。同じパッケージの中の二重定義と、利用側の独自の記号は検査しない。`links` を採ると、build script が要り、版や取得元の違うバンドルを同じ依存グラフに置けなくなる。
- 利用側の独自の host（#953）は #931 のサポートの外である。試作でも、利用側の同名の定義は Linux の release と macOS で黙って勝つ。これは制約として残す。**#953 で独自の host の口を公開するときは、重複がビルドの誤りになる診断を、公開の条件にする。**
- **裁定（設計レビュー、2026-12-04）**：試作の形（定義をバンドルの1か所に寄せ、cfg で排他にし、`links` を付ける）で、H4 を S6b の本番の実装に採用する。本番の実装は S6b の2つ目の PR（`Closes #946`）で組む。#999 は開いたままにし、本番の側の処置の結果は、S6b が採用されたあとに記録する。

**本番の形（S6b の2つ目、#946）**

- 記号を定めるのは、バンドル `fraktor-actor` の `lib.rs` だけである。`#[cfg(feature = "std")]` では `define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost)`、`#[cfg(not(feature = "std"))]` ではバンドルの中の noop の host を定める。2つは feature の cfg で排他で、試験のビルドかどうか（`cfg(test)`）では切り替えない（#990。製品のコードに試験専用の切り替えを置かない、オーナーの裁定）。
- std の host の型 `StdExecutionHost` は adaptor-std に置き、公開する。adaptor-std は記号を定めない。バンドルは `#[cfg(feature = "std")] extern crate fraktor_actor_adaptor_std as _;` も置く。
- kernel の単体試験は、もう試験用の host を自分で定めない（`kernel/tests/std_execution_host.rs` を消した）。std の組み立ての試験は、バンドルが定める本物の std の host で流れる。std を付けない組み立ての試験は、noop の host で組まれる。
- バンドルの `Cargo.toml` に `links = "fraktor_actor_execution_host"` を置く。`links` に要る build script は、既にある `build.rs`（`library_extension!` の組み込み向けのリンカのスクリプト `fraktor-ext.x` を書く。#852）が兼ねる。

**制約**

- 同じ `links` の値を宣言する複数の版や取得元のバンドルを、同じ依存グラフで使うことはできない。Cargo が解決の時点で `links` の値を名指しして拒否する。今のサポートの範囲（workspace の中の path 依存、`tools/` の独自の workspace）には、この併用は無い。
- `links` は、利用者が自分の crate で同じ記号を定めることを防がない（#953）。利用側の独自の host は #931 のサポートの外で、#953 の裁定に残す。
- 記号を定める crate が `links` を持つことは、`scripts/check_execution_host_definers.py`（CI の `check` のジョブ）で守る（#999）。ルートの workspace と `crates/`、`tools/` の直下のパッケージについて、ディレクトリの下の `.rs` を全部読む（module の解決はしない）。試験のコードの外で記号を定めるのに `links` が無ければ落ちる。試験のコード（`tests/`、`benches/`、`examples/` の下か、同じファイルの中の `cfg(test)` の下）だけが定める場合は、その crate と依存に `links` を持つもの、または記号を定めるものがあれば落ちる。
- 仕組みとして残る限界：リンカは、取り込まないアーカイブの目的のファイルの定義を重複として数えない（#999 の記録の行 `duplicate: bundle and adaptor-std` は、今も Linux の release と macOS で黙って noop を選ぶ）。`define_execution_host!` の印が比べるのは host と期限の時計の提供元だけで、host だけのマクロどうしの重複は見えない。上の検査も、1つの crate の中の排他でない cfg の二重定義と、別の crate のマクロが包んだ呼び出しは見ない。

**バンドルが provider を明示的にリンクの対象に含める**（オーナーの補足）

- バンドルの `lib.rs` に、`#[cfg(feature = "std")] extern crate fraktor_actor_adaptor_std as _;` を置く。Rust の underscore import（[Reference の extern crate の節](https://doc.rust-lang.org/reference/items/extern-crates.html#underscore-imports)）で、名前を持ち込まずに、リンクだけの依存として adaptor-std を含める明示の手段である。
- kernel の記号の参照は、リンカがその定義を探す理由になる。`extern crate … as _` は、定義を持つ crate がリンクの対象にあることを、組み立ての側で明示する。この2つがそろって初めて、「adaptor を直接参照しない利用側の最終のバイナリでも記号が解決する」が成り立つ、という仮説である。
- **H4 を本番に当てるかどうかは、この条件を満たすリンクの実測を見て決める。** 測るのは、S6b の最小の構成の利用側の crate（バンドルの再公開した構築子だけを使い、adaptor-std を1つも名指ししない）の最終のバイナリで、記号が解決するかどうかである。対照として、バンドルから `extern crate … as _` を外した構成も測り、結果を並べて記録する。
- 実測は、macOS と Linux、debug と release、std だけと std と tokio の併用で行う。no_std の組み合わせでは、バンドルが自分で既定の記号を定めるので、この手段は要らない。

**記号の名前と署名を、port の版に結びつける**（承認条件4）

> #3295 で改めた。記号の名前は port の版ではなく、版に従わない ABI の番号（今は `abi_v3`）を持つ。番号は ABI が変わるたびに1つ上がり、同じ番号を二度使わない。crate の版は戻ることがあり、昔の ABI の名前がまた現れるからである。違う ABI の port が混ざると「記号が無い」で落ちることは変わらない。以下は当時の記録である。

- 記号の宣言と定義は、どちらも port の crate のマクロが生む。kernel は宣言のマクロを、adaptor-std とバンドルは定義のマクロを使う。名前と署名（`fn() -> &'static dyn ExecutionHost`）は、いつも同じ port の版から来る。
- 記号の名前に port の版を入れる（たとえば `__fraktor_execution_host_v0_0_0`）。依存の中に port の版が2つ混ざると、名前が合わずに「記号が無い」というリンクの誤りになる。違う署名の定義を、黙って呼んでしまうことは無い。
- `#[export_name]` の値をマクロで組めるかどうかは、試作で確かめる。組めなければ、版を書き込んだ定数の文字列を、port の crate の build で作る。

**確かめは2段で行う**（承認条件2、3）

| 段 | 構成 | 確かめること |
|:---|:---|:---|
| **S2** | 同じ crate の中（`fraktor-actor` の std のモジュールが std の記号を、crate の根が no_std の既定の記号を定める） | 利用側の crate（`tools/no-test-support-verify`）で、正しい host がちょうど1つ選ばれることを確かめる。std では、host が panic を捕まえ、スレッドごとに違う名前を返すこと。自前の boundary だけの系（例 1）と、作る順を逆にした系（例 2）で、`receive` からの呼び戻しが今と同じく通ること。no_std では、host が捕まえず名前を返さないこと、名前の無い呼び戻しが今と同じく断られること。待ち（c）は S7 で host に足すので、そこで確かめる。記号の欠落・重複・版の不一致の診断と、thumbv7em の最終のバイナリのリンクは、分割の後と同じ向きの最小の構成で S6b に確かめる |
| **S6b** | 分割の後と同じ依存の向きを持つ最小の構成。`tools/execution-host-link-check/`（独自の workspace）に、port、kernel（記号を参照する）、adaptor-std（記号を定める）、バンドル（kernel を再公開し、feature で adaptor-std を入れる）、利用側の5つの小さな crate を置く | (1) 利用側が既存の公開の構築子だけを使っても、外側のバンドルが `extern crate fraktor_actor_adaptor_std as _;` で adaptor-std の定義をリンクの対象に入れ、記号が解決すること（上の実測。外した構成を対照にする）。(2) 正しい host がちょうど1つだけ選ばれること。加えて、下の「対象」の全部 |

**対象**

- std の boundary の2つの例（例 1：自前の boundary だけ。例 2：作る順を逆にする。下の受け入れ条件）について、(a) panic の捕捉、(b) 再入、(c) 待ちが今と同じであること。
- 3つの組み合わせ：既定の no_std（バンドルの `--no-default-features`）、std だけ（既定）、std と tokio の併用（`--features tokio`。S11 までは tokio の分は空の feature として確かめる）。どの組み合わせでも、選ばれた host がちょうど1つで、期待どおりのものであること。
- no_std は、`cargo check` だけでなく、最終のバイナリのリンクまで確かめる。thumbv7em-none-eabihf 向けに `#![no_std]`、`#![no_main]` の小さなバイナリ（panic handler、global allocator、critical-section の実装を持つもの）を作り、リンクが通ることを見る。
- 診断：記号が欠けた構成と、記号が重複した構成を、わざと作る。欠けた構成は、リンクで落ちること、誤りの文に記号の名前が出ることを、スクリプトで確かめる（落ちることを期待する検査）。port の版が違う構成でも、黙って通らず「記号が無い」で落ちることを確かめる。重複した構成は、リンクで落ちるとは限らないので、結果を記録だけする（上の「定義の重複の実測」、#999）。
- macOS と Linux の CI で、`cargo test` の結合試験、doctest、`tools/no-std-reentry-verify` の host の試験が、どれもリンクできること。

**受け入れ条件**（レビュー指摘1）。S2 の PR は、§9.6 の利用側の crate に次の2つの例を置き、std の組み立てで (a)(b)(c) の3つが今と同じであることを CI で確かめる。どちらも、既存の公開の構築子（`ActorSystem::new` など）を呼ぶだけで、追加の登録は呼ばない。

- 例 1：`ChannelBoundary` を一度も作らず、自前の boundary だけで系を作る。
- 例 2：自前の boundary で系を作ったあとで、標準の `ChannelBoundary` を作り、2つめの系を作る。作る順を逆にした例である。どちらの系でも、(a)(b)(c) が今と同じであること。

H4 なら、std の host はリンクのときに決まる。だから、std の公開の入口（`ActorSystem::new(name, boundary)` などの今の構築子）は、boundary が何であっても、作る順がどうであっても、std の host で系を組む。H1 では例 1 が落ちる。

**推奨は H4 である。** 既存の呼び出し元を変えずに std の動作を保てるのは、依存の規則を守る案の中では H4 だけである。Jev の参考値も H4 で、確率 1.00、確信度 1.00。「H4 は、自前の boundary の利用者の今の振る舞いを、書き換え無しで保つか」という問いには 0.90 と返した。H4 が試作で通らなかったときは、H1 へ切り替える前に、互換の差（自前の boundary の利用者の振る舞いが変わること）と選択肢を上げ、判断を待つ（承認条件6）。

**別の発見（S10 に入れる）**：kernel の doctest は、どれも `fraktor_actor::…` のパスを使っている。コンパイルして走るものが5つ、`compile_fail` が4つある（確認済）。kernel の crate からは `fraktor_actor` が見えないので、S10 で `fraktor_actor_kernel::kernel::…` に書き直す。`compile_fail` の4つは、そのままでも「crate が見つからない」で落ちるので、黙って意味を失う。§9.7 の照合では見つからないので、S10 で1つずつ、落ちる理由（`E0277` など）を確かめる。

---

## 3. 既知の違反ごとの直し方

### 3.1 区分 A：kernel から adaptor の具体への呼び出し

`fa322b3bc` で数え直した（確認済、Python で `src/kernel` の試験でないファイルを走査）。結果は、コードが 3 ファイル 17 行、doc のリンクが 1 行である。

| # | 場所 | 今 | 直した後 |
|:---|:---|:---|:---|
| A1、A3、A4 | executor_value.rs:7337、7364、7371 | `crate::adaptor::ignore_unwind` | kernel の私的な `ignore_unwind`（`host.catch` の上） |
| A2 | executor_value.rs:7363 | `crate::adaptor::catch_unwind` | kernel の `catch_unwind<R>`（`host.catch` に `Option<R>` で結果を受ける） |
| A7 | executor_value.rs:8654 | `crate::adaptor::settle_unwind` | kernel の `settle_unwind`（`host.catch` ＋ `host.resume`） |
| A9 | executor_value.rs:8682 | `crate::adaptor::catch_unwind` | kernel の `catch_unwind<R>`。catcher が無い系でも捕まえる動きはそのまま |
| A10、A14、A15 | executor_value.rs:8689、8725、8730 | `crate::adaptor::resume_panic` | `host.resume` |
| A11-A13 | executor_value.rs:8722-8724 | `crate::adaptor::ignore_unwind` | kernel の `ignore_unwind` |
| A17 | actor_system_value.rs:983 | `crate::adaptor::settle_unwind` | kernel の `settle_unwind` |
| A5、A6 | executor_value.rs:8635、8645 | `crate::adaptor::holds_permit(gate) \|\| gate.is_held_by(declared)` | `gate.is_held_by(declared)` だけ（`declared` は §2.3） |
| A8 | executor_value.rs:8679 | `crate::adaptor::HeldPermit::register` | 消す。`record_holder(declared)`（`:8681`）が同じ仕事をする。生きている間も同じである（確認済）。`held` は `:8679`、`holder` は `:8681` で作られる。どちらも `:8693-8694` で drop される。これは permit を返す `:8712` より前で、終了の callback（`:8715` 以降）よりも前である。巻き戻るときは、作った順の逆に drop される。std では今まで `declared` が `None` だったので、`holder` は記録されていなかった。これからは、スレッドの名前で記録される |
| A16 | gated_executor.rs:93 | `crate::adaptor::declared_context` | `host.context_id().or_else(\|\| boundary.reentry_context_id())` |
| （新） | io/dns/id_generator_policy.rs:43 | doc のリンク `crate::adaptor::RandomIdGenerator::new` | 型の名前だけを書く文に直す（kernel から adaptor へのリンクは置けない） |

`lib.rs:18-76` のスタブ `mod adaptor`、`adaptor/held_permits.rs`、`adaptor/resume_panic.rs` は丸ごと消え、`unwind_catcher.rs` の `pub(crate)` の3関数も消える（S2）。`execution_permit_mbt_test.rs:43` の `holds_permit` は、`gate.is_held_by` を見る形に直す。

### 3.2 区分 C：adaptor による kernel の駆動

| # | 今 | 直した後 | 段 |
|:---|:---|:---|:---|
| C1、C2 `ask_driver` | thread-local の登録簿に `run_one` を積み、1ms の sleep で回す | **kernel の待ちのループ** `WeakActorSystem::drive_until(deadline, completed)`（kernel の私的な口）。中身は「`run_one` が仕事をしたら続ける。仕事が無ければ、boundary の `wake_signal` があればそれで、無ければ host の待ちの信号で、`min(残り, 1ms)` だけ待つ」。残りは `host.wait_time()` で測る。boundary の `monotonic_time` は読まないので、`ClocklessBoundary` の系でも動く。「このスレッドの待ちが系を回してよい」という印は、kernel の系の状態に、`host.context_id()` の集合として持つ。**S7 の実装**：系ごとの `WaitDrivers`（文脈の集合と、系の弱い handle）を、系の `TerminationFuture` が持ち、系の dispatcher（`ManualExecutor`）と boundary の gate（`BoundaryGate`）にも同じものを渡す。ask の待ちは、宛先の handle から、mailbox、dead letters、gate を通ってそれに届く。届かないのは、自分の boundary を持つ handle（function reference、一時的な返事先、no-op）と、何にも解決しなかった `ActorSelection` の空の handle だけである。前の3つは今も駆動されない（登録簿の鍵にならない）。最後の1つは今は駆動されたが、返事が来ないので、待ちの結果は変わらない。プロセスに1つの表は置かない。`attach_wait_driver(&system)` は同じパスに残し、中身は kernel の `ActorSystem::attach_wait_driver(&self)`（新しい公開の口）を呼ぶだけにする | S7 |
| C3 `AskFuture::try_await_result` | adaptor が待ち、駆動する | kernel の `AskFuture`（S9）が、上の待ちのループで待つ | S9 |
| C4 `TerminationFuture::try_await_result` | adaptor の `Instant` と `Condvar` と `drive_until` | kernel の固有メソッドにする。`Future::poll` に渡す `Waker` は、`host.new_wait_signal()` の信号から kernel が組む | S7 |
| C5 `ActorSystem::close` | adaptor が 60 秒の定数で待つ | kernel の固有メソッド。上限は kernel が setup の `CoordinatedShutdownSettings` から読む（#920 で足した型）。待つ間は上の待ちのループで系を回す。**判断（上限、終わったか、回すか、待つか）はすべて kernel、待つ手段と時刻は port** | S7 |
| C6、C7 `RevolverSchedulerDriver` | `pub(crate)` の `next_tick` を回す。スレッドと停止も持つ | 入力の port `SchedulerTick` だけを使う入力の adaptor にする。スレッドの寿命と眠り方は adaptor に残してよい（入力の adaptor の仕事）。刻みの中の遷移は kernel | S6b（S3 から移した） |
| C8 ask の static な scheduler | プロセス static の scheduler と driver | 系の scheduler を使う（§8 で系の scheduler が進むようにしたあと） | S8 |
| C9 ask の常駐スレッド2本 | 期限切れの ask の watcher に、adaptor のスレッドが終了を配る | 期限の task は系の scheduler に積み、配達は系の駆動の中で kernel が行う | S8 |
| **C12** #920 の `close()` | #920 がマージされると、adaptor の `ask_driver::drive_with(limit, run_one, …)`（`drive_until` から切り出したもの）で `close()` が系を回す。上限は `CoordinatedShutdownSettings` から読む（確認済、PR #920 の本文と変更ファイルの一覧） | C5 と同じ形にする。上限は kernel が setup から読む。`drive_with` は消し、kernel の待ちのループに置き換える（§3.3） | S7 |
| C10、C11 ask の protocol | adaptor が `pub(crate)` の口を使って一時的な返事先を組み、kernel の型に固有メソッドを足す | `start_ask_with`、`replier`、`AskSlot`、`AskFuture`、`ResolveOneFuture`、`StatusAskFuture`、`StatusReply`、`StatusReplyAck`、`ErrorMessage`、`AskError`、`StatusAskError`、`ActorNotFound` を kernel に移す。`AskFuture` は `core::future::Future` を実装し、ブロックする `await_result` と `try_await_result` は C3 の形にする。`pub(crate)` の口は kernel の中に閉じたまま使える | S9 |

`SenderThreadTrampoline`（区分 D）は直さない（棚卸し §3）。adaptor-std へ動かすだけにする。

### 3.3 #849（PR #920）の `close()` の直し（C12）

PR #920 は、オーナーの指示で今の形のままマージされる。その形は、adaptor の `drive_with(limit, run_one, …)` で `close()` が系を回す、というものである（確認済、PR 本文）。マージされると、区分 C が1行増える（C12）。段 S7 で、次の形に直す。S7 は、#920 を書いた担当（ctx_cb5e57be898c）に渡す案とする（当初の指示）。

- `CoordinatedShutdownSettings` は、#920 で置かれた kernel の `actor_system::coordinated_shutdown` のまま使う。no_std で成り立つ型である。
- `ActorSystem::close(&mut self) -> Result<(), TerminationWaitError>` は kernel の固有メソッドにする。
  - 上限は setup から読む（無ければ 60 秒）。
  - 期限は `host.wait_time()` で測る。
  - 待つ間は kernel の待ちのループで `run_one` を回す。
  - `TerminationWaitError` も kernel に移す。今のパス `fraktor_actor::adaptor::TerminationWaitError` は、バンドルの `pub use` で保つ。
- #920 の Quint の spec `actor_system_close.qnt` は、待ちのループ（終わったか、上限か、1歩回すか、1 tick 眠るか）を表している。どの crate が持つかには触れていないので、そのまま使える。
- 再生の試験 `tests/actor_system_close_replay_test.rs` はバンドルの試験に残る。この試験の4本は、S7 で直す前も後も通らなければならない。負の対照の2つ（`does_not_drive`、`never_times_out`）も、直した後の実装を退けるはずである（未確認。S7 の CI で確かめる）。
- **no_std には `close` を公開しない**（レビュー指摘2）。#730 で決めた提供範囲のとおり、no_std の `close` は環境の違いとして提供しないままにする。kernel の中での出し分けは §3.4 による。

### 3.4 kernel に移した std だけの公開 API の出し分け

kernel に移す固有メソッドと型は、今は std の組み立てでだけ公開されている。対象は `ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one`、`TerminationFuture::await_result`、`try_await_result`、`ActorSystem::close` と、`AskFuture` などの型である。今回は互換を保つための分割なので、この公開範囲を変えない（レビュー指摘2、#730）。

- **S7 で採った形（案 α、オーナーの承認）**：上のメソッドと型は、cfg `fraktor_blocking_api` のときだけ組まれる。その cfg は、バンドルの `build.rs` が、`std` の feature のとき（`CARGO_FEATURE_STD`）だけ出す（`cargo::rustc-check-cfg` で宣言もする）。利用者が選べる feature ではないので、`--no-default-features` のバンドルで待ちを選ぶ構成は存在しない。今と同じである。
- 待ちのコードは std を使わない。待つ手段と時刻は `ExecutionHost` の port から借りる。CI の thumbv7em の検査は、`RUSTFLAGS="--cfg fraktor_blocking_api"` を付けた `--no-default-features` の組み立ても流し、std を使っていないことを確かめる（内部の確かめで、利用者の構成ではない。target の場所は分ける）。
- 初めの案は、利用者が選べる feature `blocking-api` だった。kernel がバンドルの中にある S7〜S9 の間は、その feature を `--no-default-features` の利用者が選べ、no_std で `close` が公開されてしまう（#730 に反する）ので、採らなかった。
- S10 で kernel が別の crate になったら、kernel の crate の feature `blocking-api` にし、バンドルの `std` がそれを有効にする（バンドルには `blocking-api` の feature を置かない）。
- `TerminationWaitError` は kernel に置き、バンドルの `src/adaptor.rs` だけが、同じ型を今までのパス `fraktor_actor::adaptor::TerminationWaitError` へ再公開する（module-wiring の例外1件。オーナーの承認、オーナー承認。終了の判断とその誤りの型を kernel が持ち、外側のバンドルだけが std 向けの公開面へ渡すので、adaptor から kernel への依存は増えず、no_std には公開しない。この例外は #1045 で外すことを追う。

---

## 4. バンドル crate `fraktor-actor`

### 4.1 パスの互換

| 今のパス | 分けた後 |
|:---|:---|
| `fraktor_actor::kernel::…`（全部） | `pub use fraktor_actor_kernel::kernel;`。kernel の crate は、根に `pub mod kernel;` を持つ形で切り出す（要判断 D5）。kernel の中の `crate::kernel::…` は、1行も書き換えずに解決する |
| `fraktor_actor::adaptor::{ChannelBoundary}` | バンドルの newtype（§2.5） |
| `fraktor_actor::adaptor::{CondvarSignal, SystemClock, StdLockFactory, UnwindCatcher, RandomIdGenerator, SenderThreadTrampoline, SystemHostDnsConfiguration, RevolverSchedulerDriver, UnsupportedHostDnsPlatformError, UnsupportedIdGeneratorPolicyError}` | `pub use fraktor_actor_adaptor_std::…` |
| `fraktor_actor::adaptor::{AskFuture, AskError, ResolveOneFuture, StatusAskFuture, StatusAskError, StatusReply, StatusReplyAck, ErrorMessage, ActorNotFound, TerminationWaitError}` | kernel へ移した型を、ここでも `pub use` する（kernel の中の新しい置き場所は S7、S9 で決める） |
| `fraktor_actor::adaptor::attach_wait_driver` | バンドルの関数。kernel の `ActorSystem::attach_wait_driver` を呼ぶだけ |
| `fraktor_actor::library_extension!`、`fraktor_actor::linkme` | `library_extension!` は kernel の crate で `#[macro_export]` し、展開の先を `$crate::kernel::extension::LIBRARY_EXTENSIONS` と `$crate::linkme` にする。kernel も `linkme` を `#[doc(hidden)] pub use` する。バンドルはマクロと `linkme` を `pub use` し直す |
| `ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one`、`TerminationFuture::await_result`、`try_await_result`、`ActorSystem::close` | kernel の固有メソッド（S7、S9）。E0116 は起きない |

### 4.2 feature

```toml
[features]
default = ["std"]
std = ["dep:fraktor-actor-adaptor-std", "fraktor-actor-adaptor-std/execution-host", "fraktor-actor-kernel/blocking-api", "critical-section/std"]
tokio = ["std", "dep:fraktor-actor-adaptor-tokio"]
test-support = ["fraktor-actor-kernel/test-support"]
```

- `std` と `tokio` を同時に有効にしても組み立てられる。`tokio` は `pub mod tokio` を足すだけで、`adaptor` の中身は変えない。
- 2026-12-05 の決まりで置き換わった：バンドルの `pub mod tokio`（feature `tokio`）は作らない。S8〜S12 では新しい利用者向けの再公開を足さない（再公開は利用者向けの機能で、後でオーナーが決める）。利用者は `fraktor_actor_adaptor_tokio` を直に使う（`docs/design/issue-952-s12-prep.md` の 5）。
- どの実装を使うかは、系を組むときに選ぶ。boundary に `fraktor_actor::adaptor::ChannelBoundary` を渡すか、`fraktor_actor::tokio::TokioBoundary`（バンドルの newtype）を渡すかで決まる。
- H1 を採る場合は、`fraktor_actor::tokio::TokioBoundary` の newtype も `new()` で std の host を登録する。tokio の boundary だけで組んだ系でも、host が既定のまま残らないようにするためである。H4 では、`tokio` は `std` を含むので、std の host の記号が必ず入る。
- `ExecutionHost` は、どちらでも std のものを使う。tokio の task も、kernel を呼ぶ間はスレッドを移らない（kernel の呼び出しは同期で、`.await` をまたがない）。だからスレッドの名前で文脈を分けてよい。
- `--no-default-features` のバンドルは、`kernel` と `library_extension!` と `linkme` だけを出す。これは今の no_std の形と同じである（オーナー指示。§9）。

### 4.3 保てないもの

| 対象 | 理由 | 扱い |
|:---|:---|:---|
| std の系を、`ChannelBoundary` を一度も作らずに組む利用者（**H1 を採る場合だけ**。H4 なら保てる） | H1 の登録の口に届かない。panic の捕捉、permit の再入の判定、ブロックする待ちが既定（no_std の動き）になる | `install_std_host()` を1回呼ぶ。今のリポジトリに該当者はいない（確認済）。**公開の振る舞いの変更として先に上げる** |
| 本番の std で系の scheduler が進むようになる | 今は誰も刻みを入れていない疑いがある（§8） | 不具合の修正。**振る舞いの変更として先に上げる** |
| `ActorSystem::shard_key`（pub） | 使うのは `ask_driver.rs:56` と、試験1本（`tests/boundary_close_failure_test.rs:550`、`:554`）だけ（棚卸し §5。未確認） | #931 では**消さない**。S7 のあとは使い手が試験だけになる。消すかどうかは別の issue にする |

---

## 5. 要判断の一覧と推奨

### 5.1 判断

| # | 判断 | 推奨 | 根拠 |
|:---|:---|:---|:---|
| **D0** | **順番**：(A) 棚卸し §11 の順（分割を先にし、ask の一族をバンドルへ移し、拡張 trait と `#[doc(hidden)]` の口で仮に通す）か、(B) この設計の順（port と adaptor-std を先に分け、ask と待ちを kernel に入れてから kernel を分ける） | **(B)** | (A) では、`.ask(` などの 41 ファイル、`.await_result(` などの 40 ファイル、`.close()` の 28 ファイル（testkit を含む、確認済）に `use` を足し、U4〜U6 のあとで戻すことになる。公開 API が2回変わる。(B) なら一度も変わらない。「adaptor が kernel を知らない」も、(B) の S6b でコンパイラが守るようになる |
| D1 | `ExecutionHost` の入れ方 | **保留**（裁定）。比較し直した結果の推奨は **H4**（§2.8） | §2.3、§2.8 |
| D2 | P2（permit の port）。#688 を保つか | **保つ**。`ExecutionHost::context_id` を先に読み、無いときだけ boundary の `reentry_context_id` を読む（棚卸しの P2-a、P2-b のどちらでもない第3の形） | std では boundary の値を読まないので、#688 の D5 の早い拒否はそのまま。新しい記録の仕組みは要らず、今の `holder` を使い回せる。thread-local の記録は消える |
| D3 | 暫定の置き場所（ask の一族、`ChannelBoundary`、`SystemHostDnsConfiguration` を fraktor-actor に置くか） | **暫定の置き場所は要らない** | ask の一族は、kernel が `fraktor-actor` の中にある間、`fraktor-actor` の std のモジュールに残る。これは今の置き場所のままで、新しい暫定ではない。そのあと kernel へ移る（S9）。`ChannelBoundary` は §2.5 の newtype、`SystemHostDnsConfiguration` は §2.6 の D4-a で、最初から adaptor-std に置ける |
| D3' | `#[doc(hidden)]` の暫定の口 | **作らない** | D0 (B) では、`pub(crate)` の口を使うコードは、いつも kernel と同じ crate の中にある |
| D4 | `HostDnsConfiguration` の形 | **D4-a**（解析を port の契約の型に寄せる。公開 API は変わらない） | §2.6 |
| D5 | kernel の crate の根を `pub mod kernel` にするか、平らにするか | **`pub mod kernel` のまま切り出す**。平らにするのは #931 の後の別の issue にする | 平らにすると、kernel の中の `crate::kernel::` を全部書き換えることになり、S10 の差分が大きくなる。バンドルの `fraktor_actor::kernel::…` は、どちらでも保てる |
| D6 | `ShardBoundary` の型引数 | **付けない**（§2.5） | 利用者の `impl ShardBoundary` は 24 か所あり、そのうち kernel の外は 14 か所。どれも変わらない |
| D7 | 系の scheduler をどう進めるか（§8） | **kernel の駆動の中で進める**。`run_one` と待ちのループが、系の時計で期限の来た scheduler の task を撃つ。待ちの上限も、executor のタイマーと同じく scheduler の次の期限で縮める。`RevolverSchedulerDriver` は、利用者が自分で作った scheduler の入力の adaptor として残す | 実行の進行と期限の判断は kernel、という原則に合う。std の専用スレッドを増やさない。ask の期限（S8）も同じ経路に乗る |
| D8 | tokio の系を誰が駆動するか（§7） | **S11 では同期の port だけを実装する。async の駆動（kernel の駆動の `Future` と、spawn の port）は S12 として別に判断する** | 今の port の契約はブロックする形である。async の駆動を入れるには port を足す必要があり、それは S11 の範囲を超える |
| D9 | 段ごとに #931 の子 issue を作るか | **作る**（§6 の各段を1つの子 issue に） | #931 本文の「進め方 2」 |

**Jev の参考値**（jev-latest、2026-12-04。判断の要約だけを渡したもの。根拠にはしない）

| 判断 | Jev が選んだもの | 確率 | 確信度 |
|:---|:---|:---|:---:|
| D0 | (B) | A 0.10、B 0.90 | 0.80 |
| D1（初版の問い） | H1 | H1 0.99、H3 0.01、H2・H4 0.00 | 0.99 |
| D1（裁定の後、互換を条件にして問い直した。§2.8） | H4 | H4 1.00、ほかは 0.00 | 1.00 |
| D2 | 第3の形（host の文脈の名前を先に読む） | 1.00 | 1.00 |
| D7 | kernel の駆動の中で進める | 0.93（専用スレッド 0.07） | 0.86 |

「H1 の、構築子の副作用に頼る形は、採用を止めるほどの危険か」という問いには、0.29 と返した。この危険には、§2.3 の「結果が順に左右されないようにする決まり」で手当てしてある。

**範囲の外に出すものの issue**：`ActorSystem::shard_key` を消すこと（§4.3）と、kernel の crate の根を平らにすること（D5）。この2つは、設計が承認されたら issue にする（オーナーの「積み残しは issue に」）。

### 5.2 オーナーに先に上げる公開の振る舞いの変更

1. **D1 で H1 を採る場合だけ**：std の系を `ChannelBoundary` を作らずに組む利用者は、`install_std_host()` を呼ぶ必要がある。H4 を採れば、この変更は無くなる（§2.8）。
2. **本番の std で、系の scheduler に積んだ仕事が撃たれるようになる**（D7。今撃たれていないなら不具合の修正。§8）。

### 5.3 公開 API の追加（壊さない）

| 段 | 追加 |
|:---|:---|
| S1 | crate `fraktor-actor-port` と、その中の型のパス（今のパスでも `pub use` で同じ型が見える） |
| S2 | `ExecutionHost`、`PanicPayload`、`StdExecutionHost`。H4 なら、公開の追加は無い（記号の宣言と定義のマクロは `#[doc(hidden)]`）。H1 なら、`kernel::host::install` と `fraktor_actor::adaptor::install_std_host` |
| S3 | なし（系の scheduler が本番の std でも進むようになる振る舞いの変更だけ。§5.2-2） |
| S6b | `SchedulerTick`、`TickOutcome` の公開（S3 から移した）。`RevolverSchedulerDriver::start` がジェネリックになる（今の呼び方のまま通る） |
| S4 | port の `ResolvConf`、`ResolvConfParser`、番地の解析の関数（kernel の今のパスでも見える） |
| S6b | crate `fraktor-actor-adaptor-std`、`Transport<E>`、`ChannelBoundary<E>`（adaptor-std の側） |
| S6c | なし。`fraktor-actor-port` と `fraktor-actor-adaptor-std` の、型が2つ以上のまとまりの型が `<crate>::<まとまり>::<型>` に移る（どちらも `publish = false` で、#931 で作った crate。`fraktor_actor::…` のパスは変わらない） |
| S7 | `ActorSystem::attach_wait_driver`（kernel の固有メソッド）。kernel の feature `blocking-api`（§3.4。公開範囲は今と同じ） |
| S10 | crate `fraktor-actor-kernel` |
| S11 | crate `fraktor-actor-adaptor-tokio`、`fraktor_actor::tokio::…` |

---

## 6. 段の分け方

1ブランチ＝1 PR で、どの段もビルドとすべての試験が CI で通る大きさにする。各 PR は `Refs #931` を書き、各段を #931 の子 issue にする（D9）。順は棚卸し §11.3 を元に、D0 (B) に並べ替えた。

| 段 | 大きさ | 中身 | 前提 | 公開 API |
|:---|:---:|:---|:---|:---|
| **S1** port crate | 3 | `crates/actor/port` を作る。`Clock`、`WakeSignal`、`LockFactory`・`RawLock`、`FailureCatcher`・`RunOutcome`、`DeadLetterTrampoline`・`DeadLetterJob`、`IdGenerator` と2つの列挙を移し、kernel の今のパスから `pub use` する。syn-check の module-wiring に、この6ファイル11件の葉だけを許す例外を置く（承認条件）。CI の thumbv7em に `-p fraktor-actor-port` を足す。`Arc`・`Weak` の別名は、S1 で移す port がどれも使わないので、port の trait が使う段（S6b の `Transport<E>`）で移す。§9.6 の利用側の crate には、既にある `tools/no-test-support-verify` を使う | 5本（#916、#920、#926、#929、#932）がマージされた後の main | 追加 |
| **S2** `ExecutionHost` | 3 | §2.3 と §3.1。A1-A17 と doc のリンクを直し、`lib.rs:18-76` のスタブ、`held_permits.rs`、`resume_panic.rs` を消す。D1 は H4（記号を版つきの名前で、port のマクロが定める）。この段の `ExecutionHost` は `catch`、`resume`、`context_id` の3つで、待ちの `wait_time` と `new_wait_signal` は使う段（S7）で足す。std の host は adaptor の `StdExecutionHost`、no_std の host は crate の根の `NoopExecutionHost` で、どちらも `pub(crate)`。確かめは §2.8 の S2 の行 | S1 | 追加（`ExecutionHost`、`PanicPayload`、`execution_host`） |
| **S3** 系の scheduler を進める（#938） | 3 | 先に §8 の RED を、test-support の無い利用側の crate で取る。次に、系の scheduler を kernel の駆動（`run_one` と `run_until_idle`）で進める（D7）。何も積まれていないときは時計を読まない。`SchedulerTick` と `TickOutcome` の port への移動と、`RevolverSchedulerDriver` の書き直しは、S6b に移した（設計裁定。module-wiring の例外を増やさないため）。S3 の PR は #938 を閉じ、#942 は S6b と一緒に閉じる | S1 | 振る舞いの変更（§5.2-2） |
| **S4** DNS の解析 | 2 | D4-a | S1 | 追加 |
| **S5** kernel の試験の代役 | 2 | kernel の単体試験 18 ファイルの `ChannelBoundary`、`UnwindCatcher`、`SenderThreadTrampoline` を、kernel の `#[cfg(test)]` の代役（`kernel::tests` の下、`extern crate std`）に置き換える。試験の host も登録する | S2 | なし |
| **S6a** adaptor の試験の振り分け | 3 | §9.1 の adaptor の単体試験の表のとおり、kernel の型を使う試験を、移り先（kernel、バンドル、偽の port で書いた adaptor の試験）へ同じ crate の中で先に書き直す。ただし `revolver_scheduler_driver_test.rs` は、型（`SchedulerTick`）と同じ S6b で差し替えるので、S6a ではそのまま残し、試験の件数が前と同じであることを確かめる（オーナー指示） | S1、S5 | なし |
| **S6b** adaptor-std を分ける（S3 から移した scheduler の port を含む） | 5 | `crates/actor/adaptor-std` を作り、§1.3 の port の実装を移す。`ChannelBoundary<E>` と `Transport<E>`、バンドルの側の newtype（§2.5）。ask の一族と `ask_driver`、`termination_wait_error` は `fraktor-actor` の std のモジュールに残す。S3 から移した scheduler の port：`SchedulerTick` と `TickOutcome` を port に置き、`RevolverSchedulerDriver` を `start<S: SchedulerTick>(Arc<S>)` で書き直し、`revolver_scheduler_driver_test.rs` を偽の `SchedulerTick` の試験に差し替える。test-support を付けたとき、今の `fraktor_actor::kernel::scheduler::TickOutcome` の道が、移した後の型と同じ型として利用側で組めることを確かめる。module-wiring の例外を増やさずに済むかを今の syn-check で確かめ、増やす必要が出たら #942 を閉じる前に知らせる。依存の向きの検査（§9.4）を CI に足す。H4 の確かめの2段目（§2.8。`tools/execution-host-link-check/`）を置く。この段の PR は #942 も閉じる | S2、S3（#938 の修正がマージ済みであること）、S4、S6a | 追加 |
| （S6b の PR の分け方） | — | 運用決定（オーナー「並行でできるのに順番にやらないで」）で、S6b は3つの PR に分ける。1：scheduler の port と、承認済みの `TickOutcome` の再公開1件（オーナー承認。一覧は7ファイル17件になる）。`Closes #942`。2：adaptor-std の crate を分ける。1 のマージの後。`Closes #946`。3：`tools/execution-host-link-check` での H4 のリンクの実測と診断。別の担当が 1・2 と並行に進める | — | — |
| **S6c** port と adaptor-std を責務ごとのまとまりに分ける（#1010） | 2 | port を `time`、`sync`、`dispatch`、`supervision`、`dead_letter`、`scheduler`、`boundary`、`host`、`id`、`dns` の10のまとまりに、adaptor-std を同じ名前のまとまりに分ける。型が1つのまとまりは末端のモジュールのままで、crate の根から再公開するので、根のパスは変わらない。型が2つ以上のまとまり（port の `sync`、`supervision`、`scheduler`、`id`、`dns`、adaptor-std の `id`、`dns`）は `pub mod` になり、型のパスは `<crate>::<まとまり>::<型>` になる。module-wiring の判定5が、枝のモジュールの型を根から再公開することを許さないためである（オーナーの裁定、オーナー承認、案 ii）。承認済みの27件のうち17件（port の13件と adaptor-std の4件）の出所が3つの区切りになり、27件の数は変わらない。`fraktor_actor::…` のパスは変わらない | S6b | 変更（`publish = false` の2つの crate の根のパスだけ） |
| **S7** 待ちのループと終了の待ち（#920 の `close()` を含む） | 5 | §3.2 の C1、C2、C4、C5、C12 と §3.3。`ask_driver.rs`（#920 の `drive_with` を含む）と thread-local の登録簿を消す。`TerminationFuture` の待ちと `close` を kernel の固有メソッドにする | S6 | 追加 |
| **S8** ask の static と常駐スレッド | 3 | C8、C9 | S3、S7 | なし（見込み。未確認） |
| **S9** ask の protocol を kernel へ | 8 | C3、C10、C11。`ask_future_test.rs` と `ask_reply_mbt_test.rs` も kernel へ移す | S7、S8 | なし（型の置き場所は変わるが、パスは保つ） |
| **S10** kernel を分ける | 5 | `src/kernel` を `crates/actor/kernel/src/kernel` へ動かす（D5）。バンドルを §4 の形にする。§9 の CI と試験の置き場所、`Cargo.toml` の profile、パスを書いたスクリプトを直す | S9 | 追加 |
| **S11** adaptor-tokio | 5 | §7。同じ port の契約の試験を std と tokio の両方で流す | S10 | 追加 |
| **S12** async の駆動（D8） | 5 | kernel の駆動の `Future` と、spawn の port。tokio の系を、adaptor が kernel を呼ばずに回せるようにする | S11。D8 の判断 | 追加 |

子 issue：S1 #940、S2 #941、S3 #942、S4 #943、S5 #944、S6a #945、S6b #946、S6c #1010、S7 #947、S8 #948、S9 #949、S10 #950、S11 #951、S12 #952（どれも #931 の sub-issue）。

大きさの合計は 52 である。S1〜S5 は互いにほぼ独立している。S2 と S3 と S4 は、S1 のあとなら並べてよい。表の「前提」で S6 と書いたもの（S7）は、S6b を指す。

**kernel の crate が別になるのは S10 である。** オーナーの指示は「まずクレート構造を変革」である。この順でも、S1 で port の crate、S6b で adaptor-std の crate ができる。「adaptor が kernel を知らない」は S6b からコンパイラが守る。ただし「kernel が adaptor を知らない」を crate の境で守るのは、S10 からになる。S2 から S9 の間は、§6 の終わりの走査（`src/kernel` に `crate::adaptor` が無いこと）を CI で流して守る。

各段の終わりに確かめること：

- S2 の後：`src/kernel` の本番のコードに `crate::adaptor` が1つも無いこと。Python の走査を CI の一時の検査にし、#930 で ArchUnitRust に置き換える。
- S6b の後：`cargo metadata` で、adaptor-std の依存が port と外部だけであること。
- S10 の後：kernel の依存が port と外部だけであること（dev-dependency も含む）。
- ファイルを動かす段（S5、S6a、S6b、S9、S10）：ソースの属性の一覧と、実際に選ばれて流れた試験の一覧の両方で、段の前後で1つも減っていないこと（§9.7）。

---

## 7. adaptor-tokio の中身（S11、S12）

| port | tokio の実装 | 契約の注意 |
|:---|:---|:---|
| `Transport<E>` | `TokioChannel<E>`（`tokio::sync::mpsc` の unbounded と、`Notify`） | `poll_within` はスレッドを止める。runtime の worker のスレッドから呼ばない、と doc に書く |
| `WakeSignal` | `TokioSignal` | `wait` はスレッドを止める（今の契約）。同上 |
| `Clock` | `TokioClock`（`tokio::time::Instant`） | `tokio::time::pause` の試験では手で進む。**系の時計にだけ使える**。待ちの期限には使わない（§2.3） |
| `SchedulerTick` の入力の adaptor | `TokioTickDriver`：`TickOutcome::Sleep(d)` の間 `tokio::time::sleep(d)` で眠り、`next_tick` を呼ぶ task | adaptor は port だけを呼ぶ。kernel は知らない |

- **tokio の系を誰が駆動するか（D8）**。S11 では、呼び手が手で進めるか、kernel の同期の待ちが進める。S12 の非同期経路では、kernel の `ActorSystem::drive_async` が系を所有し、仕事と期限を判断する。バンドルの `fraktor_actor::adaptor::spawn_system` が系を組み立て、port の `TaskSpawner` を通して `Future` を runtime に載せる。停止要求を受けた kernel が終了を進め、バンドルの `SpawnedActorSystem::shutdown` はその task を join する。設計と確認結果は `issue-952-s12-prep.md` の §7 以降に記す。
- **契約の試験の置き場所**：port の trait ごとの汎用の試験関数を、バンドルの `tests/port_contract/` に置き、std と tokio の実装でそれぞれ実体化する（§9.2）。

---

## 8. 疑い：本番の std で、系の scheduler が進まない

### 8.1 確かめたこと（確認済、読み取りだけ）

- `crates/actor/bundle/src` で `next_tick` を呼ぶのは2か所だけである。
  - `adaptor/revolver_scheduler_driver.rs:67`。具体型の `Arc<LightArrayRevolverScheduler>` を取るので、系の scheduler には付けられない。
  - `kernel/actor_system/actor_system_value.rs:704` の `advance_scheduler_tick`。`#[cfg(feature = "test-support")]`。
- `Executor::revolver_scheduler` は `pub(crate)`（`executor_value.rs:3165`）で、呼ぶのは `actor_system_value.rs:204` だけである。
- `ActorContext::timers()` のタイマー（`TimerSchedulerImpl` が `Scheduler::schedule_once_message` を呼ぶ）と、`ActorSystem::scheduler()` に積んだ仕事は、系の scheduler を通る。executor の受信のタイムアウトや FSM のタイマーは、別の経路（`fire_due_timers`）を通る（棚卸し §2）。

### 8.2 再現の条件

- **組み方**：`ChannelBoundary` の系。`advance_scheduler_tick` を呼ばない。
- **actor**：`pre_start` で `context.timers().start_single_timer("T", Message::new(Tick), 50ms)` を呼ぶ。
- **回し方**：`attach_wait_driver` を付け、ask で 500ms 待つ。または `run_one` を実時間で 500ms 回す。
- **期待**：`Tick` が届く（Pekko の `TimersSpec` の動き）。
- **疑いのとおりなら**：`Tick` は届かない。

workspace の試験の組み立てでは、test-support が必ず有効になる。`fraktor-actor` が `fraktor-testkit` に dev-dependency し、testkit が `features = ["test-support"]` で `fraktor-actor` に依存していて、feature は和集合になるからである（確認済、2つの `Cargo.toml`）。ただし test-support は刻みを自動で入れない。`advance_scheduler_tick` を呼ばない試験を書けば、結合試験（`tests/`）でも再現できる。ただし、それは test-support が有効な組み立ての中での再現である。裁定のとおり、本番相当の組み立てでの RED は、§9.6 の独立した利用側の crate で確かめる。examples には dev-dependencies が入るので、examples では確かめにならない（この設計の初版の記述は誤りだった）。

### 8.3 どの段で確かめて直すか

- **S3 の最初のコミット**で、上の再現を §9.6 の利用側の crate の試験（RED）として書く。この crate は、`fraktor-actor` を通常の依存に持つだけの小さな構成で、dev-dependencies を通じた testkit は入らない（レビュー指摘3）。
  1. 先に、その構成で test-support が付いていないことを `cargo tree -e features --manifest-path tools/std-consumer-check/Cargo.toml` で確かめ、結果を PR に残す。
  2. 次に、ci.yml の `workflow_dispatch`（#926 で入った）でブランチだけを流し、落ちることを確かめる。検証のための PR は作らない。
  3. 同じ再現を `tests/` にも置く。
  - 落ちれば、D7 の形で直す（GREEN）。
  - 落ちなければ、進めている経路を突き止めて設計を直す。
- 時計を手で進める既存のタイマーの試験（`timer_spec`、`timer_tick_alignment_test`、`executor_timer_deadline_mbt_test`）は、今は `advance_scheduler_tick` で刻みを入れている。D7 で kernel が系の時計に合わせて scheduler を進めるようになると、二重に進まないかを確かめる必要がある。S3 の GREEN で、これらがそのまま通ることを確かめる（未確認）。
- この疑いは、別の issue [#938](https://github.com/fraktor-io/fraktor-rs/issues/938) にした（再現の条件と残す検査を書いてある）。S3 の PR は、#931 と #938 の両方を `Refs` で参照する。

---

## 9. 試験の置き場所と CI

### 9.1 置き場所

| 試験 | 置き場所 |
|:---|:---|
| kernel の単体試験 | kernel の crate の中。std の代役は `#[cfg(test)]` の kernel の中にだけ置く（S5）。adaptor にも testkit にも依存しない |
| adaptor-std の単体試験 | adaptor-std の中。kernel の型を使うものは、下の表のとおりに振り分ける（S6a） |
| 結合試験 `crates/actor/bundle/tests/`（260 ファイル）、Quint の再生、MBT | バンドル。今の場所のまま。std と tokio の実装が要る試験はここに置く |
| port の契約の試験 | バンドルの `tests/port_contract/`。汎用の試験関数を std と tokio の実装で実体化する。tokio の分は `--features tokio` のときだけ組む |
| testkit | 変えない |

**adaptor の単体試験の振り分け（S6a）**

`src/adaptor/*_test.rs` で kernel の型を使うものを、ファイルごとに確かめた（確認済、`grep`）。

| 試験 | 使う kernel の型 | 移り先 |
|:---|:---|:---|
| condvar_signal_test.rs | `WakeSignal` | adaptor-std（S1 で port の型になる） |
| random_id_generator_test.rs | `IdGenerationError`、`IdGenerator`、`IdGeneratorPolicy` | adaptor-std（S1 で port の型になる） |
| system_host_dns_configuration_test.rs | `kernel::io::dns` | adaptor-std（S4 で port の型になる）。S4 の後も `DnsSettingsValues` を使っていた6本は、S6a で host の port の出力（`name_servers`、`resolv_conf`）を確かめる試験に書き直した。設定がその値をそのまま使うことは、kernel の `dns_settings_values_test.rs` が偽の host で確かめる |
| std_lock_factory_test.rs（182 行） | 前の3本は `LockFactory` だけ。4本目の `a_mailbox_on_std_locks_handles_every_message_from_many_senders_once` は、`pub(crate)` の `next_actor_ref` などを使う | 前の3本は adaptor-std。4本目は kernel の単体試験（`kernel::dispatch::mailbox_run::tests::std_locks`）へ移した（S6a、運用裁定）。公開の口では確かめられないからである。1つ目に、`Mailbox`、`MailboxRun`、`MailboxCell`、`Envelope::new`、`next_actor_ref` は `pub(crate)` である。2つ目に、系の lock を外から差し替える口が無い。kernel では、S5 と同じく `kernel::tests` の std の `Mutex` の代役で、送り手4本・プール2本のまま確かめる。`StdLockFactory` 自体の相互排除は、adaptor に残る3本が確かめる |
| channel_boundary_test.rs（136 行） | `ActorRef`、`ActorSystem`、`ShardBoundary`、`Message` | 運ぶだけの試験は、`E` を試験の型にして adaptor-std に残す。系を組む試験は、バンドルの newtype の試験にする。S6a では、系を組む6本をバンドルの `tests/channel_boundary_test.rs` へ移した。何も届かない2本は、`ShardBoundary` を通すので、`E` が入る S6b まで今の場所に残る |
| revolver_scheduler_driver_test.rs（77 行） | `SchedulerSettings`、`Clock`、scheduler の型、`Arc` | **S6b**（型と同じ段）。ループと停止の試験は、偽の `SchedulerTick` で adaptor-std に書く。`LightArrayRevolverScheduler` と組み合わせる試験は、バンドルの `tests/` へ移す。S6a では、そのまま残す |
| termination_wait_error_test.rs | `ActorSystem`、`ActorSystemSetup` | kernel（S7） |
| ask_future_test.rs、ask_reply_mbt_test.rs、status_reply_test.rs | 系の全体 | kernel（S9） |
| windows_adapter_test.rs、windows_ip_helper_test.rs | なし | adaptor-std |

**cfg で黙って消える試験の決まり**

- kernel の中の `#[cfg(all(test, feature = "std"))]` は3か所ある。どれも `executor_value.rs` の中である（確認済）。kernel の crate には `std` の feature が無いので、そのままだと S10 で黙って組まれなくなる。S5 で `#[cfg(test)]` に直す。kernel の単体試験は、いつも std のある host で走るからである（試験の中だけ `extern crate std`）。
- `#[cfg(all(test, feature = "test-support"))]` は3か所ある（確認済）。kernel は自分の `test-support` の feature を持ち、バンドルの `test-support` がそれを有効にする。`cargo test --workspace` では、testkit を通じて feature が和集合になるので有効になる。CI で kernel を単独で試験するときは、`--features test-support` を付ける。
- どちらも、上の「試験の名前が減っていないこと」の検査で確かめる。

**kernel の試験が読むフィクスチャ**

kernel の MBT の単体試験6ファイルは、`include_str!("../../../tests/….json")` で、`crates/actor/bundle/tests/` の JSON を相対のパスで読んでいる（確認済。`bounded_death_watch_mbt_test.rs`、`mailbox_close_drain_mbt_test.rs`、`death_watch_mbt_test.rs`、`router_mailbox_selection_mbt_test.rs`、`actor_termination_mbt_test.rs`、`post_restart_supervision_mbt_test.rs`）。

- S10 で kernel が `crates/actor/kernel` に移ると、このパスは壊れる。
- JSON は動かさない。生成のスクリプト、`quint-verify.json`、`mbt-replays.json` が今の場所を指しているからである。代わりに、`include_str!` のパスを `../../../../bundle/tests/…` の形にスクリプトで書き換える。
- `child_order_mbt_test.rs:138` の `env!("CARGO_MANIFEST_DIR")` から `../../docs/…` へのパスは、crate の深さが同じなので、そのまま通る。

`[profile.test.package.fraktor-actor] opt-level = 1`（#813）は、試験の重いところ（系の本体）が kernel の crate へ移るので、`[profile.test.package.fraktor-actor-kernel]` にも同じ設定を足す（S10）。

### 9.2 no_std の検査（オーナー指示を含む）

今の CI は `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を流している（確認済、`.github/workflows/ci.yml:100`）。分けた後は、次の3つを流す。

1. `cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf`（S1 から）
2. `cargo check -p fraktor-actor-kernel --target thumbv7em-none-eabihf`（S10 から）
3. `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`（今の検査。**公開の入口の互換を確かめる対象として残す**。no_std のバンドルが `kernel` などを今と同じパスで出していることを、これで確かめる）

`tools/no-std-reentry-verify` は `fraktor-actor` に `default-features = false` で依存している（確認済）。この依存はそのまま通るはずである。既定の host（H4 ならバンドルが no_std のときに定める記号）は no_std の今の動きと同じなので、#689 の再入の検証も、振る舞いを変えずに通る見込みである（S2 と S10 の CI で確かめる。未確認）。

### 9.3 feature の組み合わせ

バンドルで次の3つを CI に流す（S11 から）：既定（std）、`--features tokio`、`--no-default-features`（thumbv7em）。

### 9.4 依存の向きの検査

`cargo metadata` を読む Python のスクリプトを `scripts/` に置き、CI で流す。

- kernel の依存（normal、dev、build）が port と外部だけであること。
- 2つの adaptor の依存が port と外部だけであること。

分割後の検査は、Cargo.toml の依存宣言と Rust の参照を対象にする。 [#930 の設計](issue-930-actor-dependency-directions.md)

### 9.5 パスを書いたスクリプト（S6b、S10 で直す）

`crates/actor/bundle/src` を書いているのは、次の4つのファイルである（確認済、`git grep`）。

| ファイル | 数 |
|:---|:---:|
| `scripts/src-hygiene-allow-baseline.json` | 7 |
| `scripts/aislop-accepted.json` | 1 |
| `scripts/issue-263/irq-model/irq_model_test.rs` | 1 |
| `scripts/issue-263/native.sh` | 1 |

`ledger` と `docs` にも 68 ファイルがある。履歴の記録なので、書き換えない。syn チェッカー、quint-verify.json、mbt-replays.json は試験の側のパス（`crates/actor/bundle/tests`、`specs`）を指していて、これは動かさない（未確認。S10 で `git grep` し直す）。

---

### 9.6 feature を確かめる利用側の crate

- `tools/std-consumer-check/` に、独立した小さな crate を置く。自分の `[workspace]` と `Cargo.lock` を持つ。前例は `tools/no-std-reentry-verify` である。
- 外部の利用者と同じく、`fraktor-actor` に path で依存するだけにする。`fraktor-testkit` には依存しない。だから feature は、この crate が書いたものだけになる。
- 確かめること：
  - 既定（std）、`features = ["tokio"]`、`default-features = false` の3つの組み立てで、`fraktor_actor::…` の今のパスが通ること。
  - test-support が有効になっていないこと。`cargo tree -e features` で確かめる。
  - #938 の再現（S3）。
  - D1 の互換（自前の boundary だけで組んだ std の系の振る舞い。§2.8）。
- CI では `cargo test --manifest-path tools/std-consumer-check/Cargo.toml` を、組み立ての条件ごとに流す。S1 で置き、段ごとに試験を足す。

### 9.7 実際に流れた試験の照合

- 対象は、ファイルを動かす段（S5、S6a、S6b、S9、S10）である。段の前の main と段のブランチで、CI の試験の出力（libtest の `test <path> ... ok|ignored|FAILED` の行）を集める。
- 照らし合わせる条件は、少なくとも次の4つ：workspace の既定、`-p fraktor-actor-kernel --features test-support`（S10 から）、バンドルの `--features tokio`（S11 から）、§9.6 の利用側の crate。
- 移した試験はパスが変わるので、段ごとに「前のパス → 後のパス」の対応表を、移すスクリプトが書き出す。Python のスクリプトが、対応表で読み替えたうえで、前にあって後に無い試験を1つでも見つけたら落とす。
- cfg で黙って組まれなくなった試験は、ここで見つかる。ソースの `#[test]` を数える方法だけでは見つからない（裁定）。
- ソースの属性の一覧（`#[test]` の関数をモジュールのパスつきで集めたもの）も、合わせて比べる（レビュー指摘3）。
- 比べるのは `scripts/compare_test_runs.py` である（#963）。ソースの一覧は、モジュールのパスではなく (ファイル, 関数) で数える。`#[path]` で付けた試験のファイルからモジュールのパスを組み立てずに済み、動かした試験は対応表で読み替えられるからである。使い方と対応表の書き方は `docs/design/ci-branch-run.md` の「段の前と後で試験を比べる」にある。実際に流れた一覧だけでは、どの条件でも組まれない試験を見落とすからである。ソースにあるのに、どの条件の実際の一覧にも無い試験は、理由を PR に書く。

## 10. 未確認のもの

1. §2.5 の newtype の `ChannelBoundary` で、試験の 260 ファイルと testkit がそのまま組み上がるか（S6b の CI）。
2. §3.3 の負の対照の2つが、組み直した後の実装を退けるか（S7 の CI）。
3. §8 の疑いが本当か（S3 の RED）。
4. 既存のタイマーの試験が D7 のあとも通るか（S3）。
5. `Unsupported*Error` の2つの型が kernel の何を使っているか。ファイルが `crate::kernel` を参照していることは確認済で、中身は読んでいない。S6b で adaptor-std へ動かすとき、port の型で足りるかを確かめる。
6. S8 で、外から見える形が変わらないか（棚卸し §7 の U5 と同じ見込み）。
