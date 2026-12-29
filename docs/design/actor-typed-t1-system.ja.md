# typed の系・ActorTestKit・TestProbe（T1、#1394）

[English](./actor-typed-t1-system.md) | 日本語

状態：#1394 の設計。親の issue は #1177、計画は `docs/design/actor-typed-plan.md`（以下「計画」）。T0 の形は `docs/design/issue-1200-actor-typed-t0a.md`、ケースの扱いの前例は `docs/design/issue-1273-behavior-actor-context-specs.md` と `docs/design/issue-1295-stash-specs.md`。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。

## 目的

typed の `Behavior<T>` を kernel の系で動かし、原典の `ActorTestKit` と `TestProbe` で確かめられるようにする。計画 §4.1 の T1（45 ノード）の土台で、`StashSpec` と `ActorContextSpec` の T1 だけを待つケースをこの土台で移す。

kernel の前提は揃っている。guardian を与えて系を作る `ActorSystem::with_guardian`（#267・#734）、系の actor を作る `ActorSystem::system_actor_of`、子の一覧 `ActorContext::children`（#715）。計画 §5.3 が「issue なし」としていた `systemActorOf` の口も kernel にある。

## 段

| 段 | 中身 | 移すケース |
|:--|:--|:--|
| S1 | kernel の `ActorRef::uid` を公開する。typed に adapter（kernel の `Actor` として behavior を解釈する）、kernel を包む typed の `ActorRef<T>`、typed の `ActorSystem<T>` を足す | なし（adapter の試験） |
| S2 | `fraktor-testkit-typed` に `ActorTestKit`・`TestProbe`・`TestKitSettings` を足す | なし（テストキットの試験と負の対照） |
| S3 | `StashSpec` の T1 だけを待つ8件（Immutable・Mutable の2変種） | 8 |
| S4 | `ActorContextSpec` の T1 だけを待つ10件。TransformMessages のデコレーションが揃うまで数えない（#1311 と同じ） | 10（数えない） |

## 原典の形と fraktor の写し方

### adapter（原典 `internal/adapter/ActorAdapter.scala`、`ActorContextAdapter.scala`、`ActorRefAdapter.scala`）

置き場所は `fraktor-actor-typed-kernel` の `adapter` モジュール（計画 §3.3）。

| 原典 | fraktor |
|:--|:--|
| `ActorAdapter[T]`（classic の `Actor`） | `ActorAdapter<T>`。kernel の `Actor` を実装する |
| `ActorContextAdapter[T]` | `ActorContextAdapter<'a, T>`。kernel の `ActorContext` を借りて typed の `ActorContext<T>` を実装する。1回の配送の間だけ作る |
| `ActorRefAdapter[T]` | `ClassicRef<T>`。kernel の `ActorRef` を包む `ActorRefImpl<T>` |
| `ActorRefAdapter.toClassic` | `ActorRefImpl::classic_ref`（既定は `None`）。kernel の actor を指さない ref で watch・stop を呼ぶと panic する（原典は `UnsupportedOperationException`） |

**生存の流れ。** 原典どおりにする。

- `pre_start`：behavior を `start` し、`validate_as_initial` で確かめる。生きていなければ自分を止める（`ActorAdapter.preStart`）。
- 配送：kernel の `Terminated` は `Signal::Terminated` に、運び箱（下）は behavior のメッセージにして解釈する。返った behavior が unhandled ならメッセージを kernel の unhandled へ、`stopped` なら**その前の behavior を残したまま**自分を止める（原典の `ComposedStoppingBehavior`）。それ以外は `canonicalize` する（`ActorAdapter.next`）。
- `post_stop`：今の behavior が deferred でなければ `PostStop` を解釈させる（`ActorAdapter.postStop`）。`stopped` を返した behavior でも、`PostStop` は止まる前の behavior に届く。
- 再起動：`pre_restart` で behavior に `PreRestart` を解釈させ、子は止めない（`ActorAdapter.preRestart` が classic の既定を上書きするのと同じ。kernel の既定は子を止めて `PostStop` を送る）。新しい個体は `post_restart` で最初の behavior を始める（`ActorAdapter.postRestart`）。typed の親の子は止まるので、再起動するのは `/system` の既定の戦略の下の actor（`system_actor_of`）である。
- 子の失敗：typed の親は子の失敗でいつも子を止める（`ActorAdapter.supervisorStrategy`）。kernel の `Actor::supervisor_strategy` を停止の戦略にする。原因を `ChildFailed` で運ぶのは #714 を待つ（計画 §2 の5行目）。

**メッセージの運び箱。** kernel の `Message` は `Any + Send + Sync` を求め、中身を `downcast_ref` でしか読めない。typed の `T` は `Send` だけでよい（`Behavior<T>`・`ActorRef<T>` と同じ）。そこで `T` を `spin::Mutex<Option<T>>` に入れた運び箱で送り、受けた adapter が1回だけ取り出す。

kernel が運び箱を複製する経路と、それぞれが見るもの：

| 経路 | 見るもの |
|:--|:--|
| 止まった actor へ送ったメッセージ（dead letters へ回る） | 取り出していない箱。中身がある |
| adapter が unhandled にしたメッセージ | 取り出した値を新しい箱に詰め直して渡す。中身がある |
| stash が dead letters へ送る残り（`send_to_dead_letters`） | 新しい箱。中身がある |
| event stream の配り（T7） | 受け手が `downcast_ref` で読むだけで取り出さない。取り出すのは宛先の adapter だけ |

`UnhandledMessage` と `DeadLetter` の `message` は運び箱になる。behavior はメッセージを値で受け取るので、behavior 自身が unhandled を返したときは、adapter の手元に値が残らない。このとき adapter が出す `UnhandledMessage` は空の箱を運ぶ（原典は同じメッセージの参照を出す）。stash から取り出したメッセージは、stash が複製を持っているので値のある箱になる。中身の写し方は T7（#1396）で決める。

**型を消した子。** `ChildBehavior::new::<U>` だけが子の型 `U` を知る。ここで、`ActorAdapter<U>` の kernel の `Props` を作る関数と、`Box<dyn Any + Send>` を `U` の運び箱に詰める関数を捕まえる。kernel の context の `spawn_child` はこの2つを使い、子の adapter が受ける箱の型を1つに保つ。

**匿名の子の名前。** 原典の `spawnAnonymous` は classic の `actorOf(props)` を呼び、名前は classic が付ける。adapter も kernel の匿名の spawn（`actor_of_with_strategy` に親と同じ停止の戦略を渡す）に任せる。kernel は利用者の名前に `$` で始まる名前を許さない（原典の `checkName` と同じ）ので、typed の側で名前を作って名前つきの spawn に渡すことはできない。原典の名前は親ごとの数を base64 にした `$a`・`$b`… で、kernel は系全体の10進（`$4` など）を付ける。これは kernel の bug #1356 で、typed も同じ原因で原典と違う名前になる。匿名の名前を確かめる試験は #1356 を直す PR で入れる。

**`stop`。** 原典の `ActorContextAdapter.stop` のとおり、子の path の親が自分なら止める（もう止まった子なら何もしない）。自分自身なら「`Behaviors.stopped` を返せ」、それ以外なら「子でない」の `IllegalArgumentException` の文言で panic する。

**death pact。** typed の `Behavior::interpret_signal` は、処理されない `Terminated` で文字列の panic をする。kernel は `context.unhandled(Terminated)` で `FailureKind::DeathPact` を記録する。どちらも typed の親の停止の戦略で止まるので、S1 では結果は同じである。原因の型の違いは #714 と一緒に揃える。

### 系（原典 `ActorSystem.scala`、`ActorSystemAdapter.scala`）

`fraktor-actor-typed-kernel` の `system` モジュールに `ActorSystem<T>` を置く。kernel の `ActorSystem::with_guardian` に guardian の `ActorAdapter<T>` の `Props` を渡して作る。boundary は呼び手が渡す（typed は no_std で、boundary を作るのはバンドル）。

- `tell` は guardian へ送る（原典の `ActorSystem[T]` は `ActorRef[T]`）。
- `system_actor_of(behavior, name)` は kernel の `system_actor_of`。
- `terminate`・`when_terminated`・`name`・`classic`（原典の `toClassic`）。

原典の `GuardianStartupBehavior` は、系が出来上がるまで guardian の behavior の開始を遅らせる。kernel の `with_guardian` は原典と同じく拡張より前に guardian の cell を始めるので、typed の層にも `GuardianStartupBehavior` を置く。S1 の時は `with_guardian` が拡張の後で cell を始めていたので足さず、#2720 で足した。原典がそこで利用者の behavior にかぶせる `GuardianStopInterceptor` も置く。メッセージか signal で guardian が止まる時に系の `terminate` を呼び、協調終了を走らせる（#2722）。

### テストキット（原典 `ActorTestKit.scala`、`internal/TestKitUtils.scala`、`internal/TestProbeImpl.scala`、`TestKitSettings.scala`）

置き場所は `fraktor-testkit-typed` の `actor_test_kit`・`test_probe` モジュール（計画 §3.3）。

- **系の組み方。** classic の `FraktorSpec` と同じく、バンドルの `ChannelBoundary` で系を作り、`attach_wait_driver` を付ける。
- **駆動。** 原典は dispatcher の thread が actor を動かし、試験の thread は queue を待つ。fraktor の classic のテストキットは、試験の thread で系を1件ずつ動かしながら待つ（`TestKitBase::receive_one`）。typed も同じ手順にする。待つ間に `run_one` で1件配り、何も無ければ boundary で短く待つ。
- **`ActorTestKit`。** guardian は原典の `ActorTestKitGuardian.testKitGuardian`。`spawn`・`stop` は guardian に命令を送り、返事を待つ（原典は ask。T2 の ask は無いので、返事の置き場を命令に持たせ、系を動かして待つ。外から見える振る舞いは同じ）。spawn に失敗したら、原典どおり止まった匿名の actor を返す。`stop` は guardian が `watch_with` と `stop` をし、止まったら返事をする。時間切れは原典の文言で落とす。
- **`TestProbe`。** 原典の `TestProbeImpl.testActor` の behavior を、系の actor（`system_actor_of`、名前は `<name>-<通し番号>`）として作る。メッセージは queue に、`Terminated` は別の queue に積む。`expect_terminated` は probe の actor に watch させてから待つ。原典の型の `ActorRef[M]` に `WatchActor`・`Stop` を混ぜる cast は、probe の actor の命令の enum と、`M` を包む ref で写す。
- **`TestKitSettings`。** 原典の `reference.conf` の値（single-expect-default 3s、expect-no-message-default 100ms、default-timeout 5s、system-shutdown-default 10s、throw-on-shutdown-timeout true、timefactor 1.0）。

## 依存の向き

`fraktor-testkit-typed` は系を組むためにバンドル `fraktor-actor` に依存する（計画 §3.3、`issue-1200-actor-typed-t0a.md` の「T1 で要るときに、依存と2つの表を一緒に広げる」）。`scripts/check_crate_dependencies.py` の `ALLOWED` と `tools/actor-architecture` の `allowed_crates` に同じ1行を足し、負の対照は「testkit-typed が adaptor に直接触れると退ける」に替える。`fraktor-actor-typed-kernel` の依存は kernel と port のまま。`fraktor-testkit`（classic）には依存しない。

kernel の `sync::Arc` は、ポインタの幅の atomic がある target では `alloc::sync::Arc` で、無い target では `portable_atomic_util::Arc` である（`crates/actor/kernel/src/kernel/sync.rs`）。typed は `alloc::sync::Arc` で kernel の公開の口（`with_guardian` の boundary など）に渡す。CI の no_std の target の thumbv7em はポインタの幅の atomic を持つので、同じ型になる。atomic の無い thumbv6m を足すとき（#243）は、typed も kernel と同じ別名を使う必要がある。

## 影響範囲（同じ根・同じ形の経路）

| 経路 | この変更との関係 |
|:--|:--|
| kernel の `ActorRef::uid`（`pub(crate)` → `pub`） | 公開の口が1つ増える。kernel に依存する全 crate を `check_pr.sh` で確かめる |
| typed の `ActorRefImpl` に `classic_ref` を足す（既定 `None`） | 実装は `AnyActorRef`・`NothingRef`（typed）、`InboxRef`・`AnyInboxRef`（testkit-typed）。包む側の2つは中へ委ねる |
| `ChildBehavior` に2つの関数を足す | `StubbedActorContext` の spawn は `downcast` だけを使うので変わらない |
| typed の `ActorContext` の trait | adapter と `StubbedActorContext` が実装する。trait を変える段（S4 の `children`・`child`・`system`）では両方を直す。stub の `system` は #1363 |
| classic の `FraktorSpec` の系の組み方、`TestKitBase::receive_one` の駆動 | typed のテストキットは同じ形を写す。`fraktor-testkit` は変えず、共有もしない（共有するなら運用担当に諮る） |
| 依存の2つの表 | testkit-typed の行だけを変える |

## 試験と MBT

- S1・S2：adapter とテストキットの試験を `crates/actor-typed-testkit/bundle/tests/actor_test_kit_test.rs` に置く（原典の Spec ではない補助の試験）。テストキットの確かめが落ちる場面（別のメッセージ、時間切れ、届いたのに `expect_no_message`、止まらない actor、別の actor の停止）を原典の文言で確かめる。behavior が捕まえた `Arc` は、系を終えた後に `Weak::upgrade` が `None` になることを確かめる（CLAUDE.md の `Arc` の行）。
- S3：`tests/stash_spec.rs`。台帳の StashSpec は ported 8、残り11件は #1397（T4）・#1395（T5）・#1396（T7）を待つので red のまま。
- MBT：adapter の生存の流れ（stopped の後の PostStop の届き先）は状態に関わる。.qnt と Rust の再生は、Spec の移植の後に足す（オーナー 2026-12-06）。

## 確かめたこと

- adapter が `stopped` を返した behavior を残す代わりに `stopped` 自身を残す版にすると、`post_stop_goes_to_the_behavior_that_returned_stopped` が落ちる（手元で確かめ、戻した）。
- typed の adapter で匿名の子を2つ spawn すると、名前は `$a`・`$b` でなく系全体の10進になる（#1356）。

## 決めていないこと

- typed の `ActorSystem` の `printTree`・`settings`・拡張（T7）
- `UnhandledMessage`・`DeadLetter` の中身が運び箱になることの写し方（#1396）
- `ChildFailed` の原因（#714）
