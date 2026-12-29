# actor-typed の T0a の設計（#1200）

[English](./issue-1200-actor-typed-t0a.md) | 日本語

状態：T0a の2本の PR の設計。親の issue は #1177、計画は `docs/design/actor-typed-plan.md`（以下「計画」）。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。

## 目的

計画 §4.2 の最初の束 T0a を移す。対象は `TerminatedSpec`（1件）、`OrElseSpec`（3件）、`scaladsl/StashBufferSpec`（13件）の17件である。どれも `BehaviorTestKit`・`TestInbox`・`StubbedActorContext` だけを使い、系を作らない。この束で、typed の crate の形と `ActorRef<T>` の形を先に決める。

PR は2本に分ける（運用判断）。

| PR | 中身 | 試験 |
|:--|:--|:--|
| 1本目 | 2つの crate、Behavior の核、`TestInbox`、`BehaviorTestKit`、最小の stub の context、依存の向きの検査 | `TerminatedSpec`（1）、`OrElseSpec`（3） |
| 2本目 | `StashBuffer`、stub の context の残り（現在の behavior、unhandled の記録、dead letters） | `StashBufferSpec`（13） |

この文書は1本目の設計で、2本目の分は「2本目の予定」の節にまとめる。

## crate とモジュール

計画 §3.2 の案 B のとおり、2つの crate を足す。依存は計画 §5.2 の判断のとおりで、`scripts/check_crate_dependencies.py` の `ALLOWED` と `tools/actor-architecture` の `allowed_crates` に同じ表を書いた。

| crate | 種類 | 依存してよい actor の crate | 1本目で使う依存 |
|:--|:--|:--|:--|
| `fraktor-actor-typed-kernel` | no_std（alloc） | `fraktor-actor-kernel`、`fraktor-actor-port` | kernel（`ActorPath` だけ） |
| `fraktor-testkit-typed` | std | `fraktor-actor-kernel`、`fraktor-actor-port`、`fraktor-actor-typed-kernel` | kernel（`ActorPath`・`Address`）、typed |

`fraktor-testkit-typed` は、計画 §3.3 では系を組むためにバンドルと `fraktor-testkit` にも依存する。T0 の試験は系を作らないので、1本目では足さない。T1 で要るときに、依存と2つの表を一緒に広げる。

モジュールは責務ごとに分け、直下にフラットに並べない。再エクスポートは、親が直属の末端の子を `mod x; pub use x::X;` で配線する形だけを使う。crate の中のコードと試験は、定義の元のモジュールのパスで import する。

### `fraktor-actor-typed-kernel`

| モジュール | 公開の型 | 原典 |
|:--|:--|:--|
| `actor_ref` | `ActorRef<T>`、`ActorRefImpl<T>` | `ActorRef.scala`、`internal/ActorRefImpl.scala` |
| `behavior` | `Behavior<T>`、`Behaviors`、`ExtensibleBehavior<T>`、`BehaviorInterceptor<T>`、`PreStartTarget`、`ReceiveTarget`、`SignalTarget`、`Signal`、`Terminated`、`ChildFailed`、`FailureCause` | `Behavior.scala`、`internal/BehaviorImpl.scala`、`internal/InterceptorImpl.scala`、`BehaviorInterceptor.scala`、`MessageAndSignals.scala`、`scaladsl/Behaviors.scala` |
| `context` | `ActorContext<T>` | `scaladsl/ActorContext.scala`、`TypedActorContext.scala` |

crate の中だけの型は3つある。`InterceptorBehavior<T>`（原典の `InterceptorImpl`）、`ReceiveBehavior<T>`（`ReceiveBehavior` と `ReceiveMessageBehavior`）、`NothingRef<T>`（下の「`ActorRef<Nothing>`」）。

### `fraktor-testkit-typed`

| モジュール | 公開の型 | 原典 |
|:--|:--|:--|
| `behavior_test_kit` | `BehaviorTestKit<T>`、`TestInbox<T>`、`StubbedActorContext<T>` | `scaladsl/BehaviorTestKit.scala`、`internal/BehaviorTestKitImpl.scala`、`scaladsl/TestInbox.scala`、`internal/TestInboxImpl.scala`、`internal/StubbedActorContext.scala` |

crate の中だけの型は `InboxRef<T>`（`TestInboxImpl` が渡す `FunctionRef`）である。

## `ActorRef<T>` の形

原典の `ActorRef[-T]` は trait で、実装は `internal/ActorRefImpl` を混ぜた別の型（classic を包む `ActorRefAdapter`、テストキットの `FunctionRef` と `DebugRef`）である。Rust では、試験やメッセージの中で値として持ち回り、複製し、比べる型が要る。そこで次の2つに分けた。

- `ActorRef<T>`：利用者が持つハンドル。`Arc<dyn ActorRefImpl<T>>` を1つ持ち、`tell` と `path` を委ねる。
- `ActorRefImpl<T>`：届け方の trait。`tell`、`path`、`uid` を持つ。原典の `ActorRefImpl` に当たる。

実装は2つの系統に分かれる。kernel の `ActorRef` を包む実装は、系を作る T1 で `fraktor-actor-typed-kernel` に置く。試験用の実装は `fraktor-testkit-typed` に置く（1本目の `InboxRef`）。kernel の `ActorRef` の構築子は `pub(crate)` なので（計画 §2 の3行目）、試験用の実装は kernel の `ActorRef` を作らない。

**等しさ。** 原典の `ActorRefImpl.equals` は path と uid で比べ、メッセージの型は見ない。`ActorRef<T>` も `ActorRefImpl::path` と `ActorRefImpl::uid` で比べ、`PartialEq<ActorRef<U>>` を型の組ごとに実装した。kernel の `ActorPath` は uid を持たない（kernel では uid は `ActorRef` の側にあり、読む口は `pub(crate)`）。そこで uid は `ActorRefImpl` が別に返す。T1 で kernel の `ActorRef` を包むときは、kernel に uid を読む公開の口が要る。これは T1 で kernel に足す口の候補として記録しておく。

**uid の採り方。** 原典の `TestInbox` と `BehaviorTestKit` は乱数の uid を使う。テストキットはプロセスの中の数え上げで uid を採る。0 は「どの実体も指さない uid」（kernel の `UNDEFINED_UID`）なので飛ばす。乱数は重なりうるが、数え上げは重ならない。

**`ActorRef<Nothing>`。** 原典の `ActorRef` は反変なので、どの `ActorRef[T]` も `ActorRef[Nothing]` として `Terminated` に入る。Rust のハンドルには変性が無いので、`ActorRef::to_nothing` で明示的に変える。`Nothing` には `core::convert::Infallible` を当てた。変えた後の参照は `NothingRef` で、メッセージを受け取らず、path と uid は元の参照のものを返す。だから変えた後も元の参照と等しい。

## Behavior の表し方

`Behavior<T>` は不変の値で、中身は原典の `BehaviorTags` に当たる非公開の enum である。

| 変種 | 原典 |
|:--|:--|
| `Extensible(Arc<dyn ExtensibleBehavior<T>>)` | `ExtensibleBehavior` |
| `Intercepted(Arc<InterceptorBehavior<T>>)` | `InterceptorImpl`（原典では `ExtensibleBehavior` の一種） |
| `Deferred(Arc<dyn Fn(&mut dyn ActorContext<T>) -> Behavior<T>>)` | `DeferredBehavior` |
| `Empty`、`Ignore`、`Unhandled`、`Same`、`Stopped` | 同名の object |

原典の `Behavior` の companion object の解釈の関数は、`Behavior<T>` のメソッドにした（`start`、`canonicalize`、`interpret_message`、`interpret_signal`、`is_alive`、`is_unhandled`、`validate_as_initial`）。`OrElseSpec` の interceptor がこれらを呼ぶので、公開にした。原典が `eq` で比べるところ（`start` の「中が変わらなければ同じ interceptor を返す」）は、`Arc::ptr_eq` と変種の一致で比べる。

`Intercepted` を `Extensible` から分けたのは、`start` と `existsInStack` が interceptor を見分けるためである。原典は `InterceptorImpl` を型で見分けている。

**失敗の表し方。** 計画 §5.2 の判断 3 のとおり、classic の kernel と同じく panic で表す。原典が `IllegalArgumentException` を投げるところ（`same` や `unhandled` を解釈しようとした、など）は、原典と同じ文面で panic する。`Terminated` が処理されなかったときの `DeathPactException` も、原典の文面の panic にした。型の付いた失敗として監督が受け取る形は、監督の束 T4 で決める。no_std では panic が target の決める unwind か abort で外へ出るので、監督は働かない。これは classic と同じ環境の違いである。

**DSL。** 原典の Scala と Java の DSL は1つにまとめた（計画 §3.3）。`Behaviors` は関連関数だけを持つ型で、`setup`、`same`、`unhandled`、`stopped`、`empty`、`ignore`、`receive`、`receive_message`、`receive_message_partial`、`intercept` を持つ。部分関数は `Option` で表し、`None` を返したメッセージは unhandled になる。

## interceptor

`BehaviorInterceptor<T>` は `around_start`、`around_receive`、`around_signal`、`is_same` を持つ。原典の `InterceptorImpl` のとおり、結果を start してから重複を除く。始めた behavior の中に `is_same` の interceptor があればそのまま返し、無ければこの interceptor で包み直す。

1つの interceptor の実体は、包み直しても同じものを使い続ける（原典も `new InterceptorImpl(interceptor, started)` で同じ実体を渡す）。そのため実体は `Arc` で共有する。メソッドは `&self` を取り、状態を持つ interceptor は自分の中で持つ。枠組みのロックの中で利用者の interceptor を呼ばないためである（`AGENTS.md` の「ロック保持中にコールバック実行しない」）。

`is_same` の既定は原典と同じく実体の一致である。型で比べたい interceptor のために、`BehaviorInterceptor` は `Any` を親の trait に持つ。`OrElseSpec` の interceptor は、`&dyn BehaviorInterceptor<T>` を `&dyn Any` に変えて型を調べる。

外の型と中の型が同じ interceptor だけを扱う。原典の `BehaviorInterceptor[Outer, Inner]` の、型が違う形（`transformMessages`、`narrow` との組み合わせ）は、context の型を変える仕組みが要るので、`InterceptSpec` を移す T1 で足す。原典の `interceptMessageClass` は実行時の型で絞る仕組みで、外と中が同じ型なら全部のメッセージが当たるので、写していない。

## Signal

原典の `Signal` は開いた trait だが、Rust では閉じた enum にした。1本目の変種は `PreRestart`、`PostStop`、`Terminated`、`ChildFailed` である。`MessageAdaptionFailure` は message adapter の束 T2 で足す。

原典の `ChildFailed` は `Terminated` を継ぎ、`Terminated(ref)` の抽出子で ChildFailed も取り出せる。`Signal::terminated()` が両方の変種に答えることで、この性質を写した。`TerminatedSpec` はこれを確かめる。

`ChildFailed` の原因は `FailureCause` で表す。`Arc<dyn Any + Send + Sync>` を持ち、同じ値のときだけ等しい（原典の例外の `equals` と同じ）。kernel にも失敗の原因を持つ型（`supervision::ErrorCause`）があるが、`pub(crate)` である。親が原因を受け取る形は #714 で決まるので、`FailureCause` の最終の形もそこに合わせる。

## テストキット

`BehaviorTestKit` は原典の `BehaviorTestKitImpl` のうち、T0a が通る道を写した。作るときに behavior を start して `validate_as_initial` で確かめる。`run` は現在の behavior にメッセージを解釈させ、返った behavior を現在の behavior に対して `canonicalize` する。失敗したら `PostStop` を送ってから、元の panic を投げ直す（原典の `handleException`）。`signal`、`run_one`、`self_inbox`、`current_behavior`、`returned_behavior`、`is_alive` も写した。

`TestInbox` は原典の `TestInboxImpl` で、参照に送られたメッセージを順に取り出す。path は原典と同じ `pekko.actor.typed.inbox://anonymous/<name>` である。`StubbedActorContext` は、1本目では自分の参照（`self_ref`）とその inbox だけを持つ。

まだ写さないものは次のとおりである。どれも T0a の17件が通らない道で、計画の束に従って足す。

| 写さないもの | 足す束 |
|:--|:--|
| `Effect` の記録（spawn・watch・timers など）と `expectEffect` | T0b（`BehaviorTestKitSpec`） |
| message adapter の interceptor（`BehaviorTestKitImpl.Interceptor`）と `runAsk` | T0b、T2 |
| `ControlledExecutor` の `runAllTasks` | T0b |
| 子の spawn と `childInbox`・`childTestKit` | T0b |
| ログの記録（`logEntries`） | T0b、T5 |
| actor の thread の確かめ（`setCurrentActorThread`） | T1 |

## 試験の置き場所と host

計画 §5.2 の判断 1 のとおり、typed の lib には host の要らない純粋な試験だけを置く。1本目では lib に試験を置かない。17件はすべてテストキットを使うので、`crates/actor-typed-testkit/bundle/tests/` に、ノードごとに1ファイルで置く（`terminated_spec.rs`、`or_else_spec.rs`、2本目の `stash_buffer_spec.rs`）。（#1830 で Cargo 自動検出の `tests/` 直下へ移行済み。）

試験のバイナリは kernel の `ActorPath` と `Address` を使うが、系は作らないので実行の host の記号を参照しない。kernel の doctest が host なしでリンクできているのと同じ形である。`fraktor-actor-typed-kernel` は no_std で組めることを、CI の thumbv7em の `cargo check` に足した。

## 2本目：StashBuffer

2本目は `StashBuffer` と `StashBufferSpec` の13件である。

- **置き場所。** `fraktor-actor-typed-kernel` の `stash` モジュールに、`StashBuffer<T>` と `StashOverflowError` を置いた。`Behaviors::with_stash` も足した。
- **共有と再入。** 原典の試験は、unstash の途中の behavior から同じ buffer に `stash` と `clear` を呼ぶ（3件）。そのため buffer は複製できるハンドル（`Arc` と spin の `Mutex`）にした。メッセージを読むか変えるときだけロックを取り、behavior を解釈している間はロックも借用も持たない。メッセージを読むときは、buffer のロックの中でそのメッセージを取り出して貸し出し、ロックを外してから `Clone`・`PartialEq`・利用者の関数を呼び、もう一度ロックを取って戻す（#1312）。どのロックの下でも利用者のコードを呼ばず、`T: Send` だけで buffer が `Send` と `Sync` になる。`Arc<T>` で共有すると `T: Sync` が要り、メッセージごとのロックの下で呼ぶと同じメッセージへの再入で止まる。貸し出し中の同じメッセージをもう一度読むと、止まる代わりに位置を名指した理由つきで panic する。これは原典との差として `docs/pekko-differences.md` に「環境の違い」で載せた（どれも `stash_buffer_lock_test.rs`）。貸し出しの状態は `crates/actor-typed/kernel/specs/interface/stash_buffer_lending_contract.qnt` に書き、clear か取り出し以外でメッセージを失わないことを不変条件にした。Rust の再生 `stash_buffer_lending_mbt_test` は `lend(i)` の段を `exists` の中で再帰して再生し、貸し出し中の先頭を消してから断る壊した版を退ける。取り出す件数は呼んだ時点の `min(n, size)` で固め、1件ごとに空かどうかを見直す（原典の `take(math.min(numberOfMessages, size))` と `hasNext = nonEmpty`）。原典が `finally` で「unstash の途中の behavior」を戻すところは、drop で戻す。
- **context を引数に取る。** 原典の `StashBuffer` は作るときに context を持つが、Rust では behavior が借りる context と寿命が重なる。そこで `unstash` と `unstash_all` が context を引数に取る。
- **`ActorContext` に足した口。** `current_behavior`（`same` で始めた unstash が続ける behavior）、`on_unhandled`、`send_to_dead_letters`（behavior が止まったときの残り）。stub の context は、現在の behavior、unhandled の記録、dead letters の inbox を持つ。`StubbedActorContext::new(name)` で作った context は behavior を動かしていないので、`current_behavior` を聞くと panic する（原典の試験が渡す「呼ばれない provider」と同じ）。
- **原典が例外を投げるところ。** 溢れは classic の kernel の stash の前例に合わせ、`try_stash` が `StashOverflowError` を返し、`stash` はその文面で panic する。原典の文面（`Couldn't add [..] because stash with capacity [..] is full`）を使う。空の `head` は `None` を返す（原典は `NoSuchElementException`）。`unhandled` で始める unstash は原典の文面で panic する。
- **`T: Clone` を求めるところ。** unstash は unhandled になったメッセージを `on_unhandled` に渡すので、解釈に渡す前に複製する。`head` は所有した値を返すので複製する。`for_each`、`exists`、`contains` は貸し出したメッセージを読むので、複製は要らない。
- **まだ写さないもの。** 原典は unstash の途中の例外を `UnstashException` で包み、監督がどの behavior で失敗したかを知る。監督の束 T4 で足す。`Signal` を stash した場合の分岐も、typed の `T` が `Signal` になりえないので写していない。

### Quint の仕様と MBT

`crates/actor-typed/kernel/specs/interface/stash_buffer_contract.qnt` に、原典の `StashBufferImpl` だけから仕様を書いた。1つの action が1回の `unstash` の呼び出しで、behavior が取り出した1件目、2件目……にどう反応するか（何もしない、1件か2件 stash する、clear する、clear してから stash する）を引数で与える。こうすると、壊した版のモデルでも同じ手順を取れ、違いは状態に出る。

| 不変条件 | 中身 |
|:--|:--|
| `withinCapacity` | buffer は容量を超えない |
| `firstInFirstOut` | 取り出した順と buffer の中は、stash した順 |
| `callTakesAtMostItsStartSize` | 1回の呼び出しは、呼んだ時点の件数より多く取り出さない |
| `clearedNeverDelivered` | clear で消えたメッセージは取り出されない |

モデルの大きさは、容量 3、要求する件数 0〜4、id は 6 まで。CI の `quint verify`（quint 0.35.0、Apalache 0.62.4）は、PR では 4 段まで（手元で約 13 秒）、定期の全体では 5 段まで（約 85 秒）を調べる。壊した版の2つは、4 段までの `quint verify` で不変条件を破る。

確かめたこと（`quint` 0.32.0、各 5000 標本、10 段まで）：

- 不変条件は破れない。`stash`・`clear`・`unstash` の3つの action と、4つの反応（`stash`、`stashTwice`、`clear`、`clearThenStash`）がどれも1回以上起きる。呼び出しの中の溢れと、件数で止まって buffer に残る呼び出しも起きる。
- 壊した版の2つが不変条件を破る。`takes_what_it_stashed`（buffer が空になるまで取り出す）は `callTakesAtMostItsStartSize` を、`clear_misses_the_call`（呼び出しの中の clear が残りを消さない）は `clearedNeverDelivered` を破る。

Rust の再生（`crates/actor-typed-testkit/bundle/tests/stash_buffer_mbt_test.rs`）は、6つの run を本物の `StashBuffer` と stub の context で再生し、各段の buffer の中身、取り出した順、溢れの数を照合する。負の対照として、壊した版のモデルから作った軌跡を再生し、呼び出しの段で分かれることを確かめる。前者は、モデルが stash した 3 を取り出すのに対し、実装は `[1, 2]` で止めて 3 を残す。後者は、モデルが clear で消えたメッセージを取り出すのに対し、実装は取り出さない。

classic の `crates/actor/kernel/specs/interface/bounded_stash_contract.qnt` とは仕組みが違う。classic の `unstashAll` は stash を mailbox の先頭に戻し、溢れは古いものから dead letters へ落とす。共通の不変条件は FIFO と容量の上限で、typed は呼び出しの中で同期に解釈し、件数を呼んだ時点の大きさで抑え、入らないメッセージを拒む。

## 確かめ方

- 1本目：試験を移したコミットで、Behavior の解釈が次の behavior を捨てる版をブランチの CI で流し、`OrElseSpec` の3件が落ちることを確かめた。実装のコミットでは4件が通り、clippy、fmt、syn checker、依存の向きの検査（Cargo と ArchUnitRust）、thumbv7em の check も通った。
- 2本目：オーナーの指示（2026-12-05）で、RED のための probe ブランチは使わない。試験がずれを捕まえることは、同じ PR の負の対照（壊した版の2つのモデルの軌跡を、本物の `StashBuffer` の再生が退ける）で示し、確かめは PR の CI に任せる。
