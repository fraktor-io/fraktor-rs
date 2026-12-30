# ガーディアンと unsubscriber をアクターにする

[English](issue-2446-guardians-as-actors.md) | 日本語

状態：[#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446) の設計。1 節の 6 点と、#2480 をいつ行うか
（4.9 節）は、オーナーが決定した。決まっていないことはない。8.2 節の段階はすべて実装した。
後続の作業も済み、シャード境界はメッセージを運ばない。`boundary_turn.qnt` と
`pooled_boundary_delivery.qnt` はなくなった。以下の本文は、段階 1 より前の状態を説明している。

Pekko では、ガーディアンの `/`・`/user`・`/system` と、イベントストリームの購読を解除する
unsubscriber は、ふつうのアクターである。それぞれがメールボックスを持ち、互いにメッセージを送って、
子の監督、停止、システムの終了を進める。fraktor では、これらはメールボックスを持たないハンドルで、
その仕事は、どのスレッドからでも進められる状態機械が行っている。この文書では、これらをアクターにする
方法、アクターの停止によってシステムが終了する仕組み、作業の段階を説明する。

この文書では、次の言葉を使う。

- **セル**は、動いている 1 つのアクターに属するものをまとめたもので、メールボックス、状態、子を持つ。
  セルのないアクターは、スケジュールできない。
- **ハンドル**は、セルのない参照である。組み込みのガーディアンは、いまはハンドルである。
- **渡されたガーディアン**は、利用者が `Props` で渡す `/user` である。これは、いまもセルである。
- **手で駆動するシステム**は、自分のスレッドを持たない。`run_until_idle` などを呼び出したスレッドが、
  アクターを実行する。
- **混在するシステム**は、一部のディスパッチャーがスレッドを持ち、既定のディスパッチャーは手で駆動する。

Pekko の行番号は、Apache Pekko v2.0.0 の `9fbd2283b1cf701c90a1223bf621942c191db61f` のものである。
パスは、長い形で書いたものを除いて `actor/src/main/scala/org/apache/pekko` の下を指す。fraktor の行番号は
`71791d9549fa` のもので、パスは、長い形で書いたものを除いて `crates/actor/kernel/src/kernel` の下を指す。

## 1. オーナーの決定

次の 6 点は、以前に決めたものを残すか外すかに関わるか、利用者が気づく変化になるので、オーナーが 2026-12-24 に
決定した。どれも Pekko に合わせる。ただし 1.1 節では、fraktor の規則を当面残す。Pekko にないもののうち、承認された
とおりに残すものは、1.7 節に並べる。この文書のほかの部分は、すべて Pekko のとおりにする。

### 1.1 子ごとに渡す戦略

Pekko では、失敗した子をどうするかは親の戦略だけが決める（`actor/dungeon/FaultHandling.scala:305-325`）。
fraktor には、子ごとに戦略を渡せる公開関数が 3 つある。`ActorContext::actor_of_with_strategy`、
`WeakActorSystem::spawn_child`、`WeakActorSystem::try_spawn_child` である。Pekko に、このような関数はない。
親の戦略と渡された戦略をどう組み合わせるかは、[executor の設計](issue-234-multithread-executor.ja.md)の 11.13.4 節で
決めてあり、その規則には Lean の証明がある（`StrategySelection::select`）。

| 判断する親 | 子をどうするかを決めるもの |
| --- | --- |
| 組み込みのガーディアン、またはトップレベルのアクター | 次のうち、最初に見つかったもの。all-for-one の戦略（親のもの、渡されたものの順）、親が独自に持つ decider、渡された戦略 |
| それ以外のアクター | 渡された戦略だけ |

いまのコードは、どちらの行に当たるかを 2 つの目印で見分けている。ガーディアンにはセルがなく、トップレベルの
アクターには親がない。`/user` がセルを持つと、どちらの目印もなくなる。試作では、このために 8 件の試験が
誤った行として扱われた。

- **決定：この作業では規則を残し、どちらの行に当たるかを直接調べる**。調べるのは、「この親は組み込みの
  ガーディアンか、組み込みの `/user` の子か」である。証明済みの関数と、その試験は変えない。3 つの関数を使わない
  プログラムの動作は、Pekko と同じである。3 つの関数をなくすかどうかは、
  [#2735](https://github.com/fraktor-io/fraktor-rs/issues/2735) で決める。
- 採らなかった案：先に子ごとの戦略をなくし、Pekko と同じように、親だけが決めるようにする。公開関数が 3 つなくなり、
  本番コードの 4 ファイルと、試験の約 70 ファイルを変えることになる。

### 1.2 混在するシステム

Pekko は、既定のディスパッチャーが何であっても、組み込みのガーディアンを `pekko.actor.internal-dispatcher` で
動かす（`actor/ActorRefProvider.scala:541-606`）。混在するシステムでは、このディスパッチャーがスレッドを持つ。
新しい子を処理する `/user` が別のスレッドで動くので、`actor_of` に続けて `run_until_idle` を呼んでも、
アクターが起動し終えているとは限らなくなる。

- **決定：Pekko に合わせ、独自の規則は作らない**。すべてを 1 つのスレッドで動かしたい利用者は、Pekko が
  そのために用意している設定を使う。`pekko.actor.internal-dispatcher = "pekko.actor.default-dispatcher"` という
  別名である（`ActorSystemDispatcherSpec` の "provide a single place to override the internal dispatcher"）。
  fraktor は、いまもこの別名を解決できる。試作では、混在するシステムを手で駆動しているために、7,647 件のうち
  16 件の試験が失敗した。別名を設定すると、そのうち 15 件が通る。残りの 1 件は、internal dispatcher のスレッド
  そのものを差し替える試験なので、`/user` の仕事も自分で実行する必要がある。
- 採らなかった案：既定のディスパッチャーを手で駆動するときは、internal dispatcher も手で駆動する、という規則を作る。
  Pekko にこの規則はなく、ガーディアンが既定のディスパッチャーを待つ状態に戻る。

### 1.3 致命的な失敗

Pekko の致命的な失敗は、`OutOfMemoryError` のように、監督に渡されないエラーである
（`actor/dungeon/FaultHandling.scala:353-359`）。fraktor では、`FailureCatcher` が捕まえない panic がこれに当たる。
この節で扱うのは、そのような失敗のあともプロセスが動き続ける場合の動作である
（`pekko.jvm-exit-on-fatal-error = off`）。Pekko では、失敗したスレッドがエラーを記録し、`terminate` を呼ぶ
（`actor/ActorSystem.scala:875-924`）。システムはふつうに終了し、`postStop` と終了コールバックも実行される。

いまの fraktor の動作は、プラットフォームによって違う。

- panic を捕まえられるところでは、失敗したスレッドがふつうの終了を進め、そのあとで panic を呼び出し側に伝える
  （`executor/executor_value.rs:6519-6571`）。
- panic を捕まえられないところでは、システムへの次の呼び出しが、システムを強制的に閉じる（`:6131-6145`、`:6239`）。
  `post_stop` は実行されず、終了コールバックは捨てられる。

2 つめの動作は、直さないと決めた環境の違いとして 2 つの項目に記録してある（`480-fatal-unwind-callback.yaml` と
`971-983-cell-drop-panic.yaml`）。どちらも、外からシステムを終える方法が強制的な終了しかなかったころに
決めたものである。

- **決定：どのプラットフォームでも、Pekko に合わせる**。失敗したスレッドは、`terminate` を呼び、panic を呼び出し側に
  伝える。ガーディアンがセルを持てば、ふつうの終了は、そのスレッドがなくても進む。強制的な終了と、2 つの項目は
  なくなる。panic を捕まえられないところでも、致命的な失敗のあとに、Pekko と同じように利用者のコードが実行される。
- 採らなかった案：panic を捕まえられないところでは、強制的な終了を残す。古い状態機械のうち、この部分だけが
  約 250 行残る。

### 1.4 `when_terminated` が完了する時点

Pekko では、終了コールバックの実行が終わると、この future が完了する（`actor/ActorSystem.scala:1335-1364`）。
もうすぐ終わる実行を、誰も待たない。アクターは、停止したことを親に伝えたあとで、自分のフィールドを手放す
（`actor/dungeon/FaultHandling.scala:261-275`）。fraktor は、残っている仕事を数えていて、最後の実行と最後の
タスクが終わるまで待つ（`2446-count-of-live-work.yaml`）。

- **決定：Pekko に合わせる**。future は、最後のコールバックのあとに完了する。利用者が気づく変化は 1 つで、
  完了した時点で、プールのスレッドがまだアクターの値を drop していることがある。試作では、この変更によって
  5,623 件のうち 5 件の試験が失敗した。5 件とも、この数そのものか、そのモデルの試験である。
- 採らなかった案：完了のときも、残っている仕事の数を待つ。Pekko との違いが、利用者の気づくところに残る。

この数そのものは残る。Pekko にない 2 つの呼び出しが、この数を読むからである。システムの drop と
`terminate_and_run` である。どちらも、実行が残っているあいだは待つので、戻った時点で、アクターの値はなくなっている。
そのため、すべての実行が共有の 1 語を書き換え続け、項目も、この部分については残る（4.9 節）。

### 1.5 既定のメールボックスに上限がある場合

Pekko のガーディアンは、既定のメールボックスを使い、上限のないキューを要求する
（`actor/ActorRefProvider.scala:322-324`、`:543-552`、`actor/dungeon/Dispatch.scala:92-102`）。そのため、
`pekko.actor.default-mailbox` に上限があると、`/` が失敗し、ロガーが応答せず、`ActorSystem.create` が例外を投げる。
これは、Pekko 2.0.0 を実際に動かして確かめた。fraktor では、ガーディアンにメールボックスがないので、
いまはこのようなシステムも起動する。

公開している設定のひな形の 1 つが、これに当たる。`EmbassyProfile::dispatch_settings` は、
`pekko.actor.default-mailbox` に上限を付けている
（`crates/actor/adaptor-embassy/src/embassy_profile.rs:108-117`）。このひな形を使うシステムは、起動しなくなる。

- **決定：Pekko に合わせ、先にひな形を直す**。Pekko には、ガーディアンに影響を与えずに、アクターのキューに
  上限を付ける設定がある。既定のディスパッチャーが上限のあるキューを要求し（`mailbox-requirement`）、その長さを
  `pekko.actor.mailbox.bounded-queue-based` で決める。この設定で Pekko 2.0.0 を実際に動かすと、トップレベルの
  アクターのキューには上限があり、3 つのガーディアンのキューには上限がなかった。ロガーも上限のないキューを
  必要とするので、internal dispatcher に移す（`pekko.loggers-dispatcher`）。これらの設定は、すべて fraktor にある。
  試しにひな形を 12 行変えたところ、そのクレートの試験はすべて通った。型付きのアクターは、自分のメールボックスとして
  `pekko.actor.typed.default-mailbox` を指定している。いまのひな形は、これに上限を付けていない。変更後は、
  上限のないメールボックスをディスパッチャーが受け付けなくなるので、これにも上限を付ける必要がある。
- 採らなかった案：既定のメールボックスが何であっても、ガーディアンは、自分の要求に合うキューを使う。ほかのアクターは、
  すべてこの方法でキューを得ている。しかし Pekko は、ガーディアンにはこの方法を使わないので、新しい違いになる。

Pekko を動かして確かめる中で、いまもある別の違いが見つかった。Pekko では、どのディスパッチャーの設定も、
書かれていない項目を既定のディスパッチャーの設定から引き継ぐ（`dispatch/Dispatchers.scala:225-232`）。そのため、
internal dispatcher もキューへの要求を引き継ぎ、既定のロガーがそこで起動できるのは、
`pekko.actor.internal-dispatcher.mailbox-requirement = ""` と設定したときだけである。fraktor は、これを引き継がない
（[#2730](https://github.com/fraktor-io/fraktor-rs/issues/2730)）。引き継ぐようになったら、Embassy 用のひな形にも、
この設定が要る。

### 1.6 渡されたガーディアンと、型付きの拡張の準備

型付きのシステムは、起動の途中で receptionist を作る。この準備は、設定されたロガーの起動よりも、渡された
ガーディアンの起動よりも前に行うと、2026-12-13 に承認されている。作っている途中の receptionist を、誰も求めない
ようにするためである（`2598-preparation-before-configured-loggers.yaml`）。Pekko に、この準備はない。Pekko は、
渡されたガーディアンを、`/` や `/system` と一緒に、ほかの何よりも先に起動する
（`actor/ActorRefProvider.scala:620-628`）。

渡されたガーディアンとの順序が問題になるのは、利用者が、型付きでないガーディアンを渡し（`ActorSystem::with_guardian`）、
この準備も選んだ（`Receptionist::preparation`）システムだけである。型付きのガーディアンは、システムの起動が終わるまで
利用者の behavior を動かさないので（[#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720)）、
それまでは何も求めない。

- **決定：Pekko に合わせ、渡されたガーディアンを先に起動する**。準備は、設定されたロガーより前のままにする。
  型付きでないガーディアンが、作っている途中の receptionist を求めると、できあがるまで待つ。Pekko でも、作っている
  途中の拡張を求めると待つ（`actor/ActorSystem.scala:1208-1219`）。スレッドを待たせられないホストでは、その要求は
  失敗する。
- 採らなかった案：承認された順序を残し、渡されたガーディアンを、準備のあとに起動する。準備が失敗すると、
  ガーディアンは起動していないので、`Terminate` を処理できない。これは、#2720 の原因でもある。システムを終えるために、
  この場合のためのコードが要る。

### 1.7 参考

次の点は、Pekko のとおりなので、判断は要らない。ただし、利用者が気づくことがある。

- 渡されたガーディアンは、ロガーと拡張より先に起動する。
- 手で駆動するシステムでは、`terminate` が戻った時点で、まだ何も進んでいない。呼び出し側がシステムを駆動する。
- そのほかの変化は、5 節に並べる。

次の部分は、Pekko にない。承認されたとおりに残し、この作業では何も加えない。

| 残すもの | 承認、または残す理由 |
| --- | --- |
| 呼び出し側が、システムを駆動できること。`terminate_and_run` とシステムの drop が、終了するまで駆動すること | `item-2226-terminate-progress.yaml` |
| システムの drop が、システムを終了させ、その終了を待つこと。Rust のプロセスは、`main` が戻ると終わるためである（4.11 節） | `2399-process-ends-with-main.yaml` |
| 呼び出し側を止めて待てないところで、起動が、ロガーの返事が届くまでシステムを駆動すること | `1925.yaml` |
| 型付きの拡張の準備を、設定されたロガーより前に行うこと | `2598-preparation-before-configured-loggers.yaml` |
| システムの drop と `terminate_and_run` のために、残っている仕事を数えること（1.4 節） | `2446-count-of-live-work.yaml`。一時的な項目 |
| 既定のディスパッチャーを呼び出し側が駆動するシステムでは、終了できないときに、drop がアクターを強制的に解放すること（4.11 節） | 呼び出し側が駆動するシステムについて、承認されている。JVM だけにあるガーベジコレクターの代わりになる。この違いを書いた項目は、まだない。[#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) のうち、このような drop についての部分で加える |

最初の行と最後の行は、別の場合である。`item-2226-terminate-progress.yaml` には、最後まで進められる終了を、誰が先へ
進めるかが書いてある。既定のディスパッチャーに executor がなければ、呼び出し側である。最後の行は、誰が駆動しても
最後まで進まない終了についてのもので、いまある項目には書かれていない。

この作業のどの段階でも、`docs/pekko-differences/` の項目は増えない。なくなる項目と変わる項目は、6 節に並べる。

## 2. Pekko の動作

### 2.1 アクター

| パス | アクター | 戦略 | ディスパッチャー | 行 |
| --- | --- | --- | --- | --- |
| `/bubble-walker` | アクターではなく、送信側のスレッドでシステムメッセージを受け取る参照 | | | `actor/ActorRefProvider.scala:455-494` |
| `/` | `Guardian` | "guardian failed, shutting down system" と記録し、子を止める | internal | `:525-529`、`:545-559` |
| `/user` | `Guardian`、または渡されたもの | `pekko.actor.guardian-supervisor-strategy` | internal。渡されたものは、既定のディスパッチャーか、その `Props` が指定するもの | `:534`、`:565-591` |
| `/system` | `SystemGuardian` | 既定の戦略 | internal | `:539`、`:593-606` |
| `/system/eventStreamUnsubscriber-N` | `EventStreamUnsubscriber` | 既定の戦略 | internal | `event/EventStreamUnsubscriber.scala:35-95` |

`Guardian` が処理するメッセージは 2 つある（`actor/ActorRefProvider.scala:326-329`）。`Terminated` を受け取ると、
自分を止める。`StopChild` を受け取ると、指定された子を止める。`preRestart` は何もしないので、ガーディアンが
再起動しても、子は残る（`:332`）。

`SystemGuardian`（`:338-381`）は、終了フックの一覧を持つ。アクターは、`RegisterTerminationHook` を送って自分を
登録する。`/user` が終了すると、`SystemGuardian` は登録されたアクターすべてに `TerminationHook` を送り、それぞれが
返事をするか終了するまで待つ。そのあとで、既定のロガーを止め、自分も止まる。

internal dispatcher は、スレッドが 4〜64 本の fork-join プールで、throughput は 5 である
（`actor/src/main/resources/reference.conf:641-651`）。

### 2.2 起動

`ActorSystemImpl._start`（`actor/ActorSystem.scala:1090-1112`）は、次の順に進む。

1. スケジューラーの停止を、最初の終了コールバックとして登録する。コールバックは登録と逆の順に実行されるので、
   これは最後に実行される。
2. `provider.init`（`actor/ActorRefProvider.scala:620-628`）が、`/`、`/user`、`/system` をこの順に作り、起動する。
   `/system` には `/user` を、`/` には `/system` を watch するように伝える。
3. 設定されたロガーを起動し、返事を待つ。
4. dead letter の listener を作り、次に unsubscriber を作る。
5. システムが終了に入っていなければ、拡張を読み込む。

どこかで例外が起きると、システムを終了させ、その例外を呼び出し側に投げる。

新しいガーディアンは、親に `Supervise` を送り、自分のメールボックスで `Create` を受け取る。したがって、
渡されたガーディアンの `preStart` は、そのディスパッチャーのスレッドで実行される。ロガーがまだ起動している
途中のこともある。

### 2.3 トップレベルのアクター

`actorOf` は、子ができるところまでを、呼び出し側のスレッドで行う。名前を予約し、子を作り、`/user` に
`Supervise` を送る（`actor/dungeon/Children.scala:63-66`、`:313-351`）。`/user` は、このメッセージを処理するときに、
子を起動する。子の失敗は、システムメッセージの `Failed` として `/user` に届く。`ActorSystem.stop` は、
ふつうのメッセージの `StopChild` を送る（`actor/ActorSystem.scala:970-979`）。

メールボックスは、届いているシステムメッセージをすべて処理してから、次のふつうのメッセージを処理する
（`dispatch/Mailbox.scala:262-317`）。

### 2.4 終了

1. `terminate` は coordinated shutdown を実行し、その中で `finalTerminate` が呼ばれて、`/user` に `Terminate` を
   送る（`actor/ActorSystem.scala:1120-1148`）。
2. `/user` は子を止め、子の終了を待って、自分も終了する。`/system` は `/user` を watch しているので、`Terminated` を
   受け取る。
3. `/system` は、終了フックに問い合わせ、ロガーを止め、子とともに自分を止める。
4. `/` は `/system` を watch しているので、`Terminated` を受け取り、自分を止める。
5. `/` の親である bubble walker が、`DeathWatchNotification` を受け取り、終了を完了させる
   （`actor/ActorRefProvider.scala:464-468`、`:490`）。
6. 終了コールバックが、既定のディスパッチャーで、最後に登録したものから順に実行される
   （`actor/ActorSystem.scala:1335-1364`）。最初に登録したものが、スケジューラーを閉じる。
7. `whenTerminated` が完了する。
8. 各ディスパッチャーは、最後のアクターかタスクが終わったあとで、自分のプールを停止する。停止は、スケジューラーに
   頼んで、`shutdown-timeout` のあとに行う。スケジューラーが閉じていれば、すぐに行う
   （`dispatch/AbstractDispatcher.scala:204-218`、`:226-260`）。

これを外から進めるものはなく、残っている仕事を数えるものもない。

失敗したときも、同じ手順で終わる。`/user` か `/system` が失敗すると、`/` が記録してそれを止め、手順 3 か 4 に続く。
`/` が失敗すると、bubble walker が記録して `/` を止めるが、終了は完了しない
（[#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688)）。

## 3. いまの fraktor の動作

- 組み込みのガーディアンは、3 つともハンドルである。ガーディアン宛てのメッセージは、システム全体で 1 つの
  リストに入る。手で駆動するシステムでは、シャードの境界（`ShardBoundary`）に入る。既定のディスパッチャーの
  スレッドが 1 件ずつ取り出し、ガーディアンのコードを実行する（`executor/executor_value.rs` の
  `handle_guardian_message`、`handle_system_guardian_message`）。
- トップレベルのアクターの失敗と起動は、このリストに入るタスクである（`decide_user_failure`、
  `supervise_attached`）。
- 終了は、7 つの段階（`executor/end_stage.rs`）と 24 個のフィールド（`executor/guardian/system_lifecycle.rs`）を
  持つ状態機械である。システムへの呼び出しが終わるたびに、呼び出したスレッドが、終了を先へ進められるかを
  調べて進める（`advance_end_once`）。仕事が残っているかどうかは、システム全体の実行の記録と、残っている仕事の
  数で調べる。
- unsubscriber もハンドルである。watch、通知、debug イベントのために、それぞれ専用のリストがある
  （`executor/executor_value.rs`、`event/event_stream.rs`）。

次の部分は、すでに Pekko と同じである。ほかの部分も同じ方法で動くことが、ここから分かる。

- 渡されたガーディアンは `/` の下のセルで、その子は `Supervise` と `Failed` を、ガーディアンのメールボックスに
  送る（`install_user_guardian`）。
- dead letter の listener は、`/system` のアクターである。
- 外からの watch は、watch する側のアクターへのメッセージになる。

利用者がいま気づく違いは、`docs/pekko-differences/` の 3 つの項目に書いてある
（`2446-guardians-without-mailbox.yaml`、`2446-guardian-turn-dispatcher.yaml`、
`2446-rejected-send-to-guardian.yaml`）。残っている仕事の数についての項目が、もう 1 つある
（`2446-count-of-live-work.yaml`）。

## 4. 設計

### 4.1 ガーディアンをアクターにする

新しいモジュール `actor/actor_ref_provider/` を作る。名前は Pekko のソースファイルに合わせ、1 つのファイルに
1 つの型を置く。

| 型 | Pekko |
| --- | --- |
| `Guardian` | `LocalActorRefProvider.Guardian` |
| `SystemGuardian` | `LocalActorRefProvider.SystemGuardian` |
| `StopChild` | `StopChild` |
| `BubbleWalker` | `theOneWhoWalksTheBubblesOfSpaceTime`。#2688 で加える |

終了フックのメッセージは、すでにある（`actor/system_guardian/`）。

`Guardian` と `SystemGuardian` は `Actor` を実装し、どのアクターも使える機能だけを使う。`context.stop`、
`context.watch`、`context.sender` である。`pre_restart` は何もしないので、子は残る。ガーディアンのセルは、ほかの
アクターのセルと同じコードで作る。`/user` と `/system` は、Pekko と同じように、セルを作る前に名前を予約し、ほかから
見つけられるようになってから起動する（`actor/ActorRefProvider.scala:567-589`、`:595-604`）。宛先がガーディアンか
どうかを調べる分岐は、executor からなくなる。4.8 節の規則だけが例外である。

終了フックの一覧は、アクターへの参照を持たない小さな状態機械にして、`crates/actor/domain/src/actor/` に
置く。フックのキーの型は、型引数にする。

| 状態 | できごと | 次の状態 | 動作 |
| --- | --- | --- | --- |
| running | フックが登録された | running | そのフックを watch する |
| running | フックの登録が届いたが、送信元が dead letters である | running | 処理しない（unhandled、`actor/ActorRefProvider.scala:358`） |
| running | フックが終了した | running | そのフックを一覧から外す |
| running | `/user` が終了した | terminating | すべてのフックに問い合わせる。続きは下の行 |
| terminating | フックが返事をしたか、終了した | terminating | そのフックを一覧から外す。続きは下の行 |
| terminating | フックが 1 つも残っていない | stopped | ロガーを止め、自分を止める |
| terminating | フックの登録、または `StopChild` | terminating | 処理しない（unhandled） |

Lean で証明するのは、次の 2 点である。ガーディアンは、フックが 1 つも残っていないときに限り、ちょうど 1 回止まる。
`/user` が終了した時点で登録されているフックは、どれもちょうど 1 回問い合わせを受ける。それより前に終了したフックは、
もう登録されていない（`actor/ActorRefProvider.scala:353-356`）。

いまの動作のうち、この表にないものが 1 つある。`/system` は、フックを待っているあいだも、
`WeakActorSystem::stop_through_guardian` が `StopChild` を送った関数参照を止める
（`executor/executor_value.rs:3176-3186`）。`stop_through_guardian` は、システムを駆動しているスレッドだけが
アクターを止められたころに作られた
（[試験用プローブの設計](issue-1191-test-probe-poison-pill-from-another-thread.ja.md)）。いまは、どのスレッドからでも
アクターを止められ、`stop_through_guardian` を呼び出すのは試験だけである。段階 3 で、ガーディアンは、Pekko と同じように、
このメッセージを処理しなくなる。関数参照は、`stop_through_guardian` が、`WeakActorSystem::stop` と同じように、自分で
終わらせる。

### 4.2 起動

`try_start`（`actor/actor_system/startup.rs`）は、2.2 節の Pekko の順序に合わせる。

1. システムの値、イベントストリーム、標準出力へのロガーを、いまと同じように作る。
2. スケジューラーの停止を、最初の終了コールバックとして登録する。
3. `/`、`/user`、`/system` を作って起動し、2 つの `Watch` メッセージを送る。
4. ロガー、listener、unsubscriber、拡張は、いまと同じ順に続く。

型付きの拡張の準備は、承認されたとおり、設定されたロガーより前に行う
（`2598-preparation-before-configured-loggers.yaml`）。渡されたガーディアンは、この準備より先に起動する（1.6 節）。

いまの起動は、最後に `run_until_idle` を呼ぶ。呼び出し側がシステムを受け取った時点で、実行するものは残っていない。
Pekko では、呼び出し側が待つのはロガーだけである。毎回自分にメッセージを送るガーディアンがあると、
`run_until_idle` は戻らなくなる。そこで、手で駆動するシステムの起動は、ロガーを待つあいだだけ駆動し、残りは、
呼び出し側が最初に駆動するときに任せる。試作では、7,354 件のうち 7 件の試験が、この違いに影響を受けた。6 件は、
起動した直後の値を測る試験で、測る前にシステムを 1 回駆動する必要がある。残りの 1 件は、混在するシステムのメモリ確保の
回数を数える試験である。

### 4.3 監督

トップレベルのアクターは、2.3 節のように親へつなぐ。この処理は、すでにある。渡されたガーディアンの下に、外から
子を作るときに使っている（`executor/spawn.rs` の `try_spawn_child_from_weak`）。`actor_of` は `/user` に、
`system_actor_of` は `/system` に対して、これを使う。

いまは、次の 3 つのことを、組み込みのガーディアンにセルがないことから判断している。それぞれに名前を付ける。

- **トップレベルのアクターかどうか**。トップレベルのアクターの参照の種類は、`ActorRefKind::TopLevel` である。
  これは Pekko の `RepointableActorRef` に当たり、ログのイベントに現れる。いまのコードは、「親がない」ことから
  種類を決めている（`executor/routing.rs:550`）。これからは、呼び出し側が種類を渡す。
- **子がいつ起動するか**。`SpawnOrigin` は、2 つのことを 1 つの値で表している。起動が親を待つかどうかと、
  呼び出し側がこの子のための戦略を渡したかどうかである。親につながれたアクターは、親を待ち、自分のための戦略を
  持たない。この組み合わせを表す値がないので、2 つのフィールドに分ける。
- **ガーディアンの下に、外から子を作っているか**。システムの弱いハンドルを使うと、どのアクターの下にも子を作れる。
  組み込みのガーディアンの下では、子の起動は、そのガーディアンを待たなければならない。コードは、親にセルが
  あるかどうかではなく、親が組み込みのガーディアンかどうかを調べる。

`/` の戦略は、Pekko と同じく、記録してから止める decider である。エラーのイベントは、`LocalActorRefProvider` を
ログの発生元として、失敗したガーディアンの名前が付いたイベントより先に出る。`/user` の戦略は、設定されたもので、
`/user` の実行の中でだけ使う。

時間の幅を持つ戦略には、時計が要る。時計のないプラットフォームは、あとから時計を設定できる。そのため、時計があるかを
調べる場所は、子を加えるところのままにする。

### 4.4 アクターの停止によってシステムが終了する

coordinated shutdown は、最後に、Pekko の `finalTerminate` と同じことを行う（`actor/ActorSystem.scala:1143-1148`）。
`log-dead-letters-during-shutdown` が off なら dead letter の listener を止め、`/user` に `Terminate` を送る。
そのあとは、すべてアクターのふつうの停止である（2.4 節）。状態機械と、その段階、枝を止める順序、誰が駆動しているかの
記録は、削除する。

`terminate` より前に作ったアクターは、必ず起動し、そのあとで止められる。`Supervise` と `Terminate` は、どちらも
`/user` のメールボックスに入るシステムメッセージで、メールボックスは、これらを届いた順に処理するためである
（`dispatch/Mailbox.scala:514-520`）。いまは、リストに入れたタスクがアクターを起動する。システムの終了は、この
タスクを待たない。あとで実行されたタスクは、ガーディアンがもう止まっているので、アクターを起動せずに終わらせる
（`executor/spawn.rs:164-177`）。`/system` の下のアクターも、段階 3 からは、同じ順に処理される。

いま最後の段階で行っていることは、Pekko が行っている場所に移す。

| いま `stop_all` と `finish_termination` で行っていること | 新しい場所 |
| --- | --- |
| メールボックスを閉じ、残っているメッセージを断る | 各セルの `finish_terminate` |
| 関数参照とタイマーを終わらせる | それを持つセルの `finish_terminate` |
| スケジューラーを閉じる。致命的な終了はコールバックを捨てるので、いまは独立した手順になっている | 最初に登録した終了コールバック |
| プールを停止する | 各ディスパッチャー。最後のアクターかタスクが終わったあと |
| 境界を閉じる | 終了の完了。コールバックのあと |
| future を完了させる | bubble walker が始め、コールバックの最後に完了する |

コールバックは、2.4 節のとおり、既定のディスパッチャーで 1 つずつ実行する。手で駆動するシステムでは、呼び出し側の
リストに入るタスクになるので、システムを駆動すれば、終了は完了する。このようなシステムの実行コンテキストは、
境界からスレッドを得ることがあるが（`executor/dispatcher_execution_context.rs:293-314`）、コールバックは、
そのスレッドには渡さない。

プールを持つシステムでは、コールバックを実行する前に、既定のディスパッチャーの最後のアクターが終わっている。そのため、
プールがすでに停止していることがある。Pekko のディスパッチャーは、その場合にも対応している。

- ディスパッチャーは、自分を使っているものの数（`inhabitants`）に、アクターだけでなくタスクも入れる。タスクは、
  渡されてから終わるまで、この数に入る（`dispatch/AbstractDispatcher.scala:208-218`、`:262`）。
- この数が 0 になると、ディスパッチャーは、自分の停止を予約する（`:226-260`、`:287-305`）。
- 停止したディスパッチャーは、次のアクターかタスクのために、プールを作り直す
  （`dispatch/Dispatcher.scala:52-55`、`:135-139`）。
- コールバックが受け取るのは、プールではなく、ディスパッチャーそのものである（`actor/ActorSystem.scala:1031`、
  `:1335-1364`）。

executor のトレイトには、仕事を渡すメソッドのほかには、`shutdown` しかない
（`crates/actor/port/src/dispatcher_executor.rs:103`）。プールを作り直すのはディスパッチャーなので、これで足りる。
`LazyDispatcherExecutor` は、いまもそうしている（`dispatch/pool/lazy_dispatcher_executor.rs:333-367`）。
[#2699](https://github.com/fraktor-io/fraktor-rs/issues/2699) の修正で、既定のディスパッチャーは、pinned の場合も
同じようにプールを作り直し、システムの値がなくなったあとも、タスクを受け取るようになった。その周りには、
Pekko と違うところが 2 つある。

| いま | これから |
| --- | --- |
| システムの終了が、すべてのプールを自分で停止する（`stop_scheduler`、`executor/executor_value.rs:6431-6445`） | 各ディスパッチャーが、自分のプールを停止する。プールを強制的に停止するのは、終了できないシステムの drop だけである（4.11 節） |
| ガーディアンにセルがないので、代わりにシステムを、終了するまで既定のディスパッチャーの数に入れている（`dispatch/pool/dispatcher_pool.rs:197`） | なくなる。ガーディアンが、internal dispatcher の数に入る |

そのため、既定のディスパッチャーが fraktor の executor を使っていれば、コールバックは断られず、`when_terminated` は
完了する。

終了の完了は、`shutdown-timeout` を待たない。最後のコールバックがスケジューラーを閉じ、スケジューラーで待っていた
プールの停止は、その時点で実行される（`dispatch/AbstractDispatcher.scala:287`）。そのあとで使われたディスパッチャーは、
タスクが終わるとすぐに、自分のプールを停止する（`:245-259`）。この順序は、Pekko 2.0.0 を実際に動かして確かめた。
既定のディスパッチャーのプールが停止したあとで、終了フックが返事をするようにすると、コールバックは 2 つめのプールで
実行され、そのすぐあとに終了が完了した。段階 5 では、これと同じ試験を加える。

利用者が登録した executor は、タスクを断ることがある。Pekko では、最初のコールバックが 2 回断られ、エラーが記録され、
コールバックは 1 つも実行されず、終了は完了しない。これも、Pekko 2.0.0 を実際に動かして確かめた。fraktor も同じ動作に
する。このようなシステムの drop は、4.11 節で扱う。executor が、受け取ったタスクを実行せずに捨てたときも、同じ結果に
なる。ただし、その場合は何も記録されない。

コールバックが panic すると、それを記録し、次のコールバックを実行する（`actor/ActorSystem.scala:1354`）。そのための
コードは、すでにある（`executor/executor_value.rs:8231-8252`）。この作業のどの段階でも、利用者のコードを呼び出す関数は
増やさない。Pekko が利用者のコードの失敗を捕まえて続行するところで、そのような関数がどうしても必要になった場合は、
利用者のコードが `Result` を返す形にする。`std` のないホストでは、panic を捕まえられないためである。

`is_terminating` と `is_aborting` は、Pekko と同じく、システムのフラグとして残す
（`actor/ActorSystem.scala:1118`、`:1150-1154`）。

### 4.5 ディスパッチャーとメールボックス

組み込みのガーディアンと unsubscriber は、`pekko.actor.internal-dispatcher` で動く。渡されたガーディアンは、
いまと同じく、既定のディスパッチャーか、その `Props` が指定するディスパッチャーで動く。手で駆動するシステムには、
internal dispatcher の executor がないので、呼び出し側がこれも駆動する。

組み込みのガーディアンの `Props` は、ディスパッチャーを指定しない。Pekko は、internal dispatcher を `Props` とは別に
渡している（`actor/ActorRefProvider.scala:545-552`、`:569-587`、`:596-602`）。この違いは、利用者にも見える。
トップレベルのアクターは、親と同じディスパッチャーを使うように指定できる。どのディスパッチャーになるかは、
親の `Props` から読まれるので（`:686-689`）、internal dispatcher ではなく、既定のディスパッチャーになる。

組み込みのガーディアンは、既定のメールボックスそのものを使う（`:543`）。自分の要求に合うキューを選ぶことはしない。
要求に合うかどうかは、そのあとで調べる。この検査は、どのアクターにもある（`MailboxRequirement`）。メールボックスが
要求に合わなくても、ガーディアンを作る呼び出しは、エラーにならない。ガーディアンの `Create` が失敗し、それが親に伝わる
（`actor/dungeon/Dispatch.scala:90-102`）。既定のメールボックスに上限があるシステムが起動しないのは、このためである
（1.5 節）。渡されたガーディアンは、その `Props` が指定するメールボックスを使う
（`actor/ActorRefProvider.scala:582-585`）。

internal dispatcher は、どのホストにもある（`dispatch/dispatchers.rs:389-394`）。その executor は、次のうち最初に
見つかったものである。internal dispatcher に登録されたもの、ホストの境界が internal dispatcher のために作るもの、
既定のディスパッチャーに登録されたものの順に探す。どれもなければ、internal dispatcher のアクターは、呼び出し側の
リストに入る。throughput は 5 である（`executor/dispatcher_mailbox/plan.rs:173-194`）。ロガーは、
`pekko.loggers-dispatcher` で別のものを指定しない限り、既定のディスパッチャーで動く。起動は、ロガーの返事を待つ
（`actor/ActorRefProvider.scala:626`）。ロガーが起動するのは、`/system` がその `Supervise` を処理したあとである。
そのため、どのホストでも、起動が待っているあいだに、`/system` が実行されなければならない。

| ホストと構成 | internal dispatcher | 既定のディスパッチャー。ロガーもここで動く | `/system` を実行するもの | 起動がロガーを待つ方法 |
| --- | --- | --- | --- | --- |
| `std` か Tokio で、すべてのディスパッチャーに executor がある | 境界が作る、スレッドが 4〜64 本のプール | 自分のプール | internal dispatcher のプールのスレッド | 返事が届くか、`logger-startup-timeout` が過ぎるまで、スレッドを止めて待つ |
| `std` か Tokio で、混在する | 境界が作る、スレッドが 4〜64 本のプール | 呼び出し側のリスト | internal dispatcher のプールのスレッド | リストの実行と、スレッドを止めて待つことを、交互に繰り返す。いつまで待つかは、上の行と同じ |
| `std` か Tokio で、手で駆動する | 呼び出し側のリスト | 同じリスト | 呼び出し側 | 同上 |
| Embassy か wasm | 呼び出し側のリスト | 同じリスト | 呼び出し側 | リストを実行し、実行するものがなくなると、すぐに待つのをやめる（`1925.yaml`） |
| ほかの `no_std` のホストで、手で駆動する | 呼び出し側のリスト | 同じリスト | 呼び出し側 | 同上 |
| ほかの `no_std` のホストで、混在する | 境界が作るもの | 呼び出し側のリスト | その executor のスレッド | kernel の feature `blocking-api` が有効で、ホストに時計とシグナルがあれば、リストの実行と、スレッドを止めて待つことを、交互に繰り返す。そうでなければ、リストが空になると、すぐに待つのをやめる（`1925.yaml`） |
| ほかの `no_std` のホストで、executor がある | 境界が作るもの。なければ、既定のディスパッチャーのもの | 登録された executor | その executor のスレッド | kernel の feature `blocking-api` が有効で、ホストに時計とシグナルがあれば、スレッドを止めて待つ。そうでなければ待てないので、起動は失敗する（`1925.yaml`） |

スレッドが 1 本のホストでは、すべてが 1 つのリストに入る。このリストは、ほかの誰かがシステムを駆動するより前に、
システムの構築子が自分で実行する。そのため、起動が、誰も実行しない `/system` を待つことはない。新しいひな形（1.5 節）
では、Embassy のロガーは internal dispatcher で動くが、これも同じリストである。

いまより悪くなる場合が 1 つある。スレッドを止めて待てないホストの、混在するシステムである。いまは、呼び出し側が自分で
`/system` を実行するので、起動は成功する。これからは、別のスレッドが `/system` を実行するので、ロガーが起動する前に
リストが空になることがある。その場合、起動は失敗する。1.2 節の別名を設定すると、いまと同じように、呼び出し側が
`/system` を実行する。

ロガーの待ち方は、`/system` がセルを持つ段階 3 より前に変える。いまの起動は、呼び出し側のリストを空になるまで実行し、
そのあとは、スレッドを止めて待つだけである（`event/event_stream.rs:683-720`）。段階 3 のあとは、混在するシステムの
ロガーを、`/system` が別のスレッドで起動する。そのため、ロガーの最初の実行がリストに入るときには、もう誰もリストを
見ていないことがある。そこで、起動は、返事が届くまで、リストの実行と、スレッドを止めて待つことを、交互に繰り返す。
`ActorSystem::close` と同じ方法である（`actor/actor_system/blocking/deadline.rs:93-113`）。混在するシステムでは、
いまもこの問題が起きることがある（9 節）。そのため、この変更は、独立したコミットにする（8.1 節）。

### 4.6 unsubscriber

`EventStreamUnsubscriber` は、`/system` のアクターになる。名前は `eventStreamUnsubscriber-N` で、internal dispatcher で
動く。Pekko と同じく、3 つのメッセージを処理する（`event/EventStreamUnsubscriber.scala:39-66`）。`Register` を受け取ると
watch する。購読が残っているかを調べるメッセージを受け取り、残っていなければ watch をやめる。`Terminated` を受け取ると
購読を解除する。書き方は、dead letter の listener に合わせる（`event/dead_letter_listener.rs`）。段階 3 からは、
Pekko と同じように、どちらも `system_actor_of` で作る（`actor/ActorSystem.scala:1100`、
`event/EventStreamUnsubscriber.scala:88-90`）。

watch、通知、debug イベントのための専用のリストは、なくなる。debug イベントは、unsubscriber の実行の中で、ふつうに
発行する。イベントストリームは unsubscriber を持ち、unsubscriber は、ストリームの表を弱い参照で持つ（4.12 節）。

### 4.7 手で駆動するシステム

手で駆動するシステムのための特別な処理はない。ガーディアンのメールボックスは、ほかのメールボックスと同じように、
呼び出し側が駆動するタスクのリストに入る。

- 1 つのアクターがメッセージを処理する順序は、いまと同じく、メールボックスに入った順である。
- アクターどうしの順序は、変わることがある。いまは、呼び出し側が、タスクとタスクの間に `/user` の判断を実行する。
  これからは、その判断は `/user` の実行になり、ほかのタスクと同じように順番を待つ。
- `terminate_and_run` は `terminate` を呼び、システムが終了するか、何も進められなくなるまで駆動する。

### 4.8 作成するときに渡す戦略

コードは、1.1 節の表の 1 行目に当たるかどうかを、名前の付いた関数で調べる。調べるのは、判断する親が、`/`、`/system`、
組み込みの `/user` のどれかであるか、組み込みの `/user` のすぐ下のアクターであるかである。いまは、2 つの目印で代用している。3 つのガーディアンにはセルがなく（`executor/executor_value.rs:6904`、`:7053`）、
トップレベルのアクターのセルには親がない（`:6972`）。`/system` のすぐ下のアクターのセルには、親がある。そのため、
2 行目に当たり、これからも変わらない。渡されたガーディアンは、いまと同じく、ふつうの親として扱う。証明済みの関数は、
変えない。

### 4.9 リスト、実行の記録、残っている仕事の数のうち、残るもの

| いま | これから |
| --- | --- |
| システムのタスクのリスト | executor を持たないディスパッチャーだけが使う。どちらになるかは、ディスパッチャーごとに決まる。プールを持つディスパッチャーは、メールボックスを自分のプールに渡す。 |
| システム全体の実行の記録を、終了を先へ進めるために読む | なくなる。 |
| 同じ記録を、「この呼び出しは、このシステムのアクターの中から来たか」を調べるために読む | 呼び出し側が待とうとするときに、セルを順に調べる。それぞれのセルは、自分を実行しているスレッドを知っている（`executor/cell/activity.rs`）。 |
| 残っている仕事の数を、終了を先へ進めるために読む | なくなる。 |
| 同じ数を、future を完了させる前に読む | なくなる（1.4 節）。 |
| 同じ数を、仕事がなくなるまで待つ `terminate_and_run` が読む | 残る。「How a caller waits for the end of a system」（[#2480](issue-2480-end-waits-for-work.md)）の一部である。 |
| システムの drop は、終了の完了を待つ。完了がこの数を待つので、drop も待つことになる | 終了が完了するか、何も終了を先へ進められなくなるまで待つ（4.11 節）。そのあとで、残っている実行が終わるのを待つ。 |
| システムを呼び出すたびに、最後に終了の状態を調べる（settle） | なくなる。 |

この数は残るので、システムのすべての実行が、その 1 語を書き換え続ける。

**[#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) は、段階 6 のあとに行う**。Pekko は、
メールボックスそのものを executor に渡す。#2480 の前の fraktor の executor が受け取るのは、メールボックスの名前と実行の番号を書いた
切符だった。この作業では、切符も番号も残る。#2480 は、その両方をなくす。いまは、
何もしていないアクターにメッセージを送るたびに、メールボックスのハンドルを 1 回余分に複製しているが、それもなくなる。
オーナーは、次の変更でなくすことを条件に、この複製を認めていた。2026-12-24 に、段階 6 のあとの #2480 まで残してよいと
決定した。

この順にするのは、いまは 4 つの規則に切符と番号が要り、この作業が 4 つとも削除するからである。

| いまの規則 | なくなる段階 |
| --- | --- |
| システムの終了が、待っている実行をリストに移す。終了を駆動するものが、そこで見つけられるようにするためである | 段階 5 |
| メールボックスを閉じると、待っている実行を取り消す。残っている仕事の数が 0 になるまで、終了が待つためである | 段階 5。drop と `terminate_and_run` のための部分は残る |
| まだシステムの表にないアクターの実行は、リストに入れる。1 行目の移動が、この表をたどるためである | 段階 5 と 6 |
| 切符の番号の実行がもうないときは、リストの先頭のものを実行する。それが、ガーディアンや unsubscriber の仕事のこともある | 段階 1〜6 |

先に #2480 を行う案は、採らなかった。#2480 がこれらの規則を別の形に作り直し、段階 5 と 6 が、それをまた削除する
ことになるためである。

切符と番号は、2026-12-26 になくなった（[#105](issue-105-direct-hand-over.md)）。

残っている仕事の数もなくせるかどうかは、別の問題として
[`2480-count-of-live-work.yaml`](../pekko-differences/2480-count-of-live-work.yaml) に記録してある。JVM では、executor が終わるのを待てる
（`dispatch/ThreadPoolBuilder.scala:292`）。fraktor の executor のトレイトには、`shutdown` しかない
（`crates/actor/port/src/dispatcher_executor.rs:103`）。終了できないシステムの drop
（[`2778-drop-of-a-system.yaml`](../pekko-differences/2778-drop-of-a-system.yaml)）は、どの段階にも依存しない。

### 4.10 致命的な失敗

`FailureCatcher` が捕まえない panic は、外へ伝わる途中で 2 つのことを行う。1 つは、Pekko の `Mailbox.run` の `finally` と
同じく（`dispatch/Mailbox.scala:262-272`）、セルを返し、そのメールボックスの処理を続けられるようにすることである。
もう 1 つは、エラーを記録して `terminate` を呼ぶことである。panic が呼び出し側へ伝わる前に、終了を進めるものはない。
1 つめについては [#2610](https://github.com/fraktor-io/fraktor-rs/issues/2610) に書いてあり、同じ段階で行う。

### 4.11 システムの drop

Pekko に、これに当たるものはない。ガーベジコレクターは、システムを終了させないためである。fraktor では、システムの
最後のハンドルを drop すると、システムが終了する。手で駆動するシステムは、drop が、終了するまで駆動する。
この動作は変えない。

drop は、残っている実行が終わるのも待つ。JVM は、ディスパッチャーのスレッドが終わるまで動き続ける
（`pekko.daemonic = off`、`actor/src/main/resources/reference.conf:85-86`）。Rust のプロセスは `main` が戻ると
終わるので、代わりに drop が待つ（`2399-process-ends-with-main.yaml`）。

drop は、終了が完了するか、外から来る返事のほかに終了を先へ進めるものがなくなると、戻る
（[呼び出し側がシステムの終了を待つ方法](issue-2480-end-waits-for-work.md)）。そのため、drop が戻った時点で、
システムが終了していないことがある。次の場合である。

1. `/` が失敗した（#2688）。
2. 利用者の executor が、終了コールバックを断った（4.4 節）。
3. 終了フックが、まだ返事をしていない。
4. アクターが、外から来るものを待っている。

いまは、プールがあってもなくても、drop のあとに、このようなシステムのアクターを実行するものはない。終わっていないものは、
メモリに残る。まだ返事をしていないフックで試すと、drop は戻り、あとから届いた返事は処理されず、フックの値は最後まで
drop されなかった（9 節）。

これからの動作は、アクターを実行できるものが残っているかどうかによって違う。

| drop のあとに残るもの | 動作 |
| --- | --- |
| 手で駆動するシステム | 駆動できるものは、もうない。drop が強制的に解放する |
| 混在するシステム | 同じである。終了コールバックは呼び出し側のリストで待つが、drop のあとは、誰もこのリストを駆動しない。そのため、あとからどの返事が届いても、終了は完了しない |
| すべてのディスパッチャーに executor があり、アクターは残っていない（1 と 2 の場合） | 実行するものは残っていない。drop は、スケジューラーとプールを停止する。実行されていない終了コールバックは、実行せずに捨てる |
| すべてのディスパッチャーに executor があり、待っているアクターが残っている（3 と 4 の場合） | Pekko と同じように、スレッドは動き続ける。返事が届くと、スレッドがアクターを実行し、終了が先へ進む |

**強制的に解放する**とは、drop が、まだ開いているメールボックスをすべて閉じ、セルを手放し、プールとスケジューラーを
停止することである。`post_stop` も終了コールバックも実行されず、`when_terminated` は完了しない。実行される利用者の
コードは、`Drop` だけである。これは、誰からも参照されなくなったシステムのアクターを解放する、ガーベジコレクターの
代わりになる。オーナーは、呼び出し側が駆動するシステムについて、これを承認している。混在するシステムも、既定の
ディスパッチャーを呼び出し側が駆動するので、ここではこれに含まれる。違いを書く項目は、#2480 で加える（1.7 節）。

**スレッドが動き続ける場合**は、bubble walker が、drop のときから終了を完了させるまで、システムを強い参照で持つ。
返事が最後まで届かないシステムは、Pekko と同じように、スレッドとともにメモリに残る。`main` が戻ると、プロセスが
終わり、スレッドも一緒に終わる。

このようなシステムも強制的に解放する案は、採らなかった。メモリもスレッドも、すぐに空く。しかし、もう少しで終わる
はずだったアクターの `post_stop` が、実行されなくなる。

### 4.12 何が何への参照を持つか

JVM では、参照が循環していても、ガーベジコレクターが解放するので、害はない。Rust では、誰かが循環を切るまで、その中に
あるものがすべてメモリに残る。動いているアクターは、どれも意図してこのような循環になっている。メールボックスがセルを持ち、
セルがそのアクター自身への参照を持ち、その参照がメールボックスを持つ。循環を切る場所は 1 つである。アクターの終わりに、
メールボックスがセルを手放す（[executor の設計](issue-234-multithread-executor.ja.md)の 11.11.5 節）。
そのため、どのアクターもいつか終わるのであれば、アクターが互いに参照を持っていてもよい。

この作業では、次の参照が増えるか、変わる。

| 持つ側 | 持たれる側 | Pekko | fraktor | いつまで | 段階 |
| --- | --- | --- | --- | --- | --- |
| イベントストリーム | その unsubscriber | `event/EventStreamUnsubscriber.scala:93` | 強い参照。いまと同じ | ストリームがなくなるまで | 1 |
| unsubscriber | ストリームの表 | `event/EventStreamUnsubscriber.scala:35` | **弱い参照**。dead letter の listener と同じである（`executor/dead_letters/listener.rs:60`）。いまは強い参照である（`event/event_stream.rs:325-347`） | | 1 |
| `/system` | `/user` | `actor/ActorRefProvider.scala:338`、`:598` | 強い参照 | `/system` が終わるまで | 3 |
| `/user` | 自分を watch している `/system` | `actor/ActorRefProvider.scala:624` | 強い参照。watch しているアクターは、どれもこの形で持つ | `/user` が終わるまで | 3 |
| `/system` | それぞれの終了フック | `actor/ActorRefProvider.scala:343` | 強い参照 | フックが返事をするか、終了するまで | 3 |
| `/` | 親の bubble walker | `actor/ActorRefProvider.scala:551` | 強い参照 | `/` が終わるまで | 4 |
| bubble walker | `/` | `actor/ActorRefProvider.scala:466` | 持たない。`/` が失敗したか終わったことを知らせるメッセージに、参照が入っている | | 4 |
| bubble walker | 自分が終了を完了させるシステム | `actor/ActorRefProvider.scala:464-468` | **弱い参照**。スレッドが動き続ける場合は、最後のハンドルの drop のときから、強い参照になる（4.11 節） | 終了が完了するまで | 4。drop については 5 |
| 終了コールバック | 既定のディスパッチャー | `actor/ActorSystem.scala:1031` | 強い参照 | 最後のコールバックが終わるか、drop がコールバックを捨てるまで（4.11 節） | 5 |

強制的な解放（4.11 節）は、残っている循環をすべて切る。メールボックスを閉じ、セルとコールバックを手放すためである。

これらはどれも、ロックを持っているあいだには drop しない。利用者のコードも、ロックを持っているあいだには実行しない。
セル、フック、コールバックは、ロックを持って表から外し、ロックを放してから drop する。bubble walker は、ロックを持って
自分の状態を取り出し、ロックを放してから、終了を完了させる。完了させると、それを待っているものが動き出すためである。

メモリに何も残らないことは、`Weak` を強い参照に戻せなくなることを調べる試験で確かめる。段階 1 では、システムが終了した
あとの、ストリームの表を調べる。段階 3 と 4 では、システムが終了したあとの、ガーディアンを調べる。段階 5 では、スレッドを
持つシステムの終了フックが、drop のあとで返事をする場合を調べる。終了が先へ進み、コールバックが実行され、メモリに何も
残らないことを確かめる。強制的な解放の試験は、それを加える #2480 の部分で作る。この試験は、どの段階でも通り続ける。

## 5. 利用者が気づく変化

| # | いま | これから（Pekko と同じ） |
| --- | --- | --- |
| 1 | 既定のディスパッチャーのスレッドがすべてブロックしているあいだ、トップレベルのアクターの失敗の処理、`ActorSystem::stop`、終了が待たされる。 | 待たされずに進む。終了コールバックだけは、このディスパッチャーを待つ。 |
| 2 | 失敗の処理は、それより先にガーディアンに届いたふつうのメッセージを待つ。 | システムメッセージが先に処理される。 |
| 3 | ガーディアンへの送信を executor が 2 回断ると、エラーが 1 件記録される。 | 2 件記録される。2 件目には、ガーディアンのパスが付く。 |
| 4 | `terminate` の直後の `actor_of` は失敗する。 | `/user` が `Terminate` を処理するまでは、受け付けられる。そのアクターのインスタンスは作られない。 |
| 5 | `terminate` の直前に作ったアクターは、起動しないことがある。手で駆動するシステムでは、まったく起動しない。 | インスタンスが作られ、起動し、停止する。 |
| 6 | 手で駆動するシステムでは、停止したトップレベルのアクターの名前が、同じ呼び出しの中で使えるようになる。 | `/user` が次に実行されたあとで、使えるようになる。 |
| 7 | 既定のメールボックスに上限があるシステムが、起動する。 | 起動しない。 |
| 8 | 渡されたガーディアンは、拡張のあとに起動する。 | ロガーより先に起動する。 |
| 9 | `/` が止まると、`/system` の枝が終わってから、`/user` の枝が止まり始める。 | 両方が同時に停止を伝えられる。手で駆動するシステムでは、2 つの枝の停止が交互に進む。 |
| 10 | panic を捕まえられないところでは、致命的な失敗のあとに、`post_stop` も終了コールバックも実行されない。 | 実行される（1.3 節）。 |
| 11 | panic を捕まえられるところでは、致命的な失敗の panic が呼び出し側に届いた時点で、システムは終了している。 | `terminate` が呼ばれていて、システムは、そのあとふつうに終了する。 |
| 12 | 誰かが `Terminated` を複製し、ふつうのメッセージとして `/user` に送ると、`/user` は `UnhandledMessage` を発行する。 | そのメッセージを捨てる。待っていない `Terminated` を受け取ったアクターは、どれもこう動く（`actor/dungeon/DeathWatch.scala:82-94`）。 |
| 13 | 渡されたガーディアンが失敗しても、そのためにシステムが終了することは、イベントで知らされない（[#2687](https://github.com/fraktor-io/fraktor-rs/issues/2687)）。 | どのガーディアンについても、`/` が記録する。 |
| 14 | システムの終了は、まだ実行中の `WeakActorSystem::on_termination` のコールバックを待つ。Pekko に、この関数はない。 | システムが終了した時点で、コールバックがまだ実行中のことがある。アクターの値の drop と同じである（1.4 節）。この関数の説明には、いまは待つと書いてあるので（`actor/actor_system/weak_actor_system.rs:688-695`）、説明も変える。 |
| 15 | 終了コールバックは、システムを終了させるスレッドが自分で実行するので、executor に断られることがない。 | コールバックは、既定のディスパッチャーのタスクになる。その executor が最初のコールバックを 2 回断ると、エラーが記録され、コールバックは 1 つも実行されず、`when_terminated` は完了しない（4.4 節）。 |
| 16 | 終了できないシステムを drop すると、そのアクターを実行するものはなくなり、アクターの値がメモリに残る。Pekko に、このような drop はない。 | すべてのディスパッチャーに executor があれば、スレッドは動き続け、返事が届くと、システムが終了する。そうでなければ、アクターの値も drop される（4.11 節）。 |
| 17 | スレッドを止めて待てないホストでも、混在するシステムの起動は成功する。呼び出し側が `/system` を実行するためである。Pekko に、このようなホストはない。 | 別のスレッドが `/system` を実行するので、起動が失敗することがある（4.5 節）。1.2 節の別名を設定すれば、失敗しない。 |

4 と 5 は、internal dispatcher のただ 1 つのスレッドをブロックした状態で、15 は、既定のディスパッチャーの executor が
タスクを断る状態で、Pekko 2.0.0 を実際に動かして確かめた。5 については、起動したアクターの数も数えた（9 節）。

## 6. なくなるもの

`executor/executor_value.rs` からなくなるものは、次のとおりである。

- `handle_guardian_message`、`handle_system_guardian_message`、`tell_guardian`、`decide_user_failure`、
  `inline_decide`、`enqueue_user_failure`、`supervise_attached`、`/user` の watch のコマンド。約 600 行。
- unsubscriber のための処理。約 210 行。
- `begin_termination`、`advance_end_once`、`enter_end_stage`、`gather_runs`、`close_routes`、`finish_termination`、
  `stop_all`、`mark_fatal` と、これらが呼び出すもの。約 820 行。

ファイルごとなくなるものは、`executor/end_stage.rs`、`executor/settle_attention.rs`、
`executor/guardian/user_guardian_sender_generation.rs`、`executor/guardian/user_guardian_watch_delivery.rs` である。
`executor/guardian/system_lifecycle.rs` も、大部分がなくなる。

呼び出し側が駆動するタスクのうち、7 種類がなくなる。ガーディアンへのメッセージ、トップレベルのアクターの失敗、
2 種類の `Supervise`、unsubscriber の 3 種類である。

いまのシャードの境界には、2 つの役割がある。システムにプラットフォームのサービスを渡すことと、ガーディアン宛ての
メッセージを運ぶことである。2 つめの役割は、この作業でなくなる。これをトレイトから外すには、試験とアダプターにある
約 70 の実装をすべて変えることになるので、あとの作業に分ける。

この作業に関わる `docs/pekko-differences/` の項目は、次のようになる。

| 項目 | どうなるか |
| --- | --- |
| `2446-guardians-without-mailbox.yaml`、`2446-guardian-turn-dispatcher.yaml`、`2446-rejected-send-to-guardian.yaml` | 最後のガーディアンがアクターになる段階 4 で、なくなる |
| `2446-count-of-live-work.yaml` | 何が終了を先へ進めるかについての部分と、完了についての部分は、段階 5 でなくなる。drop と `terminate_and_run` についての部分は残り、そのあとは #2480 を指す |
| `480-fatal-unwind-callback.yaml`、`971-983-cell-drop-panic.yaml` | 段階 7 でなくなる |
| `336-no-std-catcher.yaml`、`737-no-std-fatal-panic.yaml` | 残る。致命的な失敗のあと、システムへの次の呼び出しがシステムを終了させる、という記述が、段階 7 で変わる |
| `2440-actor-table-per-system.yaml` | 残る。名前が予約されないアクターについての記述は、渡されたガーディアンの分が段階 2 で、dead letter の listener の分が段階 3 でなくなる（4.1 節、4.6 節） |
| `2574-references-without-a-cell.yaml` | ガーディアンについての部分は、段階 4 でなくなる。別のシステムのアクターについての部分は残る |
| `2525.yaml` | イベントストリームについての部分は、段階 1 でなくなる |
| `2598-preparation-before-configured-loggers.yaml` | 残る。渡されたガーディアンについての記述が、段階 8 で変わる |
| `2598-unprepared-classic-no-wait-host.yaml` | 残る。作っている途中の拡張を、渡されたガーディアンが求める場合を、段階 8 で書き加える（1.6 節） |
| `2598-typed-extension-reentry.yaml`、`2480-runnable-one-run.yaml`、`2399-process-ends-with-main.yaml` | 変わらない |
| `item-2226-terminate-progress.yaml` | 残る。内部のタスク、プールのリスト、フックの返事についての記述が、段階 5 と 6 で変わる |
| `635.yaml` | 残る。境界で待っている配送についての記述は、あとの作業でなくなる（8.2 節） |
| `1925.yaml` | 残る。スレッドを止めて待てないホストの、混在するシステムの場合を、段階 3 で書き加える（4.5 節） |

## 7. 検証

### 7.1 Pekko の spec

| spec | 状態 | 関係する作業 |
| --- | --- | --- |
| `ActorSystemDispatcherSpec`、7 ケース | 未移植（[#22](https://github.com/fraktor-io/fraktor-rs/issues/22)） | ガーディアンのディスパッチャーについての 3 ケースを、`/user` の段階で移植する |
| `LocalActorRefProviderSpec`、8 ケース | 移植済み | 通り続けること。そのうちの 1 ケースでは、4 つのタスクが、同じトップレベルのアクターを同時に作る |
| `ActorSystemSpec`、20 ケース | 移植済み | 通り続けること |
| `EventStreamSpec`、18 ケース | 移植済み | 通り続けること。5 ケースが unsubscriber についてのもの |
| `CoordinatedShutdownSpec`、31 ケースと、`LoggerSpec` の "drain logger queue on system.terminate" | 移植済み | 終了の順序 |
| `LoggingReceiveSpec`、9 ケース | 移植済み | `/user` が子について発行するイベント |
| `SupervisorSpec`、`SupervisorHierarchySpec`、`ActorLifeCycleSpec`、`DeathWatchSpec`、合わせて 52 ケース | 移植済み | 監督と停止の全般 |
| 型付きの `ActorSystemSpec`、`GuardianStartupSpec`、`AdapterSpec`、`OnSignalSpec`、合わせて 37 ケース | 移植済み | 渡されたガーディアンと、その起動 |

次の 3 つの試験を、先に書く。既定のディスパッチャーのスレッドをすべてブロックし、試験の対象になるアクターは、
3 つめのディスパッチャーで動かす。

- トップレベルのアクターが失敗し、`/user` がそれを再起動する。
- `ActorSystem::stop` が、トップレベルのアクターを止める。
- `actor_of` がアクターを作り、そのアクターが起動する。

`main` では、3 つとも時間切れになる。試作では、3 つとも通る。

4 つめの試験は、5 節の 5 についてのもので、Pekko の spec に、これに当たるものはない。`terminate` の直前にアクターを
作る。アクターのインスタンスが作られ、`pre_start` と `post_stop` が、この順に実行されなければならない。

- 手で駆動するシステムでは、2 つの呼び出しの間に、何も実行されない。`main` では、アクターはまったく起動しない。
- プールを持つシステムでは、`/user` に停止が伝わるまで、internal dispatcher のただ 1 つのスレッドをブロックしておく。
  こうすると、`Supervise` と `Terminate` の両方がメールボックスで待ち、その順序で結果が決まる。これを 100 のシステムで
  繰り返す。`main` では、`/user` の下のアクターの一部が、起動しない（9 節）。スレッドをブロックしない試験は、偶然に
  通ることがある。

`/user` の下のアクターについての部分は段階 2 で、`/system` の下のアクターについての部分は段階 3 で加える。

### 7.2 契約と実装を別のモデルに分ける

この作業と #2688 が新しく作るか変えるモデルは、2 つに分ける。種類は、[モデルの種類](spec-kind.ja.md)で決めたものである。

- **契約**（`// spec-kind: interface`）は、外から見えるものだけを扱う。`pub` の型、トレイト、メソッドで、利用者が
  実装する公開のトレイトも含む。それらについて Pekko が約束していることを書く。再生には、公開 API だけを使う。
- **実装**（`// spec-kind: impl`）は、公開していないものだけを扱う。セル、メールボックス、ディスパッチャー、
  ガーディアンどうしのメッセージである。契約を import し、不変条件 `refines` で、実装のどの遷移も、契約の遷移で
  あるか、利用者から見えるものを何も変えないことを示す。
- 2 つの部分の間に、公開していないトレイトがある場合は、そのトレイトにもモデルを作る（`// spec-kind: boundary`）。
  トレイトを実装する側は、それぞれこのモデルと照らし合わせて検査する。使う側は、このモデルに書いてあることだけを
  前提にする。

契約は、同じ部分の Rust のコードを読む前に、Pekko の spec を見ながら書く。契約の再生が失敗したら、Rust のコードを
Scala のコードと照らし合わせる。Rust のコードが誤っていれば、直す。そうでなければ、オーナーに尋ねる。再生を
通すために契約を緩めることはしない。Pekko との違いを契約に書くのは、オーナーが承認したときだけで、`CAUTION` を
付けて書く。1 節の決定には、`CAUTION` は要らない。1.1 節の 3 つの関数を扱う契約が、この作業にはないためである。
1.7 節の表にある、承認された違いには、この作業の契約がそれを扱うときに、`CAUTION` を付ける。Pekko に対応するものが
まったくないときは、契約の先頭にそう書く（[モデルの種類](spec-kind.ja.md)の 1.1 節）。

| 対象 | 契約 | 扱うもの | もとにするもの |
| --- | --- | --- | --- |
| システムの終了 | `system_termination.qnt`。すでにあり、#2688 で書き直す | `ActorSystem::terminate`、`when_terminated`、`register_on_termination`、最後のハンドルの drop、終了フックのメッセージ | `ActorSystemSpec`（`actor/ActorSystemSpec.scala:215-289`、`:303-351`）、`LoggerSpec`（`event/LoggerSpec.scala:190-206`） |
| `/user` による監督 | `user_guardian_supervision.qnt` と `guardian_strategy.qnt`。すでにある | 設定された `/user` の戦略、ガーディアンがほかのメッセージを受け取ったときの動作 | `ActorSystemSpec`（`actor/ActorSystemSpec.scala:331-337`、`:353-392`）、`LocalActorRefProviderSpec`（`actor/LocalActorRefProviderSpec.scala:69-106`） |
| トップレベルのアクターの作成と停止 | `top_level_attach.qnt`。すでにあり、段階 2 の前に書き直す | `ActorSystem::actor_of`、`actor_of_named`、`stop` | `ActorSystemSpec`（`actor/ActorSystemSpec.scala:291-329`、`:394-411`）、`LocalActorRefProviderSpec`（`actor/LocalActorRefProviderSpec.scala:131-199`） |
| システムの起動 | 新しい `system_start_contract.qnt`。段階 2 で作り、起動の順序は段階 8 で加える | `ActorSystem` の構築子。ガーディアンを渡す場合と渡さない場合 | `ActorSystemDispatcherSpec`（`actor/ActorSystemDispatcherSpec.scala:105-168`）、`ExtensionSpec`（`actor/ExtensionSpec.scala:100-175`）、型付きの `GuardianStartupSpec` |
| unsubscriber | 新しい `event_stream_unsubscriber_contract.qnt`。段階 1 で作る | `EventStream::subscribe`、`unsubscribe`、`unsubscribe_all`、`init_unsubscriber` | `EventStreamSpec`（`event/EventStreamSpec.scala:320-452`） |
| アクターの木の停止 | 新しい `actor_termination_contract.qnt`（[#1687](https://github.com/fraktor-io/fraktor-rs/issues/1687)）。段階 2 の前に作る | `ActorContext::stop`、`Actor` のコールバック、`Terminated` | `ActorLifeCycleSpec`、`SupervisorHierarchySpec`、`DeathWatchSpec` |
| pinned の既定のディスパッチャー | `default_pinned_dispatcher.qnt`。すでにあり、段階 2 の前に書き直す | このディスパッチャーのアクターは、dead letter の listener も含めて、それぞれ自分のスレッドを持つ | スレッドについては、`DispatchersSpec`（`actor/dispatch/DispatchersSpec.scala:257-263`）。既定のディスパッチャーを pinned にする spec はないので、ほかはソースをもとにする（`dispatch/Dispatchers.scala:375-406`） |
| ホストのサービス | `boundary_close.qnt`。すでにあり、段階 2 の前に書き直す | 公開のトレイト `ShardBoundary`。`close` は、コールバックのあとに 1 回だけ呼ばれ、それが panic しても、システムは終了する | Pekko に対応するものはない。`635.yaml` と、トレイトの説明をもとにする |
| アクターと関数参照の停止の通知 | `termination_callback_end.qnt`。すでにあり、段階 5 の前に書き直す | `WeakActorSystem::on_termination` | Pekko に対応するものはない。関数の説明をもとにする（`actor/actor_system/weak_actor_system.rs:670-695`） |
| 致命的な失敗 | `fatal_delivery.qnt`。すでにあり、段階 7 の前に書き直す | `FailureCatcher` が捕まえない panic | spec はない。ソースをもとにする（`actor/ActorSystem.scala:875-924`） |
| 拡張 | `extension_registry.qnt`。すでにあり、段階 8 の前に書き直す | `ActorSystem::register_extension`、`extension`、`has_extension` と、型付きのもの | `ExtensionSpec`（`actor/ExtensionSpec.scala:71-98`）、型付きの `ExtensionsSpec` |

終了フックを扱う spec は、Pekko にない。1 行目の契約のうち、この部分だけは、ソースをもとに書く
（`actor/ActorRefProvider.scala:338-381`）。致命的な失敗の契約では、段階 7 まで、1.3 節の 2 つの項目に `CAUTION` を
付ける。

| 契約 | 実装 |
| --- | --- |
| システムの終了 | 段階 3 で作る新しい `system_guardian.qnt` が、終了フックと、ガーディアンが順に止まる流れを扱う。段階 5 で作る新しい `termination_callbacks.qnt` が、既定のディスパッチャーのタスクになったコールバックと、そのために作り直すプールを扱う。bubble walker には別のモデルがあり、#2688 で加える |
| `/user` による監督、トップレベルのアクターの作成と停止 | セルの一般のモデル。`/user` だけの特別な処理は、もうない |
| システムの起動 | 新しい `system_start.qnt`。段階 2 で作る |
| unsubscriber | `event_stream_unsubscriber.qnt`。書き直す |
| アクターの木の停止 | `actor_termination.qnt` から、メールボックスのないガーディアンについての部分を除いたもの |
| pinned の既定のディスパッチャー | `dispatcher_pool_slots.qnt`。すでにある |
| ホストのサービス | なし。`boundary_turn.qnt` は、8.2 節の「あとの作業」でなくなった。境界に残るのは `close` だけである |
| アクターと関数参照の停止の通知 | `termination_drive_handoff.qnt`。段階 5 まで使う |
| 致命的な失敗 | 段階 7 までは `fatal_stop_unwind.qnt`。そのあとは、セルの一般のモデル |
| 拡張 | 新しい `extension_creation.qnt` |

間に入る公開していないトレイトは、1 つある。メールボックスを持たずにシステムメッセージを受け取るものを表す。
bubble walker がこれを実装する。関数参照は、すでに実装している。このモデルには、どのメッセージが、どのスレッドで
届くかと、終わったあとは何も届かないことを書く。

変える予定のないモデルは、この作業では分けない。

### 7.3 いまあるモデル

次のモデルは、対象になるものがなくなるので、なくなる。括弧の中は、`mbt-replays/` の登録の数である。

| 段階 | モデル | 書いてあること |
| --- | --- | --- |
| 1 | `unsubscriber_turn_order.qnt`（2）、`unsubscriber_delivery_order.qnt`（2） | unsubscriber の番 |
| 3 | `guardian_stop.qnt`（2） | メールボックスのないガーディアン。`system_guardian.qnt` に置き換わる |
| 5 の前 | `dispatcher_tickets.qnt`（3） | リストのための切符。[#105](https://github.com/fraktor-io/fraktor-rs/issues/105) のあとは、同じ規則が `dispatcher_direct_run.qnt` にある。その再生に足りないのは、`ledger/mbt-targets/bug-1564.json` の手順だけである。モデルをなくす前に、これを加える（9 節） |
| 5 | `run_end_attention.qnt`（2）、`termination_drive_handoff.qnt`（2） | settle と、終了の駆動 |
| 6 | `reserved_end_waits.qnt`（2） | 実行の記録 |
| 7 | `fatal_stop_unwind.qnt`（2） | 強制的な終了 |
| あとの作業 | `boundary_turn.qnt`（2）、`pooled_boundary_delivery.qnt`（2）。どちらもなくなった | 境界がメッセージを運ぶ仕組みと、それが使っていたリスト |

次の表のモデルの種類は `interface` だが、いまは内部の状態も書いてある。利用者が起こせて、結果を見られるものは、契約に
移し、公開 API を使って再生する。ほかのものは、種類が `impl` のモデルに移す（[モデルの種類](spec-kind.ja.md)の 3.3 節）。
これは、再生を移すときに行う（8.1 節）。モデルをなくす前に、そのモデルで確かめていることを、すべて別の場所で
確かめられるようにする。

| モデル | 利用者に見えるもの | 内部のもの | ファイル |
| --- | --- | --- | --- |
| `default_pinned_dispatcher.qnt` | 独立した契約。アクターごとにスレッドがあることと、アクターが止まるか、作れなかったときに、その executor を停止することを扱う | スロットの番号：`dispatcher_pool_slots.qnt` | 残る |
| `actor_system_scope_termination.qnt` | 「システムの終了」。最後のハンドルが drop された時点で、システムは終了している | なし。あとの作業から、境界で待つメッセージはない | 段階 2 の前になくなる |
| `boundary_close.qnt` | 独立した契約 | なし。あとの作業から、境界で待つメッセージはない | 残る |
| `parallel_executor_lifecycle.qnt` | 「システムの終了」。システムの終了は、まだ実行中のアクターを待つ。コールバックの順序と、遅れた登録を断ることも扱う。[#2711](https://github.com/fraktor-io/fraktor-rs/pull/2711) のメールボックスの契約。アクターは 1 度に 1 つのメッセージを処理し、アクターどうしは独立している。公開 API を使う試験。止まりかけているアクターが、止まった子の代わりを作れないときも、ほかのアクターは作れる | 実行：`mailbox_scheduling.qnt`。呼び出し側のスレッドで動くアクターのロック：`calling_thread_dispatch.qnt`。誰が終了を駆動するか：`termination_drive_handoff.qnt`。settle と、致命的な失敗の状態：段階 5 と 7 まで、Lean の証明が残る。トップレベルのアクターの失敗が、実行の終わりを待つ仕組み：段階 2 で削除するので、移さない | 段階 2 の前になくなる |
| `termination_callback_end.qnt` | `on_termination` には、独立した契約。`register_on_termination` には「システムの終了」。panic するコールバックも扱う | コールバックの実行中は、終了が予約されていること：`termination_drive_handoff.qnt` | 残る |
| `fatal_delivery.qnt`、`fatal_delivery_contexts.qnt` | 「致命的な失敗」。利用者が起こせる状況も扱う。入れ子のシステム、`terminate` の途中の失敗、フックを待っているあいだの失敗、catcher のないシステムである | 失敗の印と、そのあとも続く停止：`fatal_stop_unwind.qnt` | 1 つめは残る。2 つめは、段階 7 の前に、1 つめの中に入れる |
| `extension_registry.qnt` | 独立した契約。起動の順序は「システムの起動」に移す | 誰が拡張を作り、誰が待ち、何が待っているものを起こすか：新しい `extension_creation.qnt` | 残る |

3 列目のモデルのうち、すでにあるものには、これらの規則がもう書いてある。そのため、そこへ移すものはない。凍結されている
`dispatcher_pool_slots.qnt`、`calling_thread_dispatch.qnt`、`fatal_stop_unwind.qnt`（下の表を参照）も、このために変える
必要はない。

Lean の 3 つの証明（`TerminationSettle`、`FatalDelivery`、`CallingThreadLock`）と、その対象の Rust のファイルは、もとに
なるモデルとして `parallel_executor_lifecycle.qnt` を挙げている。このモデルを削除するコミットで、これらの記述も
直す。

そのあとは、どの段階でも、`default_pinned_dispatcher.qnt`、`boundary_close.qnt`、`extension_registry.qnt` を
変えることはない。

次のモデルは、段階とともに変わる。「凍結」は、`mbt-replays/frozen-fixtures.lock` に載っている登録の数である。凍結された
登録の再生は、その段階より前に、`quint-connect` へ移す（8.1 節）。

| モデル | 種類 | 登録 | 凍結 | 段階 | 変わること |
| --- | --- | --- | --- | --- | --- |
| `event_stream_unsubscriber.qnt`、`event_stream_init.qnt` | impl | 4 | 0 | 1 | unsubscriber がメールボックスを持つ |
| `top_level_attach.qnt` | interface | 5 | 5 | 2 | `terminate` の前後に作ったアクターの動作（5 節の 4 と 5） |
| `actor_creation.qnt` | impl | 2 | 0 | 2 | 子を作っている途中に、ほかから止められる親は、`/user` である。ほかから `/user` の下に作った子は、`/user` が起動するまで待つようになる |
| `actor_termination.qnt`、`actor_termination_tests.qnt` | impl | 5 | 5 | 2〜5 | メールボックスのないガーディアンがなくなる。#1687 が先 |
| `termination_callback_end.qnt` | interface | 5 | 5 | 5 | システムの終了が、`on_termination` のコールバックを待たなくなる（5 節の 14） |
| `function_ref_end.qnt` | impl | 2 | 0 | 5 | システムの終了が、1 つの遷移ではなくなる |
| `balancing_notice.qnt` | impl | 2 | 0 | 5 | 終了が、通知を待たなくなる |
| `pool_drain_idle.qnt` | impl | 2 | 0 | 5 | `PoolDrainDecision` の入力（7.4 節） |
| `system_end_waits.qnt` | impl | 2 | 0 | 5 | 待つものが減る |
| `dispatcher_lifecycle.qnt` | impl | 4 | 2 | 5 | システムの終了は、スケジューラーを閉じるだけで、executor を停止しなくなる。実際のシステムを使う再生は、これに合わせる。遷移 `terminate` は、1 つのディスパッチャーだけを動かす再生が使うもので、それからは、プールを停止する drop を表す（4.11 節）。そのため、凍結された登録のトレースは変わらず、その再生は移さなくてよい |
| `mailbox_scheduling.qnt` | impl | 2 | 0 | 5 | メールボックスを外から閉じるのは、システムの drop だけになる |
| `dispatcher_direct_run.qnt` | impl | 2 | 0 | 5〜7 | 終了が実行を移さなくなる。ガーディアンの番が、リストに入らなくなる。システムを外から閉じるのは、drop だけになる |
| `dispatcher_pool_slots.qnt` | impl | 2 | 2 | 6 | スロットのために切符を残さなくなる |
| `fatal_delivery.qnt` | interface | 2 | 2 | 7 | システムがふつうに終了する（1.3 節） |
| `actor_liveness.qnt` | impl | 3 | 0 | 7 | 強制的な終了によって、実行中のアクターが切り離されることがなくなる |

ほかに 4 つのモデルで、コメントだけが変わる。`supervisor_hierarchy_stress.qnt`、`scheduler_close_order.qnt`、
`dispatcher_creation.qnt`、`dispatcher_execution_context.qnt` である。`guardian_delivery_contract.qnt` では、`/` が
自分の順番を持つ。ほかのガーディアンの失敗は、そのガーディアンの順番のあとで `/` が記録し、すでに止まり始めた
ガーディアンへの `Kill` はメールボックスで待つ。
`dispatcher_creation.qnt` の遷移 `terminate` は、段階 5 からは、終了できないシステムの drop を表す。
`dispatcher_execution_context.qnt` には、システムが終了するまで、1 つの executor がすべてのタスクを実行すると書いてある。
既定のロガーが同じディスパッチャーで動いていて、その executor は停止しないので、これは段階 5 のあとも変わらない。
システムが終了したあとは、ディスパッチャーが自分でその executor を停止する。再生は、次のタスクを渡す前に、この停止を
待つ必要がある。

次のモデルは変えない。ほかの動作が変わっていないことを、これらの再生で確かめる。#2688 と、段階 2 と 5 の前の
作業が変えたあとの `system_termination.qnt`、#2688 が変えたあとの `custom_guardian.qnt`、
`guardian_strategy.qnt`、`user_guardian_supervision.qnt`、`escalate_supervision.qnt`、
`actor_system_lifecycle_status.qnt`、`terminate_from_receive.qnt`、`selection_anchor.qnt`、
`dispatcher_inheritance.qnt`、`named_execution_context.qnt`、`unstarted_queue.qnt`、`mailbox_closing_queue.qnt`、
`death_watch.qnt`、および、ガーディアンと終了についての型付きの 4 つのモデルである。再生のいくつかは、状態を見る前に、
システムをもう 1 回駆動する必要がある。

`system_termination.qnt` を変えずに済むのは、失敗した `/` の下の 2 つの枝がどの順に止まってもよいことを、#2688 が
このモデルに書く場合だけである。いまのモデルには、`/system` の枝が先に終わると書いてある（5 節の 9）。
`custom_guardian.qnt` は、いまも、この順番を決めていない。

### 7.4 Lean

- 新しく作るもの：終了フックの状態機械。
- 変えないもの：`StrategySelection::select`。
- 変えるもの：`PoolDrainDecision`。段階、リスト、終了の駆動についての入力がなくなる。
- なくなるもの：settle の判断（`TerminationSettleDecision`）と、致命的な失敗のあとの配送の判断
  （`FatalDeliveryState`）。

## 8. 作業の段階

作業は、8 ポイント以下の単位に分ける。8.1 節の準備と、8.2 節の段階である。どの単位も、それだけで完結させ、ビルドと
試験が通る 1 つのコミットにする。契約を加える単位は、2 つのコミットに分け、契約とその再生を先にする。同じアクターに
ついて、古い処理と新しい処理を並べて残すことは、どの単位でもしない。

これを、5 つの Pull Request で `main` に入れる。関係のある Issue は、コミットを分けた 1 つの Pull Request にまとめ、
rebase でマージすることを、オーナーが 2026-12-24 に決定した。8 ポイントの上限は、それぞれの単位に当てはめる。
まとめ方の案は、次のとおりである。

| Pull Request | 含む作業 | 閉じる Issue | ポイント |
| --- | --- | --- | --- |
| 1. システムの終了 | #2688。終了の契約と bubble walker を含む。そのあとで、この契約に書き加える `actor_system_scope_termination.qnt` と `parallel_executor_lifecycle.qnt` の再生 | #2688 | 7 と、#2688 の分 |
| 2. `/user` の前の準備 | 準備の表の最初の 5 つと、`top_level_attach.qnt`、`default_pinned_dispatcher.qnt`、`boundary_close.qnt` の再生 | #1687 | 31 |
| 3. unsubscriber、`/user`、`/system` | 段階 1〜3 と、段階 3 の前に行う、起動の待ち方の変更 | #2611、#2687 | 23 |
| 4. `/`、システムの終了、ディスパッチャー | 段階 4〜6、#2608、段階 5 と 6 の前に移す再生 | #2608、#2649、#2709 | 26 と、#2608 の分 |
| 5. 致命的な失敗と起動 | 段階 7 と 8、その前に移す再生、シャードの境界についてのあとの作業 | #2446、#2610 | 27 |

### 8.1 ガーディアンの前に行う作業

互いに依存しないので、順序は自由である。どれも、単独で役に立つ。

| 準備 | どの段階の前か | ポイント |
| --- | --- | --- |
| **試験が封筒を手に入れる方法を変える**。34 件の試験は、ガーディアンにメッセージを送り、それを境界で捕まえて、封筒を手に入れている | 2 | 2 |
| **試験が、結果を見る前にシステムを駆動する**。51 件の試験は、`/user` の起動や判断が済むこと、または名前が空くことを、同じ呼び出しの中で期待している。混在するシステムには、1.2 節の別名を設定する | 2 | 3 |
| **`SpawnOrigin` を 2 つの値に分ける**。4.3 節で調べることに名前を付ける | 2 | 3 |
| **Embassy 用の設定のひな形**で、ディスパッチャーの要求を使ってアクターに上限を付ける（1.5 節） | 2 | 2 |
| **アクターの木の契約に、独立したモデルを作る**（#1687） | 2 | 8 |
| **起動が、ロガーを待つあいだ、呼び出し側のリストの実行と、スレッドを止めて待つことを、交互に繰り返す**（4.5 節） | 3 | 2 |

7.3 節のほかの凍結されたモデルの再生は、10 の単位に分けて移す。大きさは、合わせて 39 ポイントである。種類が
`interface` のモデルでは、同じ単位の中で、Pekko の spec をもとに契約を書き、内部のものを、種類が `impl` のモデルに移す。

| モデル | どの段階の前か | ポイント |
| --- | --- | --- |
| `top_level_attach.qnt` | 2 | 5 |
| `default_pinned_dispatcher.qnt` | 2 | 5 |
| `actor_system_scope_termination.qnt`。なくなる | 2 | 2 |
| `boundary_close.qnt` | 2 | 3 |
| `parallel_executor_lifecycle.qnt`。なくなる。#2711 が先 | 2 | 5 |
| `termination_callback_end.qnt` | 5 | 3 |
| `dispatcher_tickets.qnt`。なくなる。`bug-1564.json` の手順は、`dispatcher_direct_run.qnt` の再生に移す | 5 | 3 |
| `dispatcher_pool_slots.qnt` | 6 | 2 |
| `fatal_delivery.qnt` と `fatal_delivery_contexts.qnt` | 7 | 3 |
| `extension_registry.qnt` | 8 | 8 |

次の Issue も、先に終わらせる。

- [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688) は、bubble walker を加えるので、段階 4 の前に終わらせる。
  その終了の契約は、段階 2 の前に終わらせる。`actor_system_scope_termination.qnt` と `parallel_executor_lifecycle.qnt` の
  再生を移すときに、この契約に書き加えるためである。
- [#2722](https://github.com/fraktor-io/fraktor-rs/issues/2722) は、段階 2 の前に終わらせる。`SupervisorStrategy.stop` を
  設定した型付きのガーディアンが失敗すると、Pekko では、ガーディアンが自分で止まり、coordinated shutdown が実行される
  （`rethrowTypedFailure = false`、`actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:319`）。
  `/` に失敗は伝わらない。いまの fraktor では、`/` に失敗が伝わる。このまま段階 2 に進むと、`/` は、この失敗について、
  Pekko にないイベントを記録するようになる。どちらの動作も、Pekko 2.0.0 と fraktor を実際に動かして確かめた。
- [#2608](https://github.com/fraktor-io/fraktor-rs/issues/2608) は、段階 5 の前に終わらせる。coordinated shutdown は、
  fraktor では既定のディスパッチャーで動き、Pekko では internal dispatcher で動く
  （`actor/CoordinatedShutdown.scala:715-717`）。このままだと、ガーディアンがどう動いても、`terminate` は、ブロックして
  いる既定のディスパッチャーを待つ。
- [#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720) は、段階 8 の前に終わらせる。Pekko の
  `GuardianStartupBehavior` と同じように、型付きのガーディアンの behavior を、システムの起動が終わるまで待たせる
  ものである。

この作業に要る修正のうち、次の 2 つは、すでに `main` にある。

- [#2686](https://github.com/fraktor-io/fraktor-rs/issues/2686) の修正
  （[#2719](https://github.com/fraktor-io/fraktor-rs/pull/2719)）。渡された `/user` を持つシステムは、どの場合にも
  終了するようになった。段階 2 のあとは、すべてのシステムがそのようなシステムになる。
- [#2699](https://github.com/fraktor-io/fraktor-rs/issues/2699) の修正
  （[#2756](https://github.com/fraktor-io/fraktor-rs/pull/2756)）。既定のディスパッチャーは、タスクがいつ渡されても、
  システムの値がなくなったあとでも、それを実行するようになった。段階 5 からは、終了コールバックが、そのようなタスクに
  なる。このディスパッチャーは、最後のアクターが終わったあとで、これを受け取る（4.4 節）。

### 8.2 ガーディアンの作業

| 段階 | 内容 | なくなるもの | ポイント |
| --- | --- | --- | --- |
| 1. unsubscriber | `/system` のアクターにする。いまの dead letter の listener と同じ形 | 専用のリストと処理、`unsubscriber_turn_order.qnt`、`unsubscriber_delivery_order.qnt` | 5 |
| 2. `/user` | internal dispatcher で動くセルを持たせる。渡されたガーディアンのための処理を、すべてのシステムで使う | ハンドルのための処理、`/user` の枝についての終了の段階。試しに削除すると、14 ファイルで 953 行減り、134 行増えた | 8 |
| 3. `/system` | セルを持たせ、終了フックの状態機械と、その証明を加える | フックと `/system` の枝についての段階、`guardian_stop.qnt` | 8 |
| 4. `/` | bubble walker の下のセルにする。終了の完了は、bubble walker が始める | root についての段階 | 5 |
| 5. アクターの停止による終了 | コールバックと完了を、bubble walker から始める。それぞれのセルが、自分の後片付けをし、各ディスパッチャーが、自分のプールを停止する。スレッドを持つシステムは、drop のあとも動き続ける（4.11 節） | 終了の駆動、settle、条件としての残りの仕事の数、`termination_drive_handoff.qnt`、`run_end_attention.qnt` | 8 |
| 6. ディスパッチャー | executor を持つものは、メールボックスを executor に渡す。持たないものだけがリストを使う | システム全体の実行の記録、`reserved_end_waits.qnt` | 5 |
| 7. 致命的な失敗 | `terminate` を呼ぶ。[#2610](https://github.com/fraktor-io/fraktor-rs/issues/2610) と一緒に行う | 強制的な終了、`fatal_stop_unwind.qnt` | 5 |
| 8. 起動 | 渡されたガーディアンを、ほかの 2 つと一緒に起動する | 起動の最後に行う駆動 | 3 |

段階 1〜6 は、この順に行う。それぞれの段階には、ほかに次のものが要る。

| 段階 | 要るもの |
| --- | --- |
| 2 | #2722、#2688 の終了の契約、#1687、8.1 節の準備のうち 4 つと、再生のうち 5 つ |
| 3 | 起動の待ち方の変更（8.1 節） |
| 4 | #2688 の bubble walker |
| 5 | #2608、`termination_callback_end.qnt` と `dispatcher_tickets.qnt` の再生 |
| 6 | `dispatcher_pool_slots.qnt` の再生 |
| 7 | 段階 5 と、致命的な失敗の 2 つのモデルの再生 |
| 8 | 段階 4、#2720、`extension_registry.qnt` の再生 |

段階 2 では、`/system`、`/`、終了の完了のために、状態機械を残す。状態機械は、いま渡されたガーディアンについて行っている
のと同じように、`/user` のセルが終わるのを待つ。失敗した `/user` をどうするかは、どの `/user` についても `/` のハンドルが
決め、4.3 節のイベントを記録する。いまは、渡されたガーディアンについては、何も記録しない（#2687）。このイベントが
出ることを前提にした試験は 16 件あり、`escalate_supervision.qnt` の再生も含まれる。

段階 3 と 4 の間では、`/user` と `/system` は、`/` のハンドルの下のセルになる。この期間だけのために書くコードはない。
いまの渡された `/user` も、このようなセルである。それがハンドルに求める処理は、すべてある。

- ハンドルの下に加える処理（`install_system_actor`、`executor/spawn.rs:429`）と、起動する処理（`point_child`、`:901`）
- 失敗したときに判断する処理（`inline_decide`、`executor/executor_value.rs:7049`）
- 止まったあとに続ける処理（`guardian_stopped`、`:3009`）と、その枝が終わったかどうかを調べる処理
  （`branch_complete`、`:6199`）

段階 3 では、`/system` にも、同じ処理を使う。ハンドルだけに要る処理は、段階 4 で削除する。

段階 5 では、2 つのモデルを、再生とともに削除する。モデルは、対象のコードがないと再生できない。そのため、すべてを
1 つのコミットで削除する。変更は 1,500 行を超える。

段階 6 のあとの作業で、シャードの境界のトレイトから、メッセージを運ぶ仕組みを外す。8 ポイントである。
`boundary_turn.qnt` と `pooled_boundary_delivery.qnt` も、ここで削除する。この作業は済んでいる。

### 8.3 ほかの Issue との関係

| Issue | この作業との関係 |
| --- | --- |
| [#2611](https://github.com/fraktor-io/fraktor-rs/issues/2611)、システムが終了するときに `/user` を待っているメッセージ | 段階 2 と 3 で解決する。その受け入れ条件を、そこで試験にする |
| [#2574](https://github.com/fraktor-io/fraktor-rs/issues/2574)、動いているガーディアンが終了済みと判定される | ガーディアンについての部分は、段階 2〜4 で解決する |
| [#2649](https://github.com/fraktor-io/fraktor-rs/issues/2649)、ガーディアン宛ての封筒が、先に送ったものを追い越す | 段階 4 で解決する。ガーディアン宛てのものが、境界に残らなくなるため |
| [#2687](https://github.com/fraktor-io/fraktor-rs/issues/2687)、渡されたガーディアンが失敗したことを知らせるイベントがない | 段階 2 で解決する。そのあとは、どのガーディアンについても `/` が記録するため |
| [#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720)、渡されたガーディアンを持つシステムが、起動に失敗すると終了しない | 段階 8 の前に終わらせる（8.1 節） |
| [#2722](https://github.com/fraktor-io/fraktor-rs/issues/2722)、型付きのガーディアンが自分で止まると、coordinated shutdown が実行されない | 段階 2 の前に終わらせる（8.1 節） |
| [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688)、`/` が失敗しても、終了が完了する | その契約は段階 2 の前に、bubble walker は段階 4 の前に終わらせる（8.1 節） |
| [#1687](https://github.com/fraktor-io/fraktor-rs/issues/1687)、アクターの木の停止についての契約 | 段階 2 の前に終わらせる（8.1 節） |
| [#2709](https://github.com/fraktor-io/fraktor-rs/issues/2709)、終了コールバックが、呼び出し側のスレッドで実行される | 段階 5 で、Pekko と同じく、既定のディスパッチャーで実行するようになる。#2709 が先に入れば、段階 5 で変えるのは、誰がコールバックを始めるかだけになる |
| [#2721](https://github.com/fraktor-io/fraktor-rs/issues/2721)、起動しない子の関数参照があると、システムが終了しない | この作業とは独立している。段階 5 のあとは、終了がそのような参照を待たなくなる。ただし、それを watch しているアクターに知らせることは、別に必要である |
| [#2725](https://github.com/fraktor-io/fraktor-rs/issues/2725)、システムが終了に入っていても、ライブラリの拡張が作られる | この作業とは独立している。段階 8 でも、この確認を残す（2.2 節） |
| [#2630](https://github.com/fraktor-io/fraktor-rs/issues/2630)、executor がタスクを実行せずに捨てると、ディスパッチャーを使っているものの数が減る | この作業とは独立している。`dispatcher_lifecycle.qnt` で、この Issue は数え方を変え、段階 5 は、何が executor を停止するかを変える |
| [#2525](https://github.com/fraktor-io/fraktor-rs/issues/2525)、debug イベントの文言 | イベントストリームについての部分は、段階 1 で行う |
| [#94](https://github.com/fraktor-io/fraktor-rs/issues/94)、実行のたびに行う記録 | プールを持つシステムについては、段階 6 で解決する |
| [#2608](https://github.com/fraktor-io/fraktor-rs/issues/2608)、coordinated shutdown が既定のディスパッチャーで動く | 段階 5 の前に終わらせる（8.1 節） |
| [#2583](https://github.com/fraktor-io/fraktor-rs/issues/2583)、終了を先へ進めた呼び出しを記録する | 段階 5 のあとは、記録するものがない |
| [#2524](https://github.com/fraktor-io/fraktor-rs/issues/2524)、`ActorEventBus` の unsubscriber | 段階 1 と同じ形で作る |
| [#2440](https://github.com/fraktor-io/fraktor-rs/issues/2440)、子をそれぞれの親が持つ | 先に終わらせる必要はない。この作業のあとは、どの親もセルを持つので、簡単になる |
| [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)、メールボックスを executor のタスクにする | オーナーの決定により、段階 6 のあとに行う。どちらも `dispatcher_direct_run.qnt` を変えることと、段階 1〜6 が、切符の要る 4 つの規則を削除することが理由である（4.9 節）。終了できないシステムの drop についての部分は、どの段階にも依存せず、1.7 節で挙げた項目を加える |
| [#2730](https://github.com/fraktor-io/fraktor-rs/issues/2730)、ディスパッチャーが、既定のディスパッチャーの要求を引き継がない | この作業とは独立している。これが入ると、Embassy 用の設定のひな形に、設定がもう 1 つ要る（1.5 節） |
| [#2735](https://github.com/fraktor-io/fraktor-rs/issues/2735)、子ごとの戦略をなくすかどうか | この作業とは独立している（1.1 節）。3 つの関数をなくせば、4.8 節で調べることも要らなくなる |

## 9. 試作で測ったこと

試作では、組み込みの `/user` を internal dispatcher で動くセルにし、`/` と `/system` はハンドルのまま残した。試作の
コードは捨てる。土台にしたのは、`main` のコミット `224a2d6209c0` に
[#2686](https://github.com/fraktor-io/fraktor-rs/issues/2686) の修正を加えたものである。この修正は、そのときはまだ
`main` に入っていなかった。
kernel、アクターのクレート、試験キット、型付きのクレートの試験をすべて実行した。最初の 2 つは、
モデルの再生も含む。7,647 件のうち、7,461 件が通った。残りの 186 件が失敗した原因は、次のとおりである。

| 原因 | 件数 | 対応 |
| --- | --- | --- |
| `/user` の起動や判断が済むこと、または名前が空くことに、`/user` の実行が要る | 51 | 試験が、先にシステムを駆動する |
| 封筒を境界で捕まえている | 34 | 試験が、別の方法で手に入れる |
| システムの終了。試作では、古い状態機械に任せたままにした | 26 | 段階 2〜5 |
| イベント "guardian failed, shutting down system" が出ない | 16 | `/` の戦略が記録する |
| 混在するシステムである | 16 | 別名を設定する |
| `terminate` の直後の `actor_of` が受け付けられる | 14 | Pekko のとおり（5 節の 4） |
| 1.1 節の表の、誤った行として扱われる | 8 | 4.8 節 |
| 試験が、ハンドルのリストを読んでいる | 7 | リストとともになくなる |
| ログのイベントに現れる参照の種類が違う | 5 | 4.3 節 |
| 時間の幅を持つ戦略が、時計がないために、`/user` の起動で失敗する | 4 | 4.3 節 |
| その他 | 5 | 4.1 節、4.3 節、4.7 節、5 節 |

設計を見直す必要がある原因は、なかった。#2686 の修正を加えずに、それより前のコミット `71639ff2c18f` を土台にしたときは、
7,622 件のうち 221 件が通らなかった。そのうち 43 件は、上の土台では失敗しない。どれも、システムの終了についての試験である。
逆に、別の 8 件が通らなくなった。この 8 件の原因は、追加の実行で確かめた。

- 6 件では、試験の準備が、実際のシステムと同じように `/user` を起動するようになった。試験を始める前にその起動を
  実行しておくと、通る。
- 1 件は、混在するシステムの試験である。別名を設定すると、通る。
- 1 件は、アクターが、タイマーのメッセージを処理したあとに `stop` で止まることを期待している。試作では、`/user` が先に
  実行され、アクターを止める（4.7 節）。`stop` の前にシステムを駆動すると、通る。

この試作を使って、次のことも試した。最初の 3 つは同じ土台で、残りの 2 つは `71639ff2c18f` の土台で実行した。

| 試したこと | 件数 | 結果 |
| --- | --- | --- |
| 既定のディスパッチャーのスレッドをすべてブロックする（7.1 節） | 3 | `main`（`a33a53e784bf`）では 0 件、試作では 3 件が通る |
| 混在するシステムの試験に、別名を設定する | 16 | 15 件が通る |
| 200 のシステムのそれぞれで、`terminate` の直前にアクターを 1 つ作る（7.1 節） | 3 | 下の表のとおり |
| 終了の完了が、残っている実行を待たない | 5,623 | 新たに 5 件が失敗する。すべて、残っている仕事の数そのものについての試験である |
| 起動の最後に、システムを駆動しない | 7,354 | 新たに 7 件が失敗する。6 件は起動した直後の値を測る試験で、1 件は混在するシステムのメモリ確保の回数を数える試験である |

3 つめでは、アクターのインスタンスが作られ、起動し、停止したシステムを数えた。プールのスレッドは、それぞれ 8 本である。

| 200 のアクター | Pekko 2.0.0 | `main`（`71791d9549fa`） | 試作 |
| --- | --- | --- | --- |
| `/user` の下。プールを持つシステム | 200 | 159〜200 | 200 |
| `/system` の下。プールを持つシステム | 200 | 189〜200 | 190〜200。試作の `/system` は、まだハンドルである |
| `/user` の下。手で駆動するシステム | 対応するものがない | 0 | 200 |
| `/system` の下。手で駆動するシステム | 対応するものがない | 0 | 200 |

プールを持つシステムは、`main` で 11 回、試作で 21 回実行した。`main` の 11 回のうち 7 回では、`/user` の下のアクターが
すべて起動した。そこで、順序を固定して、もう一度試した。どちらのプールもスレッドを 1 本にし、`terminate` が戻るまで、
両方のスレッドをブロックしておく。100 のシステムで試すことを、11 回繰り返した結果は、次のとおりである。

| 100 のアクター | `main`（`71791d9549fa`） | 試作 |
| --- | --- | --- |
| `/user` の下 | 74〜91 | 100 |
| `/system` の下 | 100 | 100 |

さらに 5 つのことを、試作を使わずに、`main` で試した。最初の 1 つは `a33a53e784bf` で、ほかは `c043910605bc` で
実行した。2 つめの起動は、`71791d9549fa` でも失敗した。4 つめの結果も、`71791d9549fa` で同じだった。

| 試したこと | 結果 |
| --- | --- |
| Embassy 用の設定のひな形で、アクターのキューの上限を、ディスパッチャーの要求を使って付ける（1.5 節） | そのクレートの 17 件の試験は、すべて通る。1 件は、新しいメールボックスの名前に合わせて直した |
| 混在するシステムを起動する。ロガーは internal dispatcher で動き、返事は、既定のディスパッチャーのアクターが 0.2 秒後に行う（4.5 節） | 2 秒の時間切れになり、起動は失敗する。リストの実行と、スレッドを止めて待つことを、交互に繰り返すようにすると、0.2 秒で起動する |
| 既定のロガーがプールで動くシステムを、feature `blocking-api` のない kernel で起動する（4.5 節） | `1925.yaml` に書いてあるとおり、起動はすぐに失敗する。この feature があれば、成功する |
| 終了フックが返事をしていないシステムを drop する。手で駆動する場合、混在する場合、既定のディスパッチャーがプールを持つ場合を試した（4.11 節） | 3 つとも、drop はすぐに戻り、フックの値はメモリに残る。あとから届いた返事は、処理されない |
| `dispatcher_direct_run.qnt` の再生に、`bug-1564.json` の手順を加える（7.3 節） | 実際のコードは、モデルのとおりに動く。直す前の誤りをモデルに入れると、断られた送信側が新しい実行を取り消す遷移で、再生が失敗する |

アクターの作成と停止の速さは、測っていない。段階 2 で、変更の前後にこのベンチマークを実行する。

## 10. 採らなかった案

- **ハンドルのまま残し、その仕事だけを internal dispatcher に移す**。5 節の 1 は解決するが、ほかはどれも解決しない。
  終了には、状態機械が要るままである。
- **`/` か `/system` から始める**。2 つのハンドルの下にある `/user` のセルは、いまの渡されたガーディアンと同じ形である。
  そのため、`/user` から始めれば、ほかの 2 つのために新しいコードを書かずに済む。逆の順にすると、`/user` のハンドルが、
  セルを持つ親にメッセージを送ることになり、そのためのコードは、あとで捨てることになる。
- **子をそれぞれの親が持つようになるまで待つ（[#2440](https://github.com/fraktor-io/fraktor-rs/issues/2440)）**。
  [#2583](https://github.com/fraktor-io/fraktor-rs/issues/2583) は、この順序を想定している。試作では、共有の表のままでも、
  セルを持つガーディアンが動いた。先にガーディアンをアクターにすれば、どの親もセルを持つので、#2440 は簡単になる。

## 11. 受け入れ条件との対応

| #2446 の受け入れ条件 | 節 |
| --- | --- |
| 設計が、起動、監督、終了フック、終了を扱い、作業を 8 ポイント以下に分けている | 4.1〜4.4、8 |
| 利用者がガーディアンを渡さないとき、root、`/system`、`/user` は、メールボックスを持ち、internal dispatcher で動くアクターである | 4.1、4.5 |
| 利用者が渡したガーディアンは、既定のディスパッチャーか、その `Props` が指定するもので動く | 4.5 |
| ガーディアン宛てのシステムメッセージは、ふつうのメッセージより先に処理される | 4.1、5 |
| `terminate` の直前に `actor_of` で作ったアクターは、起動してから、終了によって止められる（2026-12-24 に追加） | 4.4、5（5 番）、7.1、7.3 |
| unsubscriber は、internal dispatcher で動く `/system` のアクターである | 4.6 |
| 既定のディスパッチャーのスレッドがすべてブロックしているあいだも、失敗が処理され、`stop` が実行される | 4.5、7.1 |
| 作成するときに渡す戦略の規則は、そのまま残すか、オーナーの承認を得て変える | 1.1、4.8 |
| ガーディアンの停止によってシステムが終了し、プールを持つシステムには、リストも実行の記録も要らない | 4.4、4.9 |
| 手で駆動するシステムは、アクターごとのメッセージの順序を保つ | 4.7 |
| `docs/pekko-differences/` の項目を削除する | 6。ガーディアンについての 3 つの項目は、削除する。残っている仕事の数についての項目は、drop と `terminate_and_run` についての部分が残り、#2480 を指すようになる |
