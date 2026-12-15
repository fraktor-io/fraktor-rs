# #1225 EventStream のログの設定を複数の文脈から同時に変える

[English](./issue-1225-event-stream-logging-guard.md) | 日本語

対象：[#1225](https://github.com/fraktor-io/fraktor-rs/issues/1225)（#256 のコメント 7190615529 からの切り出し）。原典は Pekko v2.0.0 の `actor/src/main/scala/org/apache/pekko/event/Logging.scala`（`LoggingBus`）と `EventStream.scala`。

## 1. いまの形と、同時に呼んだときに起きること

| 操作 | main の形 | 同時に呼んだとき |
|---|---|---|
| `init_unsubscriber` | 確かめる・入れるを `setup` の1つの lock で行う（#462、PR #549） | 成功は1つ。`event_stream_init.qnt` と `concurrent_init_unsubscriber_succeeds_for_exactly_one_caller` で確かめ済み。この issue では変えない |
| `set_log_level` | 前の level を読む（lock）→ 購読を足し引きする（lock なし）→ level を保存する（lock） | 2つの呼び出しが同じ前の level から差分を計算し、後から保存した level と購読がずれる。例：Warning から、一方は Debug へ、もう一方は Error へ。結果は level が Error なのに Info と Debug を購読したまま |
| `start_unhandled_message_forwarder` | 確かめる（lock）→ 印を付ける（別の lock） | 両方が確かめを通り、forwarder が2つ立つ。`UnhandledMessage` 1件が `Debug` 2件になる |

`set_log_level` の全体を `setup` の lock で囲む形は取れない。subscribe の先の `register_with_unsubscriber` が `setup` を取り直すので、同じ lock に再入して止まる（#256 のコメントの指摘）。

## 2. 原典の形

- `LoggingBus.setLogLevel` は、本体の全体を `guard`（`ReentrantLock`）の中で行う。`loggers` と `_logLevel` は `guard` で守り、unsubscriber の状態（`initiallySubscribedOrUnsubscriber`）は別の `AtomicReference` にある。subscribe は `guard` を取らない。
- `ReentrantLock` なので、持っているスレッドは入り直せる。`FunctionRef` の `!` は呼び手のスレッドで handler を呼ぶので、subscribe が出す Debug を受けた `FunctionRef` が `setLogLevel` を呼ぶと、同じスレッドの再入として通る。ほかのスレッドは待つ。
- `startDefaultLoggers` は、各 logger の購読を済ませてから、`guard` の中で `loggers` と `_logLevel` をまとめて書く。
- `UnhandledMessageForwarder` は `systemActorOf(..., "UnhandledMessageForwarder")` で立てる。2回目は名前の重複で断られ（`InvalidActorNameException` を無視）、forwarder は1つになる。

## 3. 設計

### 3.1 再入できる guard（`event/reentrant_guard.rs`）

`ReentrantGuard` は、持ち主の文脈と深さを持つ guard である。値は守らず、相互排除だけを受け持つ（原典の `guard` と同じ）。守る値は、これまでどおり `setup` の短い lock の中に置く。こうすると、内側の呼び出しが外側の変えている値を `&mut` で二重に借りることがない。

- 文脈は `ExecutionHost::context_id`（std ではスレッド）で名指す。host が名指さないときは、`GatedExecutor::declared_context` と同じく boundary の `reentry_context_id` を使う。`usize::MAX` は「文脈なし」として扱う。
- 空いていれば、呼び手の文脈を持ち主にして深さを 1 にする。持ち主と同じ文脈なら深さを足して通す。別の文脈なら、空くまで待つ。待つ側は回らずに、execution host の待ちの信号（`ExecutionHost::new_wait_signal`）で眠る。断られたことと待ち手としての登録は、持ち主が出るときと同じ lock の中で行うので、その間に持ち主が出ても起こし損ねない。持ち主は最後の entry を出るときに、待ち手をすべて起こす（`BlockingBoundedQueue` の送り手の待ちと同じ形）。回って待つと、持ち主より優先度の高い割り込みやタスクが待ち手になったとき、持ち主が二度と進めない（PR #1345 の Cursor Bugbot の指摘）。
- host が呼び手を止められない（`new_wait_signal` が `None`）ときに別の文脈が guard を持っていたら、待てば回るしかないので、何が起きたかを書いた panic にする。系の permit が D5 で別の文脈の使用を断るのと同じ扱いである。
- 持たれているのに呼び手が文脈を名指せないときは、自分の再入か別の文脈かを見分けられない。待てば自分を待ち続けることがあるので、何が起きたかを書いた panic にする。kernel の `sync::lock` が D5 で「re-entrant or concurrent use」を panic にするのと同じ扱いである。
- `Entered` を落とすたびに深さを 1 減らし、0 になったら持ち主を外す。panic で巻き戻っても外れる。

置き場所は `event` の private なモジュールにした。いまの利用者は `EventStream` だけで、`sync` に置くと親での再エクスポートが要る（再エクスポートは後で決める方針）。`event_stream` の子にすると、`event` が `event_stream` から再エクスポートしているので module-wiring の規則（末端モジュールの直属親だけが再エクスポートできる）に反する。ほかでも要るようになったら `sync` へ移す。

### 3.2 `EventStream` の変更

- `logging_guard: Arc<ReentrantGuard>` を足す。clone は共有する。
- `set_log_level`：guard に入る → `logging_setup()` で level と loggers を読む → `level_changes(previous, level)` の順に購読を足し引きする → level を保存する → guard を出る。`level_changes` は原典の2つの for と同じく、足すものを先に、引くものを後に並べる（main は level ごとに足す・引くを交互に見ていた。1回の呼び出しでは足す level と引く level は重ならないので、購読の結果は同じで、出る Debug の順だけが原典に揃う）。
- `start_default_loggers`：購読を済ませてから、guard の中で loggers と level をまとめて書く（原典の順）。main は loggers を最初に書いていた。
- `start_unhandled_message_forwarder`：確かめると印を付けるを `setup` の1つの lock で行う。
- lock の順序：guard → `setup`（短く）・bus の表（短く）。`setup` や bus の表を持ったまま guard を取る経路は無い。subscribe は guard を取らないので、guard を持ったまま subscribe を呼んでも止まらない。

公開のシグネチャは変えない。足した関数（`logging_setup`、`change_logger_subscriptions`、`context`、`level_changes`）は private である。

### 3.3 原典との差

残らない。同じ文脈の再入は通り、別の文脈は待つ。文脈を名指せない host で guard が持たれているときの panic は、原典には無い状況（スレッドを持たない host）に限る。

## 4. #256（5a、permit を待つ形）との境目

- この変更は 5a を待たない。`EventStream` の操作は、いまでも複数のスレッドから呼べる（`concurrent_init_unsubscriber_succeeds_for_exactly_one_caller` がそうしている）。guard は系の permit と関わらない。並行の試験も、系の permit を取らない範囲（`set_log_level`、`start_unhandled_message_forwarder`）で書ける。
- 5a で見ること：guard の中で呼ぶ subscribe と unsubscribe は、boundary への post（`BoundaryGate::post`。待たない）と、購読者への tell をする。5a のあとも、guard を持ったまま permit を待つ経路を作らないこと。permit を持つアクターが `set_log_level` で guard を待ち、guard を持つ側が permit を待つと、止まる。tell は mailbox に積むだけで permit を取らない（`ActorRef::tell` → `send_message`）ので、いまは経路が無い。
- 5b（`BlockingBoundedQueue`）で見ること：`pushTimeOut > 0` の bounded mailbox への tell は待つ。原典でも `guard` を持ったまま待つが、待ちは `pushTimeOut` で終わる。

## 5. 確かめ方

- Quint：`crates/fraktor-actor/specs/event_stream_logging.qnt`（新規。原典の `LoggingBus` だけから書いた）。2つの文脈、深さ 2 まで、forwarder を立てる呼び手 2つ。
  - 不変条件：`otherContextsWait`（呼び出しが進んでいる文脈は1つまで）、`guardMatchesCalls`（持ち主と深さが進行中の呼び出しと合う）、`noSelfWait`（持ち主は自分を待たない）、`loggersFollowTheLevel`（呼び出しが無く、入れ子が起きていなければ、購読は保存した level が受ける level と一致）、`oneForwarder`。
  - 入れ子の呼び出しのあとの購読は、原典も約束しない（外側が、内側より前に計算した差分を続ける）。そのため `loggersFollowTheLevel` は入れ子の無い trace に限る。
  - 負の対照：(i) guard なしの読む・足し引き・保存（main の形）、(ii) 持ち主が入り直せない guard（`spin::Mutex` で囲んだ形）、(iii) forwarder の確かめると印を2つの lock に分けた形（main の形）。どれも `invariant` を破る。
- Rust の再生：`event_stream_logging_mbt_test.rs`。2つの文脈は、driver が guard に文脈を直接名指して1スレッドで回す。比べる状態は、ストリームのふるまいから読む（各 level の event を1件ずつ publish して logger に届いた level、`UnhandledMessage` 1件が変わった `Debug` の数、保存した level、持ち主が断られたか）。負の対照の3つは、それぞれ名指した差（購読と level、`stuck`、forwarder の数）で退けられる。
- 並行の試験（`event_stream_test.rs`）：8スレッドで `set_log_level` を同時に呼び、購読が保存した level と一致すること。8スレッドで forwarder を同時に立て、1つになること。`FunctionRef` の handler の中から `set_log_level` を呼び、外側の呼び出しが止まらずに終わること（別スレッドで回し、10秒で失敗にする）。guard の単体の試験（`reentrant_guard_test.rs`）。

## 6. この issue で扱わないこと

- `start_unsubscriber` は、確かめる（lock）→ handle を作る → `install_unsubscriber_once` の順で、同時に呼ぶと負けた側の handle が残る。原典の `EventStreamUnsubscriber.start` も呼ぶたびにアクターを立て、負けたアクターは残る。原典と同じなので変えない。
- `stop_default_loggers` は、原典と同じく guard を取らずに loggers を読む。
