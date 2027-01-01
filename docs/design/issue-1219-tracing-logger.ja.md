# #1219 slf4j に当たる logger を tracing につなぐ

[English](./issue-1219-tracing-logger.md) | 日本語

Pekko v2.0.0 の `pekko-slf4j`（`Slf4jLogger`・`Slf4jLoggingFilter`）に当たるものを、Rust の `tracing` につなぐ logger として移す。原典は `slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala`、試験は同じモジュールの `Slf4jLoggerSpec.scala`（14件）と `Slf4jLoggingFilterSpec.scala`（4件）。

## 決めたこと

- kernel は `LogEvent` を出すだけで、`tracing` にも `log` にも依存しない。port も依存しない。
- 事象を受けて `tracing` に渡す logger `TracingLogger` は、バンドル `fraktor-actor` の `src/adaptor/tracing_logger.rs` に置き、任意の feature `tracing` で組む。adaptor の crate は port しか使えず（#930）、logger は kernel のアクターと `LogEvent` を使うので、#304 の `StandardOutLogger` と同じくバンドルの adaptor に置く。実行中に作る `tracing` の callsite は、標準ライブラリの錠を使い、kernel の型を使わないので、`crates/actor/adaptor-std/src/tracing_callsites.rs` に置き、その crate の feature `tracing` で組む（#2535）。新しい crate は作らない。
- 依存は `tracing-core` 0.1.36（MIT）だけ。`tracing` の本体ではなく core を使うのは、実行時に作るメタデータを `tracing_core::callsite` で登録し、`Event::dispatch` に渡すため。どちらも同じ dispatcher を使うので、`tracing-subscriber` などの利用者側の subscriber にそのまま届く。0.1.36 は、長さが実行時に決まるフィールドの値を渡す `FieldSet::value_set_all` が入った最初の版。

## 写し方

| 原典（`Slf4jLogger`） | `TracingLogger` |
|:---|:---|
| `Error`・`Warning`・`Info`・`Debug` を `error`・`warn`・`info`・`debug` で出す | 同じ名前の `tracing` の `Level` の事象を1つ出す |
| SLF4J の logger 名は logClass の名前。文字列の source なら logSource（`Logger.apply`） | target は、事象を出したアクターの型名（`ActorLogClass::type_name`）。無ければ log source |
| 本文 | フィールド `message` |
| marker（SLF4J の `Marker`） | フィールド `marker` に名前 |
| cause（`Throwable`） | フィールド `cause` に `<名前>: <本文>`。本文の無い原因は名前だけ。`Error.NoCause` そのものは出さず、名前が `NoCause` なだけの原因は出す |
| MDC の `pekkoSource`・`sourceActorSystem`・`pekkoAddress` | 同じ名前のフィールド。`pekkoAddress` は根のパスのアドレス（`pekko://<系の名前>`）で、原典の `provider.addressString` と同じ値 |
| MDC の `sourceThread`・`pekkoTimestamp` | まだ出さない。#304 の壁時計とスレッド名の口が main に入った後の PR で足す |
| MDC の `pekkoUid` | 系の uid（`ActorSystem::uid`、#1238）を出す |
| marker の属性を MDC に入れる | marker の属性（`LogMarker::properties`）を、診断の文脈と同じ書き方で1つずつフィールドにする。原典どおり属性を先に入れるので、後の同名の項目が上書きする（#1354） |
| 事象の MDC を `String.valueOf` で MDC に入れる | 項目ごとのフィールド。文字列の値（`String` と `&'static str`、`Option<String>`・`Option<&'static str>` の `Some`）はその文字列、原典の `null` に当たる `Option<String>`・`Option<&'static str>` の `None` は `null`、ほかの値は `Debug` の文字列。`MdcValue` は値の型を消して持つので、logger が見分けられるのはこの2つの `Option` だけで、`Option<i32>` などほかの `Option` は `Debug` の文字列（`None`・`Some(3)`）になる。この規則は `MdcValue` の `Display` で、`StdOutLogger` と typed のテストキットの `LoggingEvent` も同じものを書く（#3996）。原典と同じく後から入れるので、`pekkoSource` などと同じ名前の項目はそれを上書きする |
| `InitializeLogger` に `LoggerInitialized` を返し、`Slf4jLogger started` を出す | 同じ。文面は `TracingLogger started` |
| `RequiresMessageQueue[LoggerMessageQueueSemantics]` | `mailbox_requirement` で `MailboxSemantics::Logger` を求める |
| `receive` は部分関数で、ほかのメッセージは `unhandled` に渡る | ほかのメッセージは `ActorContext::unhandled` に渡す。ただし送り手が自分である `LoggerInitialized` は黙って受ける。`start_default_loggers` は logger 自身を送り手にして `InitializeLogger` を送るので、返事が logger に戻る。原典は一時的なアクターから ask し、そのアクターが返事を受ける |

MDC の項目が `message`・`marker`・`cause` という名前のときは、同じ名前の2つ目のフィールドになる。SLF4J では MDC と本文・marker が別の場所にあり、`tracing` ではフィールドの名前が1つの場所にあるため。

## 実行時に作るメタデータと上限

`tracing` の事象は、target とフィールドの名前を `&'static str` で持つメタデータを要する（`tracing-core` の `Event::dispatch`、`FieldSet::new`）。マクロはそれをコンパイル時に作るが、logger の名前と MDC の鍵は事象ごとに変わる。

`TracingLogger` は、レベル・target・フィールドの名前の並びの組を初めて見たときにメタデータを作り、leak して callsite を `tracing` に登録し、表に持つ。同じ組の事象はそれを使い回す。subscriber の `register_callsite` と `enabled` が target で絞り込めるので、`EnvFilter` のような target での絞り込みが効く。

表の大きさの上限は 1024 組で、1組が leak する target とフィールドの名前は合わせて 1024 バイトまで（`MAX_SHAPE_BYTES`）とする。target はアクターの型名と、型の無い事象の log source で、フィールドの名前は logger のものと、利用者が決める MDC の鍵である。どちらも長さを利用者が決めるので、組の数だけでなく1組の名前の長さも区切る。これで leak する名前は、鍵や source を際限なく作る利用者でも 1 MiB までで、ほかに組ごとの callsite と名前の並びが加わる。名前が 1024 バイトを超える組と、上限を超えた後の新しい組の事象は、leak せずに、レベルごとに1つの予備の callsite で出す。予備の target は `fraktor_actor::adaptor::tracing_logger` で固定、フィールドは `message`、logger の名前の `logger`、残りのフィールドを `名前=値` で並べた `attributes` の3つである。予備の事象の target は元の logger の名前でないので、target で絞り込む subscriber（例：`EnvFilter` の `myapp=info`）は、元の target を許していても予備の事象を落とす。予備の事象も出したいときは、`fraktor_actor::adaptor::tracing_logger` の target も許すように設定する。上限と増え方は `TracingLogger` と `MAX_CALLSITES` の doc コメントにも書いた。

## 依存の向きの検査

`scripts/check_crate_dependencies.py`（#930）に、port・kernel・kernel の試験の crate（`kernel-source-tests`・`kernel-test-host`）が、`log`・`tracing`・`tracing-core`・`tracing-log`・`tracing-subscriber` を、normal・dev・build のどれでも宣言しない規則を足した。バンドルと adaptor は使ってよい。`scripts/check_crate_dependencies_test.py` に正と負の試験を足した。規則を外すと、足した試験の31の小試験が落ちる。

## 試験

- `crates/actor/bundle/tests/slf4j_logger_spec.rs`：`TracingLogger` を系の logger として起動し、プロセスの大域の subscriber が受けた事象のレベル・target・フィールドを照合する。原典の logback の `logger=`、`%X{...}`、`msg=`、`marker=` に当たる。
- `crates/actor/bundle/tests/tracing_logger_callsite_limit_test.rs`：MDC の鍵の違う 1100 件を出し、leak が 1024 組で止まり、残りが予備の形（`logger` と `attributes`）で届くことを照合する。表を埋めるとほかの試験の事象の形が変わるので、別のバイナリにした。
- `crates/actor/bundle/tests/tracing_logger_test.rs`：原典の試験に無い2つ。ログの事象でないメッセージと、ほかの送り手からの `LoggerInitialized` が `UnhandledMessage` になり、自分の `LoggerInitialized` はならないこと。`&'static str` の MDC の値が引用符なしの文字列になること。
- `crates/actor/adaptor-std/src/tracing_callsites/runtime_callsite_test.rs`：8つのスレッドが同時に同じ形の callsite を求めても、callsite は1つで表は1組だけ増えること。レベルかフィールドの並びが違えば別の組になること。名前が 1024 バイトを超える組は表に入らないこと。
- 統合試験はどれも `required-features = ["tracing"]`。CI の `check` に `--features tracing` の test と clippy の手順を足した。
- 負の対照（手元）：MDC を入れないように壊すと「put custom MDC values when specified」が落ち、上限を外すと上限の試験が `1100 shapes were leaked` で落ちる。`unhandled` に渡さないと未処理の試験が待ちの期限で落ち、自分の `LoggerInitialized` も `unhandled` に渡すと同じ試験が件数 2 で落ち、`&'static str` を扱わないと MDC の試験が `"alice"` で落ちる。

## 台帳

`Slf4jLoggerSpec` の14件の扱い。行は原典の `Slf4jLoggerSpec.scala` のもの。

| 件 | 行 | 扱い |
|:---|:---|:---|
| log info with marker | 134 | 移植済み |
| support null marker | 194 | 移植済み。null の marker は marker の無い事象として移す |
| include actorSystem name in sourceActorSystem | 252 | 移植済み |
| log error with stackTrace | 105 | 試験はあるが未移植に数える。`sourceThread`（#304）を待つ（`pekkoUid` は #1238 で照合した）。スタックの行は下の (b) の形で移す |
| log info with parameters | 121 | 試験はあるが未移植に数える。`sourceThread`（#304）を待つ |
| put custom MDC values when specified | 179 | 試験はあるが未移植に数える。`sourceThread`（#304）を待つ |
| log info with marker and properties | 143 | 移植済み（#1354） |
| log info with slf4j marker | 154 | 未移植。下の (a) の形で移す |
| log info with slf4j marker and MDC | 164 | 未移植。下の (a) の形で移す |
| Support null values in custom MDC | 202 | 試験はあるが未移植に数える。null の値は `None` として移し、`ticketDesc=null` を照合する。`sourceThread`（#304）を待つ |
| Logging(system, String) と Logging(eventStream, String)、Logging(system, class) と Logging(eventStream, class) の4件 | 216・225・234・243 | 未移植。log source を導く `LogSource` が kernel に無い。#1219 の後の PR で扱う |

`sourceThread` を待つ4件は、台帳の `tests_not_counted` に `deferred` として載せ、差の一覧の #1219 の行が閉じるまで移植済みに数えない。

### 外さずに移す件（2026-12-06 の決め）

オーナーの決め（原典どおりに写せるもの、Rust で同じ振る舞いを作れるものは伺わずに写す）と除外の原則（目的が達成できるなら外してよく、穴が残るなら代替案を置く）に照らし、次の2つは外さずに移す。

**(a) slf4j の Marker の2件**（154行「log info with slf4j marker」、164行「log info with slf4j marker and MDC」）

- 目的：利用者がログに子を持つ marker を付け、出力側がそれを見分けられること。
- 移し方：原典の `LogMarker` に当たる fraktor の marker の型（名前と属性は #1354 で持たせた）に子を持たせる。`TracingLogger` は marker の木を `marker` のフィールドに `SLF [ ADDED ]` の形で渡す。154行・164行の照合（`marker=[SLF [ ADDED ]]` と MDC）を移す。

**(b) 105行「log error with stackTrace」のスタックの行**（118行）

- 目的：原因の起きた場所を利用者が知れること。
- 移し方：std では `std::backtrace::Backtrace` で原因の発生点を取れる。原因の記録にバックトレースを持たせる口を port に置き、std の adaptor が `Backtrace` で埋める。no_std の kernel には持ち込まない。`TracingLogger` はバックトレースを `cause` に続けて渡し、118行の照合を移す。
- no_std で取れない分は、PR 本文に「環境の違い」として書き、`docs/pekko-differences.md` に行を足す。

## 出す前の絞り込み（PR2）

原典の `LoggingAdapter` は、`isDebugEnabled` などで `LoggingFilter` に聞いてから事象を作って出す。どの絞り込みに聞くかは作り方で決まる（`Logging.scala:583-715`）。

| 原典 | fraktor | 聞く絞り込み |
|:---|:---|:---|
| `Logging(bus, logSource)`（`new BusLogging(bus, …)`） | `LogPublisher::new(&EventStream, …)` | その event stream の level を読む `DefaultLoggingFilter` |
| `Logging.withMarker(bus, logSource)` | `LogMarkerAdapter::new(EventStream, …)` | 同じ。marker つきの問い（`*_with_marker`）で聞く |
| `Logging(actor)`・`ActorLogging`・`DiagnosticActorLogging` | `Props::diagnostic` で作るアクターの `LogPublisher` | 系の絞り込み（`pekko.logging-filter`） |

- `LoggingFilter` は原典の `LoggingFilter` と `LoggingFilterWithMarker` を1つの trait にした。Rust には多重定義が無いので、marker つきの問いは `*_with_marker` の名前で、既定は marker なしの問いに任せる（原典の既定と同じ）。原典は source の class を渡す。fraktor は、アクターに結んだ publisher ならアクターの型（`ActorLogClass`）、event stream から作った publisher なら `None` と、source の文字列を渡す。`TracingLogger` が target を決める材料と同じである。
- `DefaultLoggingFilter` は原典どおり、問いのたびに event stream の level を読む（原典の `() => eventStream.logLevel`）。後から `set_log_level` で level を変えれば答えも変わる。系の event stream は系の開始で `pekko.loglevel`（既定 INFO）を持つ（#1584）。`EventStream::new` で直接作った流れは level を決めるまで level を持たず、その間は原典の `LoggingBus` の初期値 `OffLevel` と同じく何も通さない（#1616）。
- 系の絞り込みは `LoggingFilterSetup` で渡す。系は始まるときに、自分の event stream から絞り込みを作る（原典の `ActorSystemImpl.logFilter`）。渡さなければ `DefaultLoggingFilter` である。利用者の絞り込みが受け取った event stream を持つと、event stream の setup → 絞り込み → event stream の循環ができるので、系が終わるとき（既定の loggers を止めるとき）に setup から絞り込みを取り出し、ロックの外で捨てる。系は原典と同じ順番で、event stream の後、スケジューラと最初のアクターの前に絞り込みを作る（`ActorSystem.scala:984-998`）。工場は発行と購読ができる。`start_unsubscriber` は呼べない。系にまだ guardian が無いので、呼ぶと panic して系は始まらない（原典もそこで例外を投げる）。設定した logger は unsubscriber を始めてよく、系の始まりは入っている unsubscriber をそのまま使う（原典の `startUnsubscriber` も2度目は何もしない）。このとき既定の dead-letter listener は後から通常の購読で unsubscriber に見張られ、event stream の debug が有効ならその見張りは `watching` の debug の発行の後に回る。系は始まりの終わりに `ActorSystem::run_until_idle` と同じく debug を発行しながら drain するので、見張りと debug は次の駆動まで残らない（`actor_system/logger_start_tests.rs`）。
- `LogPublisher` に `is_enabled`・`is_error_enabled`・`is_warning_enabled`・`is_info_enabled`・`is_debug_enabled` を足した（原典の `LoggingAdapter` の同名の問い）。`log` と `error` は、出さない level なら文面を組み立てずに戻る。
- 試験は `crates/actor/bundle/tests/logging_filter_test.rs`。event stream の level で絞ること、level の変更が効くこと、系の流れが設定の level で始まること、`OFF` の問いと `OFF` にした流れは何も通さないこと（原典の `LoggingAdapter.isEnabled` と `OffLevel`、#1627 の `LogLevel::Off`）、直接作った流れは level を決めるまで何も通さないこと（#1616 で原典の `OffLevel` に揃えた）、marker つきでも絞ること、アクターの log は系の絞り込みに聞き、event stream から作った log は聞かないこと、event stream を持つ絞り込みも系の終わりに捨てられ、その Drop が event stream に触れてよいこと、工場が unsubscriber を始めると系が始まらないこと、の9件。Drop の1件は、取り出しを入れる前は落ちた。`log` の絞り込みを外すと3件、アクターへの系の絞り込みの受け渡しを外すと1件、marker の絞り込みを外すと1件が落ちることを確かめた。
- MBT 対象外 #1219：絞り込みは level の比較と利用者の述語で、状態を持たない。level の変更そのものは既存の event stream の購読の模型が扱う。

## 分け方

| PR | 中身 | issue |
|:---|:---|:---|
| 1（#1374、マージ済み） | 設計、`TracingLogger`、実行時の callsite の表、#930 の規則、`Slf4jLoggerSpec` のうち時刻とスレッドに頼らない分 | Refs #1219 |
| 2（この PR） | kernel に `LoggingFilter`・`DefaultLoggingFilter`・`LoggingFilterSetup` を移し、`LogPublisher` と `LogMarkerAdapter` が出す前に絞り込む（上の節） | Refs #1219 |
| 3 | `Slf4jLoggingFilter` に当たる tracing の絞り込みと `Slf4jLoggingFilterSpec` の 3・4 件。大きさしだいで `log` を使う利用者への互換層 | Refs #1219 |
| 4a（#1354） | marker に名前と属性を持たせ、`Slf4jLoggerSpec` の 143 行 | Closes #1354 |
| 4b | marker に子を持たせ、`Slf4jLoggerSpec` の 154・164 行の2件 | Refs #1219 |
| 5 | 原因のバックトレースを port の口と std の adaptor で取り、`Slf4jLoggerSpec` の 118 行の照合 | Refs #1219 |
| 6 | #304 の後、`sourceThread`・`pekkoTimestamp`。`LogSource` による log source の導出と `Logging(system, …)`（`Slf4jLoggerSpec` の4件、`Slf4jLoggingFilterSpec` の 1・2 件）。残りの互換層 | Closes #1219 |

## MBT

MBT 対象外 #1219：`LogEvent` を `tracing` の事象に写す、状態を持たない変換である。

callsite の表は1つの `Mutex` を持つが、外から見える状態は「形ごとに callsite は1つ」と「組は 1024 まで」の2つだけで、どちらも同じロックの中で決まる。ロックを外してから `tracing` に登録するまでの間に、別のスレッドが同じ callsite を使うことはある。そのときも interest は初めの sometimes のままで、事象のたびに subscriber の `enabled` に聞く。`tracing` 自身の `DefaultCallsite` も、登録の途中では sometimes を返して同じように振る舞う。順序で結果の変わる遷移が無いので Quint の模型は作らず、同時に求めるスレッドの試験と上限の試験で照合する。
