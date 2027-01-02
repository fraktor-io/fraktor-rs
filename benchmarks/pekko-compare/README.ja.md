# fraktor-rs と JVM 上の Apache Pekko の比較

[English](README.md) | 日本語

`fraktor-rs` と、JVM 上の Apache Pekko v2.0.0 を比較します（#4187）。1 つのドライバーが、同じマシンで両方を交互に動かします。対象は、`benchmarks/actor-compare` の既定の 4 シナリオ（classic アクターと typed アクターのそれぞれ）と、`benchmarks/stream-compare` の 6 シナリオです。このほかに、サーバーの運用で問題になる点を測るスイートが 2 つあります。2 種類のガベージコレクターでの[リクエスト 1 件ごとの遅延](#テールレイテンシー)と、プロセスの[起動時間、メモリー、大きさ](#起動時間メモリー大きさ)です。

[`benchmarks/actor-compare`](../actor-compare/README.ja.md) と [`benchmarks/stream-compare`](../stream-compare/README.ja.md) は、Rust の実装どうしの比較です。その数値をここの数値と並べないでください。別の実行で測った値であり、暖機も JVM には短すぎます。

## 実行方法

JDK 25（基準は Eclipse Temurin）、`sbt`、このリポジトリの Rust ツールチェーンが必要です。ほかに重い処理が動いていないマシンで、リポジトリのルートから実行します。

```sh
export JAVA_HOME=/path/to/jdk-25
benchmarks/pekko-compare/run.sh --smoke /tmp/pekko-compare-smoke
benchmarks/pekko-compare/run.sh /tmp/pekko-compare
benchmarks/pekko-compare/run.sh --suite typed /tmp/pekko-compare-typed
benchmarks/pekko-compare/run.sh --suite stream /tmp/pekko-compare-stream
benchmarks/pekko-compare/run.sh --suite tail /tmp/pekko-compare-tail
benchmarks/pekko-compare/run.sh --suite cold /tmp/pekko-compare-cold
```

比較の対象は `--suite` で選びます。指定しなければ、classic アクターを測ります。

| `--suite` | 実装 |
| --- | --- |
| `classic` | `fraktor_classic_std` と `pekko_classic_jvm` |
| `typed` | `fraktor_typed_std` と `pekko_typed_jvm` |
| `stream` | `fraktor_stream_std` と `pekko_stream_jvm` |
| `tail` | `fraktor_classic_std`、`pekko_classic_jvm_g1gc`、`pekko_classic_jvm_zgc` |
| `cold` | `fraktor_classic_std` と `pekko_classic_jvm` |
| `all` | 1 回の実行で上のすべて |

`--smoke` は、ビルド後に数秒で終わります。両方が動くことだけを確かめるもので、数値に意味はありません。通常の実行には、`classic` と `typed` でそれぞれ約 10 分、`stream` で約 15 分、`tail` で約 10 分、`cold` で約 1 分かかります。`stream` と `tail` は、試行を 1 つずつ測った時間からの見積もりです。失敗した試行があると、`run.sh` は残りの試行とファイルの書き出しを済ませてから、終了コード 1 を返します。

JVM 側のシナリオを 1 つだけ測るには、`benchmarks/pekko-compare` で次を実行します。引数は `ping_pong`、`tell_throughput`、`mpsc_contention`、`spawn_lifecycle`、`resources` のどれかで、その前に `--smoke` を付けると動作だけを短時間で確かめ、`--suite typed` を付けると typed アクターを測ります。`--suite stream` を付けたときの引数は、[ストリームのシナリオ](#ストリーム)か `resources` です。`--suite tail` では `tail_steady` か `tail_alloc_heavy`、`--suite cold` では `density_1k`、`density_10k`、`density_100k` のどれかです。起動時間の計測には、専用のメインクラス `fraktor.bench.pekko.ColdStart` があります。試行は、標準出力の最後の行に数値を JSON で出します。

```sh
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xms2g -Xmx2g \
  -cp "$(cat target/runtime.classpath)" fraktor.bench.pekko.Main ping_pong
```

JVM 側とドライバーのテストは次のとおりです。

```sh
(cd benchmarks/pekko-compare && sbt --server --java-home "$JAVA_HOME" testFull)
cargo test --release --locked --manifest-path benchmarks/pekko-compare/driver/Cargo.toml
```

`sbt test` は、結果がキャッシュにあるテストスイートを省きます。`testFull` はすべて動かします。

## 測るもの

### アクター

両方とも、[`benchmarks/actor-compare`](../actor-compare/README.ja.md) に書かれた仕事をします。ドライバーはそのベンチマークの Rust のシナリオをそのままコンパイルし、[`Scenarios.scala`](src/main/scala/fraktor/bench/pekko/Scenarios.scala) は同じメッセージ数、送信スレッド数、検査で同じシナリオを実装します。

| シナリオ | 1 バッチの仕事 | 単位 |
| --- | --- | --- |
| `ping_pong` | 2 アクター間で 1,000 往復。同時に飛ぶのは 1 往復 | `us/round-trip` |
| `tell_throughput` | 1 スレッドから 1 アクターへ 10,000 通 | `M msg/s` |
| `mpsc_contention` | 4 スレッドのそれぞれから 1 アクターへ 2,500 通 | `M msg/s` |
| `spawn_lifecycle` | 1,000 個のアクターを作り、それぞれ 1 通に応答させて止める | `us/actor` |

| 設定 | `fraktor_classic_std` | `pekko_classic_jvm` |
| --- | --- | --- |
| アクターを動かすスレッド | `ForkJoinExecutorFactory::new(1)` | `parallelism-min = parallelism-max = 1` の `fork-join-executor` |
| 1 回の順番で処理するメッセージ数 | `Throughput::new(5)` | `throughput = 5` |
| メールボックス | 既定（上限なし） | 既定（上限なし） |
| 送信元 | `no_sender()` | `ActorRef.noSender` |
| アクターの監督 | stopping strategy | stopping strategy |

typed アクターでも、スレッドの数と、1 回の順番で処理するメッセージ数は同じです。次の点は、typed の API の既定に従います。

| 設定 | `fraktor_typed_std` | `pekko_typed_jvm` |
| --- | --- | --- |
| アクター | `Behaviors::receive_message` | `Behaviors.receiveMessage` |
| 生成 | システムのガーディアンが `spawn_anonymous` で作る | システムのガーディアンが `spawnAnonymous` で作る |
| メールボックス | 既定（上限なし） | 既定（`SingleConsumerOnlyUnboundedMailbox`） |
| 送信元 | なし（`tell` はメッセージだけを受け取る） | なし（`tell` はメッセージだけを受け取る） |
| アクターの監督 | 既定（失敗したアクターは止まる） | 既定（失敗したアクターは止まる） |

どちらも、送信のたびに不変のメッセージを新しく作ります。

### ストリーム

両方とも、[`benchmarks/stream-compare`](../stream-compare/README.ja.md) に書かれた仕事をします。ドライバーはそのベンチマークの Rust のグラフと検査をそのままコンパイルし、[`StreamProtocol.scala`](src/main/scala/fraktor/bench/pekko/StreamProtocol.scala) と [`StreamBackend.scala`](src/main/scala/fraktor/bench/pekko/StreamBackend.scala) が同じものを実装します。1 バッチは、ストリームを 1 つ実体化し、10,000 要素を流し、完了を待つまでです。単位は `ns/elem` で、バッチの時間を 10,000 で割った値です。

| シナリオ | グラフ | 検査 |
| --- | --- | --- |
| `linear_pipeline` | ソース、`map`（`x * 3`）、`filter`（偶数だけ）、畳み込み。非同期境界はない | 5,000 要素。チェックサムは順序で変わる |
| `bounded_backpressure` | 速いソース、バッファー 64 の非同期境界、遅い消費側 | 10,000 要素。チェックサムは順序で変わる |
| `map_async` | 同時に 8 個の future。結果は要素の順 | 10,000 要素。チェックサムは順序で変わる |
| `map_async_unordered` | 同時に 8 個の future。結果は完了した順 | 10,000 要素。チェックサムは順序で変わらない |
| `batch` | 速いソース、最大 32 要素の集約、バッファー 1 の先の遅い消費側 | 10,000 要素すべてが 313〜9,999 個の集約に入る。チェックサムも比べる |
| `conflate` | 同じ形で、集約に上限がない | 10,000 要素すべてが 1〜9,999 個の集約に入る。チェックサムも比べる |

遅い消費側は、要素または集約 1 つごとに、整数演算を 256 回繰り返します。

| 設定 | `fraktor_stream_std` | `pekko_stream_jvm` |
| --- | --- | --- |
| スレッドの数と、1 回の順番で処理するメッセージ数 | アクターと同じ 1 と 5 | アクターと同じ 1 と 5 |
| マテリアライザー | `SystemMaterializer` | `SystemMaterializer` |
| 非同期境界のバッファー | `Attributes::input_buffer(64, 64)`。集約を受け取る消費側の前は `(1, 1)` | `Attributes.inputBuffer(64, 64)`。集約を受け取る消費側の前は `(1, 1)` |
| `map_async` | future は 1 回中断し、すぐに起こされる | future はディスパッチャー上の独立したタスクとして動く |
| `resources` | 6 シナリオを順に動かした後、待機中のストリーム 1,000 個 | 6 シナリオを順に動かした後、待機中のストリーム 1,000 個 |

数値を読むときは、次の点に注意してください。

- **オペレーターが受け取る時点で、future は必ず未完了です。** Pekko は、完了済みの future の結果を管理処理なしですぐに流します。`Future.successful` を使うと、この近道を測ることになります。ここでは、future はオペレーターがまだ使っている 1 本のディスパッチャースレッドで動くので、先に完了することはありません。テストで完了済みの future を数え、0 個であることを確かめます。
- **バッファー。** ソースが消費側よりちょうど 64 要素先まで進むことを、テストで測ります。Pekko の既定のバッファーは 16 です。
- **`conflate` と `batch` はスケジューリングで変わります。** 消費側は集約 1 つにつき 1 回だけ働くので、多くまとめる実装ほど消費側の仕事が減ります。ハーネスは集約の数を検査しますが、報告はしません。
- **値の持ち方。** Pekko のオペレーターが扱う要素はオブジェクトで、畳み込みは要素ごとに新しい集計値を作ります。`fraktor-rs` は要素も集計値もその場に持ちます。どちらも API に沿った書き方です。
- **`fraktor-rs` の `filter`** は `FlowWithContext` のものなので、`linear_pipeline` は大きさのないコンテキストを一緒に運びます。

### テールレイテンシー

`--suite tail` は、リクエストを 1 件ずつ測ります。JVM は G1（`-XX:+UseG1GC`）と ZGC（`-XX:+UseZGC`）のそれぞれで動かし、`fraktor-rs` と合わせて 3 つを交互に測ります。[`TailLoad.scala`](src/main/scala/fraktor/bench/pekko/TailLoad.scala) と [`tail.rs`](driver/src/tail.rs) は同じ仕事をします。

1. 1 本のスレッドが、ハンドラーへ 20 µs ごとに（毎秒 50,000 件）リクエストを送る。前のリクエストへの応答は待たない。
2. ハンドラーが応答を計算し、記録用のアクターへ送る。
3. 記録用のアクターが、**リクエストを送る予定だった時刻から**の時間を記録する。このため、停止の影響は、その間に送る予定だったすべてのリクエストに現れる。応答を待ってから次を送る方式では、50 ms 停止しても、遅いリクエストは 1 件としか数えられない。

| シナリオ | リクエストと応答のペイロード | 保持するもの |
| --- | --- | --- |
| `tail_steady` | なし | なし |
| `tail_alloc_heavy` | 64 ビットの値 512 個（4 KiB）。メッセージごとに新しく確保して書き込む | 直近の応答 4,096 個（16 MiB） |

どちらの実装も、ペイロードを毎回確保し、全体を書き、全体を読み、新しい応答を 1 つ保持するたびに最も古い応答を手放します。値はすべてチェックサムに入るので、どちらも仕事を省けません。ペイロードは合計で毎秒約 400 MB です。2 つのアクターは、1 本のディスパッチャースレッドで動きます。

通常の試行は、200,000 件で暖機し、1,000,000 件を測ります。そのうち p99.9 より遅いものは 1,000 件です。1 回の実行で、各実装を 3 試行ずつ測ります。JVM は[定常状態](#共通)になるまで暖機を続けますが、ヒープの増加は条件に入れません。しばらく保持した応答は古い世代へ移り、コレクターが片付けるまでヒープを埋めるためです。

リクエストが失われたとき、応答が違うとき、予定より 5% を超えて長くかかったとき、または 1% を超えて短かったときは、その試行が失敗します。過負荷のときの遅延は、試行の長さで決まる値でしかないためです。`--smoke` では、処理が追いついたかどうかは検査しません。

**ガベージコレクター。** JVM は、`GarbageCollectorMXBean` の名前から実装の名前を決めます。ドライバーは、それを自分が指定した実装の名前と比べます。オプションが効いていなければ試行は失敗します。ほかのコレクターで動いたときも同じです。

**停止時間。** MXBean は、停止のたびに開始と終了の時刻を報告します。ZGC では停止用の MXBean だけを使います。アプリケーションと並行して進むサイクル用のものは数えません。時刻はミリ秒単位なので、ZGC の停止は 0 ms になることがよくあります。MXBean の時計は、`RuntimeMXBean.getUptime` の時計より数ミリ秒から十数ミリ秒遅れて始まります。そこで、暖機の前に `System.gc()` を 5 回呼び、MXBean の時計と `System.nanoTime` を対応させます。

停止が遅延の原因かどうかは、次の 2 つを比べるとわかります。

- `slowest_in_gc_pct`: 最も遅い 0.1% のリクエストのうち、停止と重なったものの割合。
- `requests_in_gc_pct`: すべてのリクエストのうち、停止と重なったものの割合。

両者が同じくらいなら、遅延の原因はほかにあります。たとえば OS のスケジューラーです。丸めの誤差を見込み、停止の前後を 1 ms ずつ広げて判定します。ZGC がメモリーの空きを待たせる時間は停止に含まれないため、ここには現れません。

### 起動時間、メモリー、大きさ

`--suite cold` は、値を 1 つ測るたびに新しいプロセスを起動します。JVM のオプションは、`-XX:+UseG1GC` とネイティブ関数の許可だけで、ほかは既定のままです。ヒープも既定の大きさで、アプリケーション用のクラスデータアーカイブや AOT キャッシュは使いません。

| 試行 | 測るもの |
| --- | --- |
| `cold_ttfm` | プロセスを起動する直前から、アクターの最初の応答までの時間と、その直後のメモリー。1 周で、各実装のプロセスを交互に 10 個ずつ起動する |
| `density_1k`、`density_10k`、`density_100k` | 1 通に応答して待機しているアクターが 1,000 個、10,000 個、100,000 個あるときの常駐メモリー。`--smoke` では 16 個、64 個、128 個 |
| `artifact_size` | プログラムの大きさと、OS のほかに必要なランタイムの大きさ |

- **起動時間。** プロセスは、アクターが応答するとすぐに 1 行を出力します。ドライバーは、その行を読んだ時点までの時間を測ります。暖機はしません。ファイルは OS のキャッシュに入っていることが多いので、マシンを起動した直後の初回とは違います。
- **アクターの密度。** 最後のアクターが応答してから 1 秒後にメモリーを読みます。`bytes_per_actor` は、アクターシステムを起動した後の増加分をアクターの数で割った値です。どちらの実装でも、ハーネスがアクターごとに持つデータを含みます。JVM では、まだ回収されていないごみも含みます。実際のサーバーと同じく、`System.gc()` は呼びません。
- **逆転する点。** アクターが増えるほど、JVM の固定のメモリーの比重は下がります。このため、メモリーの少ない側が途中で入れ替わることがあります。`results.json` の `cold.density` は、アクターの数ごとに中央値が小さい実装（`smallest`）と、それが入れ替わった区間（`crossovers`）を示します。`crossovers` が空なら、3 つの数のどれでも同じ側が少なかったことになります。
- **大きさ。** `fraktor-rs` は、ドライバーのリリースビルドのバイナリーです。Pekko は、クラスパスにあるすべての JAR ファイルの合計です。`runtime_size_kib` は `JAVA_HOME` の JDK 全体の大きさで、`jlink` で作ったランタイムならこれより小さくなります。どちらもハーネスと全スイートのコードを含み、シンボルの削除はしていません。
- **コンテナーイメージ。** ハーネスは、イメージの作成もダウンロードもしません。既にあるイメージを測るには、`FRAKTOR_IMAGE` と `PEKKO_IMAGE` に名前を指定します。`docker image save` の出力を `gzip` で圧縮した大きさが、`results.json` の `cold.images` に入ります。名前の指定か Docker デーモンがなければ、大きさは `null` になり、`skipped` に理由が入ります。その場合も実行は成功します。デーモンに指定のイメージがなければ、実行はすぐに失敗します。

### CPU 時間

`resource-results.json` には、`classic`、`typed`、`stream`、`tail` の CPU 負荷（`<シナリオ>_cpu_pct`。100% が 1 コア）と、100 万件あたりの CPU 時間が入ります。後者の名前は、アクターでは `<シナリオ>_cpu_ms_per_1m_msg`、ストリームでは `_cpu_ms_per_1m_elem`、`tail` では `_cpu_ms_per_1m_messages` です。`tail` では、リクエストと応答を 2 件と数えます。

- スループットのスイートは、出せるだけの速さで動きます。`tail` はすべての実装に同じ速さで送るので、`tail_steady_cpu_pct` は一定の負荷を受けるサービスの CPU 負荷にあたります。
- `tail` で送信するスレッドは、次の時刻までビジーウェイトします。その CPU 時間は別に測って除きます。このため、リクエストを送る処理の時間も、どの実装でも除かれます。ガベージコレクターと JIT コンパイラーのスレッドの分は含みます。

### 共通

JVM 側では、Pekko のすべてのモジュールが 1 つのクラスパスにあります。`pekko-stream` の `reference.conf` はすべてのアクターシステムにシステムマテリアライザーを、`pekko-actor-typed` のものは typed の拡張と SLF4J のロガーを加えます。そこで [`Protocol.scala`](src/main/scala/fraktor/bench/pekko/Protocol.scala) の `Backend.config` は、測る API に必要なものだけを読み込みます。ほかのモジュールのもので残るのは、登録されたシリアライザーだけです。

**仕事をしたことを検査します。** 各アクターは受け取った数を数え、値を合計します。バッチごとに、両方を期待値と比べます。メッセージが失われたとき、値が違うとき、応答に 30 秒を超えたとき、Pekko が dead letter を報告したとき(終了時にメールボックスへ残っていたメッセージも含みます)は、その試行が失敗します。合計を使うので、コンパイラーが仕事を取り除くこともできません。テストでは、1 通を捨てるアクター、値を読まずに数だけ数えるアクター、応答しないアクターでシナリオを動かし、それぞれに対応するエラーになることを確かめます。ストリームは完了時に要素の数とチェックサムを報告し、バッチごとに両方を検査します。テストでは、要素が 1 つ欠けたとき、2 つの要素が入れ替わったとき、集約をしないときに、それぞれに対応するエラーになることを確かめます。

**暖機。** `cold` スイートを除くどの試行も、最初の標本の前に 1,000 バッチを実行します。JVM はその後、次の条件をすべて満たすまで続けます。少なくとも 10 秒かかります。

- 直近の 1 秒の窓 5 個で、スループットの最大と最小の差が中央値の 5% 以内である。
- その間に JIT コンパイラーが動いていた時間が 1% 以下である。
- その間に、ガベージコレクション後の使用ヒープが 5% を超えて増えていない。この 5 個の窓でコレクションが 2 回に満たなければ、比べるものがないため、この条件は適用しない。

120 秒たっても条件を満たさない JVM は、その試行を失敗とします。暖まっていない JVM を測るのは、それを目的とする `cold` スイートだけです。

**停滞。** 進んでいる限り、試行に決まった時間制限はありません。バッチもほかの段階も 90 秒間 1 つも終わらなければ、プロセスは停滞を報告し、終了コード 1 で終わります。

**順序。** 1 つの試行は 1 つのプロセスで、1 つのシナリオだけを動かします。スイートの実装を交互に動かし、順番は周回ごとに 1 つずつずらします。これで、どの実装も同じ回数だけ先頭になります。通常の実行は 3 周です。スループットのスイートでは、各シナリオについて 500 バッチの標本を 15 個ずつ取ります。

**JVM のオプション。** シナリオは G1（`tail` では ZGC も）と 2 GiB のヒープ（`-Xms2g -Xmx2g`）で動かします。メモリーと待機中の CPU は別の試行で測り、ヒープは既定のままにします。`cold` スイートも、すべて既定のヒープで測ります。既定のヒープの大きさは、マシンのメモリー量で変わります。使ったオプションと JVM の版は `trials.json` に残ります。

## 出力

| ファイル | 内容 |
| --- | --- |
| `results.json` | 各シナリオの時間または速度。`benchmarks/actor-compare` と `benchmarks/stream-compare` の `results.json` と同じ項目に `p999` を加えたもの。 |
| `resource-results.json` | メモリーと CPU 時間。同じ 2 つのベンチマークの `resource-results.json` と同じ項目。 |
| `trials.json` | 各プロセスの出力。全標本、ユーザーモードとカーネルモードの CPU 時間、暖機の時間。JVM では、標本を取っている間のガベージコレクションの回数と時間、JIT コンパイラーの時間も含む。 |

各列の定義は [`benchmarks/actor-compare`](../actor-compare/README.ja.md) と同じです。次の点に注意してください。

- 1 標本は 500 バッチの平均です。分位点は標本のばらつきを表し、**メッセージや要素 1 つごとの遅延ではありません**。通常の実行の標本は 1 シナリオあたり 45 個なので、`p99` と `p999` は最も遅い 2 標本（速度の場合は最も速い 2 標本）の間の値です。
- `low` と `high` は、標本の順序統計量から求めた中央値の 95% 信頼区間です。同じプロセスの標本は互いに独立ではないため、実際の不確かさはこれより大きくなります。
- `req_per_s` は、平均時間から求めた速度です。`tail` では、リクエストの数をかかった時間で割った値です。
- `tail` の行は、全試行を合わせた**リクエスト 1 件ごとの遅延**です。遅延は上位 8 ビットを残して切り捨てるので、最大で 0.8% 小さくなります。連続するリクエストは互いに独立ではないため、`low` と `high` はプロセスごとの中央値から求めます。プロセスごとの違いは、`resource-results.json` の `<シナリオ>_p99_us`、`_p999_us`、`_max_us`、`_spike_ratio`（p99.9 を p50 で割った値）でわかります。
- どの指標にも、スイートの実装ごとに 1 行があります。`fraktor-rs` にはガベージコレクターがないので、`gc_pause` の行と上の 2 つの割合は 0 です。
- `cold_ttfm` では、1 標本が 1 プロセスです。メモリーの行には 1 周につき 1 つの値が入り、その周のプロセスの中央値を使います。
- `resource-results.json` には、両方で同じ意味を持つ指標だけを入れます。`max_rss_kib`、`idle_cpu_pct` と、メッセージを送る 3 シナリオとストリームの 6 シナリオの CPU 負荷、100 万件あたりの CPU 時間、カーネルの割合です。Rust のベンチマークにあるヒープの指標は、数を数える Rust のアロケーターで取った値なので、JVM には対応するものがありません。
- CPU 時間と RSS は、どちらも `getrusage(RUSAGE_SELF)` で取ります。プロセスの全スレッドを含むので、ガベージコレクターと JIT コンパイラーの分も入ります。`cpu_batches` は測ったバッチの数です。`warm_up_batches` には、JVM が追加で行う暖機を含みません。
- アクターのスレッドが 1 本の `ping_pong` から、アプリケーションの速さはほとんどわかりません。数値の比較は、1 回の実行の中だけで行ってください。

`xtask bench-report` は、まだこれらのスイートに対応していません。`results.json` には、`tail`（送る速さ）と `cold`（アクターの密度とイメージ）の 2 つの項目が加わります。`resource-results.json` の項目は、どのスイートでも同じです。`classic` も `typed` も測らないとき、設定の `actors` は 0 になります。

## Apache Pekko v2.0.0 の参照箇所

| 内容 | ソース |
| --- | --- |
| アクターのスレッドは 1 本。既定の下限は 8、上限は 64 なので、両方を 1 にする | `actor/src/main/resources/reference.conf:478,486` |
| `throughput = 5` | `actor/src/main/resources/reference.conf:622` |
| アクターは、最大でこの数のメッセージを処理してから、スレッドをほかのアクターへ譲る | `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:277-292` |
| 既定のメールボックスには上限がないので、停止中のリクエストはすべてたまる | `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:677` |
| `ActorRef.noSender` と `tell` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:42,139` |
| 既定のヒープは、コンテナーのメモリーの一部だけを使う | `docs/src/main/paradox/additional/deploying.md:44-45` |

## 依存とライセンス

計測ハーネスは、このベンチマークのために書いたものです。GPL で配布される JMH は使わず、そのコードや設計も参照していません。シナリオはこのリポジトリのもので、Pekko の使い方は Apache Pekko v2.0.0 のソースと文書に基づきます。

Scala 3.9 は、Apache Pekko v2.0.0 が自身のテストを動かしている最新の LTS 系列です。Pekko の成果物は Scala 3.3.9 で公開されており、3.9 はそのライブラリーを利用できます。

[`dependencies.lock`](dependencies.lock) は、ビルドが解決するすべての成果物の一覧です。Scala コンパイラーとその道具も含み、版、SHA-256、SPDX ライセンスを記録します。`sbt dependencyAuditCheck` は、解決した成果物をこの一覧と比べます。コンパイル、テスト、`run.sh` による計測の前に必ず動き、次の場合に失敗します。

- 成果物が足りない、増えた、または内容が変わった。
- POM に書かれたライセンスが `Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`Unicode-3.0`、`MPL-2.0` のどれでもない。知らない名前や URL、ライセンスの記載がない場合も失敗します。例外は、`pekko-stream` が必要とする `org.reactivestreams:reactive-streams` の `MIT-0` だけです。ほかの成果物には認めません。

sbt 自体と JDK は、リポジトリに含まれない道具なので、この検査の対象外です。ドライバーの依存は、ほかの `Cargo.lock` と同じく `cargo deny` が検査します。

依存を変えたら、このディレクトリで `sbt dependencyAuditUpdate` を実行し、変わった行をすべて確認してください。Renovate は sbt、Scala 3.9、ScalaTest の更新を提案しますが、そのときも同じ作業が必要です。Pekko は更新しません。
