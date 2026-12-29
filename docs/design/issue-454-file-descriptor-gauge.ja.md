# #454　ファイル記述子の公開値と手動報告のエラー

[English](./issue-454-file-descriptor-gauge.md) | 日本語

既存の `FileDescriptorGauge::value()` で、開数と上限を正確な整数として受け取り、取得失敗を `Result` で判別できるようにする。既存の `MetricsKit::report_metrics()` も、報告中にファイル記述子の取得失敗に達したら呼び手に返す。前者で #353 と #338 の公開ゲージ部分、後者で #338 の報告部分を満たす。両方を独立に検査する。[#454](https://github.com/fraktor-io/fraktor-rs/issues/454)・[#353](https://github.com/fraktor-io/fraktor-rs/issues/353)・[#338 の決定](https://github.com/fraktor-io/fraktor-rs/issues/338#issuecomment-7234004713)

**手動報告の範囲は確定している。** 2026-11-30 のオーナー回答（Orca への回答、伝達）に従い、手動報告が返すエラーはゲージ取得失敗に限る。writer の write・flush の失敗は従来どおり呼び手に通知しない。直接の `ConsoleReporter::report` は引き続き writer の失敗を返す。これは Pekko の手動報告がゲージの例外を通し、出力先の Java PrintStream は通常の IOException を内部に記録することにも対応する。[MetricsKit.scala](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKit.scala#L96-L111)・[PrintStream](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/io/PrintStream.html)

## 指定版の再現と原典

Rust の基点は `bf10297f898268bb2f68f97a158f8404e79cfd51`、Pekko は v2.0.0（`9fbd2283`）、Dropwizard は Pekko の依存版 4.2.40。公開ゲージと直接報告・手動報告を別々に呼んだ結果を示す。非 Unix 相当の試験は macOS で取得関数に欠損を注入し、JVM には Unix インターフェースを持たない bean を渡した。

| 入力・入口 | 指定版 Rust | 原典 |
|---|---|---|
| macOS 子プロセスの soft limit が 9223372036854775807。max を直接読む | f64 として 9223372036854775808。ビット列は 0x43e0000000000000 | 同値を与えた bean で Long 9223372036854775807 |
| 同じ上限をコンソールへ出す | 十進の 9223372036854775807 | 同じ整数 |
| 非 Unix 相当、open / max / ratio を直接読む | いずれも f64 の NaN | open と max はそれぞれ ClassCastException。ratio は Double の NaN |
| 非 Unix 相当、3件を報告 | 直接は max のキーまで出して Err(Unsupported)。手動は同じ位置で出力が止まり、戻り値は () | 実行した reporter は同じ位置で例外。手動の reportMetrics はこれを呼び手に通す |
| 正常な読み、writer だけが失敗 | 直接は write の BrokenPipe、flush の TimedOut をそれぞれ返す。手動は双方とも () | PrintStream は通常の書込・flush の IOException を呼び手に投げない |

Pekko は open/max の getter を UnixOperatingSystemMXBean に対するメソッドハンドルで呼ぶ。Dropwizard の ratio は非 Unix bean を識別して NaN を返す。Unix bean なら getter を順に直接呼ぶため、その例外は呼び手に届く。分母 0 は RatioGauge 自身が NaN にする。[Pekko のゲージ](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSet.scala#L34-L64)・[Dropwizard の OS 分岐](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-jvm/src/main/java/com/codahale/metrics/jvm/FileDescriptorRatioGauge.java#L41-L48)・[分母の扱い](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/RatioGauge.java#L41-L48)

## 公開ゲージの契約

PR #528 で追加した `FileDescriptorValue` は、整数と浮動小数の成功値を区別する。既存の同種配列と登録済みゲージのどちらからも、キーを解析せずに値を扱える。`fraktor_testkit::metrics_kit` からゲージと一緒に公開する。

```rust
pub enum FileDescriptorValue {
    Open(u64),
    Max(u64),
    Ratio(f64),
}

// FileDescriptorGauge
pub fn value(&self) -> std::io::Result<FileDescriptorValue>;

// MetricsKit
pub fn report_metrics(&self) -> std::io::Result<()>;
```

`FileDescriptorMetricSet::gauges() -> [(&'static str, FileDescriptorGauge); 3]` は、従来の名前と順番（file-descriptors.open、.max、.ratio）でハンドルを返す。`measure_file_descriptors` は従来の3キーをまとめて登録し、登録の成否を `Result<(), MetricsError>` で返す。非 Unix でも登録は可能で、読みは後から行う。`registered_metrics()` の `BTreeMap<String, Metric>` と `Metric::FileDescriptorGauge(FileDescriptorGauge)` からも同じ value を呼べる。既存公開 enum の Metric と MetricsError の列挙子はそのままなので、これらに対する網羅 match に影響はない。新しい公開エラー型も要らない。[ゲージ配列](../../crates/actor-testkit/bundle/src/metrics_kit/file_descriptor/file_descriptor_metric_set.rs)・[登録と手動報告](../../crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_impl.rs)

| OS と読み | open または max | ratio |
|---|---|---|
| Unix で両方成功 | 該当する u64 をそのまま返す。0 も成功値 | 上限が正なら浮動小数の商。上限 0 なら Ok(Ratio(NaN)) |
| プラットフォームが非対応 | Err(Unsupported) | Ok(Ratio(NaN)) |
| Unix の実際の読み取りが失敗 | 要求した値の読みが失敗したときに、その io::Error を返す | open、max の順に必要な値を読み、最初の取得エラーを返す |

プラットフォームの識別は OS 境界で行う。Unix で実際の getter が Unsupported 相当のエラーを返した場合も取得失敗である。比率の分母ゼロ判定は二つの読みが成功した後に行う。整数から f64 への変換は比率の計算時だけとする。上限は getrlimit の soft 値を u64 で受け、無制限を負数に変換しない。open は現行のディレクトリ探索順と列挙用の1本の控除を保つ。両方のディレクトリを開けなければ最後の open エラー、選んだディレクトリで各エントリの列挙に失敗したらそのエラーを返す。getrlimit の失敗時は直後の OS エラーを取得する。[現行の読み](../../crates/actor-testkit/bundle/src/metrics_kit/file_descriptor_gauge.rs)

## 報告でどこまで出力し、誰にエラーを返すか

指定版では `report_snapshot` が直接報告の結果を `is_ok()` で `bool` にし、手動の `report_metrics` はその値を捨てていた。PR #528 以降、`report_once` と `report_snapshot` は失敗時に `ReportFailure` を返す。取得・write・flush・整形のどこで報告が止まったかは、その失敗が起きた箇所で記録する。各呼び出しの結果は次の表のとおり。同じ Unsupported という種類やエラー文字列から発生源を推測すると、書き込み失敗がゲージ取得失敗に見えてしまう。[現行のキット](../../crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_impl.rs)・[コンソールの出力処理](../../crates/actor-testkit/bundle/src/metrics_kit/console_reporter.rs)

`ReportFailure` は、失敗箇所を示す `ReportErrorSource` と元の `io::Error` を持つ。`render` はスナップショットを借用する。表示順はインデックスで決め、失敗した項目のエラーは `Mutex<Option<io::Error>>` から一度だけ取り出す。直接報告では取得・write・flush のいずれも元のエラーを移して返し、手動報告では取得エラーだけを移して返す。これにより、生の OS エラー番号や `io::Error::get_ref()` で調べられる具体型も呼び手に届く。種類と表示文からの作り直しではこの情報を失う。

| 入口 | ゲージ取得失敗 | write / flush 失敗 | 成功時 |
|---|---|---|---|
| ConsoleReporter::report | io::Result の Err。非 Unix の open/max は Unsupported | 元の io::Error を返す | Ok(()) |
| MetricsKit::report_metrics | Err。Unix の実エラーも取得元の情報を保持する | Ok(())。その回の出力は最初の失敗位置で終了する | Ok(())。レポーターなしは読みも出力も行わない |
| MetricsKit::report_and_clear_metrics | 取り出した計測を復元する | 同じく復元する | #534 以降は消去用のレジストリロックを取った時点の全登録を消す |
| 定期報告 | その回を終え、次の周期で再度報告する | 同じく次の周期へ進む | 従来の周期を続ける |

公開の直接報告は引き続き io::Result<()> で、Unix の open/max が従来 None に畳まれて Unsupported になった箇所は、実際の OS 障害を識別できるようになる。Unix で ratio 単独を出すときも、実際の取得障害は Err、非対応と分母 0 は成功した NaN として出力する。その他の既存の整形失敗は、直接報告では従来のエラー、手動報告では Ok(()) とする。手動報告はどの経路でも登録内容を保つ。

出力前のスナップショットでは FD の種類と一度読んだ値またはエラーを保持する。種類は失敗時の見出しにも必要になる。値を集める段階でエラーを返すと、すでに出るはずの見出しとキーを欠く。既存のセクション順・UTF-16 キー順で書き、該当キーの行を書き終えた直後に取得結果を取り出す。そこで失敗なら値の行と後続行は書かず、最後の flush にも進まない。writer がそれ以前に失敗すれば、その書き込み失敗が先に報告を止める。出力済みのバイトは残り、再試行では同じ行が二度出ることがある。Pekko はキーの出力後に getter を呼び、Rust は出力前に読む。原典と照合するのは、固定入力での出力済みバイトと失敗を返す位置である。[Pekko の出力順](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/PekkoConsoleReporter.scala#L62-L87)

clear は、原因を手動報告向けの Ok/Err に変換する前の成否を使う。失敗時は既存の restore_metrics が、報告中に同じキーで登録された新しい値を優先して元の計測を戻す。定期報告にも内部の結果を渡し、1回の失敗でスレッドを終了させない。#528 はロックを取る順序、停止・join の手順、並行登録の扱いを変えなかった。その後 #534 で成功時の消去範囲が変わった。[MetricsKit の設計](issue-183-metrics-kit.ja.md#報告の失敗の扱い)を参照。[Dropwizard の定期実行](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/ScheduledReporter.java#L203-L210)

## 既存の呼び手と移行注記

指定版で FD の value() を内部から使うのは報告用 reading の ratio 分岐。公開ゲージと報告が同じ読み取り結果の契約を使うようにし、再帰と二重取得を避ける。手動 report_metrics のクレート内の利用は metrics_kit_edge_case_test.rs の5か所と metrics_kit_spec.rs の1か所で、いずれも文として呼んでいる。正常系では返った Result の成功も検査する。外部で f64 の代入・演算をしていたコードは value()? の後に列挙子を照合する。従来の unit を要求する末尾式やコールバック、関数ポインタの型も更新が必要で、Result を文として捨てるだけでは unused_must_use の対象になる。

公開ゲージと手動報告の移行手順は当時 `docs/migration.md`（#2141 で削除）に掲載した。

## PR #528 の回帰条件

報告成功時の消去範囲は、その後の PR #534 で変更した。現在の条件は [MetricsKit の設計](issue-183-metrics-kit.ja.md#報告の失敗の扱い)を参照。

| 独立に与える入力 | 外から確認する結果 |
|---|---|
| 配列と登録済み Metric の両入口で open=2^53+1、max=2^63−1 | 元のキーと型付き列挙子が対応する。それぞれの整数リテラルと直接一致し、直接報告にも同じ十進文字列が出る |
| 非 Unix 相当。open のみ、max のみ、ratio のみ、3個すべてを順に別試行 | 登録は成功。open/max の公開値は各 Err(Unsupported)。ratio 単独は成功値の is_nan() が真で、直接報告も NaN を出して成功。3個の報告では直接・手動とも max キーの後で Err(Unsupported)、後続行なし |
| Unix 正常 42/1024 と 42/0 | 前者は Ratio(0.041015625)。後者では max 単独が Ok(Max(0))、ratio 単独が Ok(Ratio(NaN)) になり、is_nan() が真 |
| Unix の ratio 単独。open は Unsupported、max の供給元には 0 を設定 | 公開値は open の元の Err。取得元の呼び出し記録は [open] のみ。max の読みと分母ゼロ判定には進まない。非 Unix 相当の ratio は Ok(Ratio(NaN)) となるため、両入力を独立に検査する |
| Unix の ratio 単独。open は 42、max は Unsupported | 公開値は max の元の Err。呼び出し記録は [open, max] の各1回。上の open 失敗とこの max 失敗を ratio だけの直接報告でも別々に試し、各試行で ratio の見出しとキーの改行までが出力され、値・後続行はなく flush は0回 |
| Unix で max は正常、open は取得失敗。全3件を報告 | max の値、open のキー行まで出して取得エラーを返す。正常な側の整数は公開値でも読み取れる |
| 正常 writer、FD の取得だけが失敗 | 直接・手動とも取得元のエラーを返す。キー行まで出力し flush は0回、手動報告後の登録は3件 |
| 正常 FD、writer の write だけが失敗 | 直接は元の write エラー、手動は Ok(())。失敗前のバイトが残り flush は0回 |
| 正常 FD、本文を書き切った writer の flush だけが失敗 | 直接は元の flush エラー、手動は Ok(())。本文は全部残り flush は1回 |
| 混合条件。失敗したゲージのキー本文を書き切り、直後の改行を渡す write が最初のバイトで失敗 | 直接は元の write エラー、手動は Ok(())。出力末尾は改行のないキー本文。保存済みの取得エラーを返す位置には届かず、flush は0回 |
| 正常 writer、既存タイマーの整形だけが InvalidInput | timed_with_known_ops の ops=0 とし、タイマーが動作中のコールバックから報告する。負の経過時間で平均が i64::MIN に変換される。直接は ops/s の行の後で InvalidInput、avg の行は出ず flush は0回。手動は Ok(()) |
| レポーターなし | 手動は Ok(())。出力・取得とも0回 |
| clear の成功と、取得・write・flush・整形の4種類の失敗を各別試行 | 成功時は取り出した分が消える。各失敗では競合しない旧キーと値が復元される。スナップショット取り出し後に別スレッドで同名キーに異なる値を登録し、復元後にその新しい値と、別キーの旧値の両方を読む。整形の試行は上のタイマーが動作中に report_and_clear_metrics を呼ぶ |
| 定期報告の初回だけを取得・write・flush・整形で各別に失敗させ、次回は正常にする | 失敗箇所への到達を同期して確認し、次の周期の本文末尾と成功した flush を観測する。整形のケースでは初回の失敗後にタイマーを停止してから次回を通す。shutdown 完了後に出力は増えない |

取得・write・flush の3試行と混合条件では、発生元ごとに具体型の違うエラーを用意し、`ErrorKind::Unsupported` と表示文をすべて同じにする。各入口を新しい試行で呼び、返った Err の内部をダウンキャストして、表が指定する元の具体型と識別値を照合する。生の OS エラーを使う試行では注入した番号と `raw_os_error()` の一致を検査できる。発生元の選択と、元の情報の保持を別々に判定する。

既存の R6/R7 は render に与えた読みを、R6w は直接報告を検査する。公開ゲージの精度と失敗、手動報告のエラー伝播にはそれぞれ専用の観測が要る。固定入力は試験ごとに隔離し、ホストの soft limit や実行中の他スレッドの FD 数に依存させない。[既存の render 試験](../../crates/actor-testkit/bundle/src/metrics_kit/console_reporter_test.rs)・[既存の出力試験](../../crates/actor-testkit/bundle/tests/console_reporter_output_test.rs)
