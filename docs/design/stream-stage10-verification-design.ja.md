# stream 段 10 検証設計書：io の順方向仕様鎖・クリーンルーム Quint・port／adaptor／バンドル境界・Lean 4 引き継ぎ契約（#79）

[English](stream-stage10-verification-design.md) | 日本語

> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

- **対象 Issue**: #79（親: legacy-1842、`docs/design/stream-port-plan.md` 段 10）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 10A（順方向仕様鎖 6 ドメイン・クリーンルーム Quint 6 仕様・`quint-verify/io_*.json`・`mbt-replays/stream-io-*.json`）から段 10B 以降（`fraktor-stream-port`・`fraktor-stream-adaptor-std`・`fraktor-stream-adaptor-tokio`・バンドル `fraktor-stream` の作成、実装、Lean 4、MBT、Pekko Spec 移植）への引き継ぎ契約。
- **Lean 対象外（厳格 4 類 ③）**: 段 10A は仕様・設計文書・Quint 定義と登録だけを足す。製品の Rust コードも Lean 4 の証明も含まない。§4 の判定は段 10B 以降で `fraktor-stream-domain` に切り出して Lean 4 で証明する。

---

## 1. 6 ドメイン分割と 27 Spec（100% 割当）

| # | ドメイン名（`specs/requirements/`） | `domain_code` | `.qnt`（`crates/stream/kernel/specs/`） | 再生の登録（`mbt-replays/`） | Spec 数 | 静的ケース数 |
|---:|---|---|---|---|---:|---:|
| 1 | `stream_stage10_framing` | `SFR` | `io_framing.qnt` | `stream-io-framing.json`・`-negative.json` | 3 | 58 |
| 2 | `stream_stage10_compression` | `SCO` | `io_compression.qnt`・`io_inflate.qnt`・`io_zstd_decompression.qnt` | `stream-io-compression*.json`・`stream-io-inflate*.json`・`stream-io-zstd-decompression*.json` | 10 | 56 |
| 3 | `stream_stage10_file_io` | `SFI` | `io_file.qnt` | `stream-io-file.json`・`-negative.json` | 2 | 22 |
| 4 | `stream_stage10_stream_converters` | `SSC` | `input_stream_sink_contract.qnt`・`input_stream_source_contract.qnt`・`output_stream_sink_contract.qnt`・`output_stream_source_contract.qnt` | `stream-input-stream.json`・`stream-input-stream-sink.json`・`stream-input-stream-source.json`・`stream-output-stream-sink.json`・`stream-output-stream-source.json` と、それぞれの `-mutants.json` | 4 | 47 |
| 5 | `stream_stage10_tcp` | `STC` | `io_tcp.qnt` | `stream-io-tcp.json`・`-negative.json` | 1 | 26 |
| 6 | `stream_stage10_tls` | `STL` | `io_tls.qnt` | `stream-io-tls.json`・`-negative.json` | 7 | 80 |
| — | **合計** | — | **8** | **16** | **27** | **289** |

- 静的ケース数は `requirements_trace.py snapshot` の数え方による。289 件はすべて `links.yaml` の `source_cases` でシナリオと `GAP-*-001`（#79、未移植）に結んだ（`requirements_trace.py check --all` で穴 0）。
- Issue 本文の 291 件との差 2 件は `TcpSpec.scala:696`（`bind and unbind correctly`）と `TcpSpec.scala:892`（`show host and port in bind exception message`）。どちらも `" in EventFilter[...].intercept {` の形で、スナップショットの正規表現が拾わない。legacy-1846 の数え直しで台帳に入れ、段 10E で移植する。
- `DeflateAutoFlushSpec`・`GzipAutoFlushSpec`・`ZstdAutoFlushSpec` はファイルの中のケースが 0 件。ケースは別ファイルの抽象クラス `CoderSpec` から継承するので、ノードだけを `stream_stage10_compression` が受け持つ。
- ドメインの名前は段 10 の範囲を区別するため `stream_stage10_` を前に付けた（段 4A〜6A は接頭辞なし）。
- 段 10 の外への依存 GAP：`GAP-STC-002`（TcpSpec 全件、actor 側の `IO(Tcp)` #61）、`GAP-SFI-002`（dispatcher の既定と上書き、blocking-io dispatcher #17）。
- TLS 系 7 Spec の静的 80 件のうち、`TlsEngineSelectionSpec` の 2 件を除く 78 件は除外しない（2026-12-09 のオーナー承認の引き継ぎ「TLS 残 83 件」。83・85 は `stream-port-plan.md` の数え方による）。`GAP-STL-002` で段 10B の前の実装の試行と一次実測に結ぶ。`TlsEngineSelectionSpec` の 2 件は条件付き除外が承認されているが、承認の記録が台帳の行に無いので `excluded` にせず、`GAP-STL-003` と pure def `configuredEngineSource` に結んだ。

---

## 2. Rust 固有の異常遷移 3 観点（2026-12-10 オーナー承認）の反映

各 `.qnt` は 3 観点を遷移と不変条件で持ち、それぞれに負の対照の run（`bug*Test`）がある。③ の再入のうち `EARS-SFR-007`（`ByteStringParser` のループは1回のハンドラ呼び出しの中で末尾再帰で進む、`ByteStringParser.scala:108-122`）と `EARS-SCO-002`（放出待ちの pull は上流への pull だけ、`CompressionUtils.scala:50-56`）は、原典ではハンドラが単一スレッドで入れ子にならないこと（GraphInterpreter の約束）から出る性質で、Rust ではコールバックの再入として壊れうるので要求として明示した。原典の振る舞いを変える要求ではない。

| `.qnt` | ① `pop` 後〜完了前（in-flight・deferred） | ② 投入後の未実行 `Drop`（close・half-close・cancel） | ③ コールバック内の再入 |
|---|---|---|---|
| `io_framing` | `beginEmit`→`finishEmit`：emitMultiple の後始末の前に完了しない（`noCompletionWhileEmitting`） | `downstreamCancel`：待っているフレームを放出せずに捨てる（`cancelDropsQueuedFrames`） | `reentrantPull`：解析ループの最中の pull を入れ子にしない（`noNestedParse`）、`parseNoProgress` の上限（`parseLoopBounded`） |
| `io_compression` | `encUpstreamFinish`→`encEmitFinal`：finish の出力を放出してから完了（`finalBlockBeforeCompletion`） | `encStop`・`encSetupFails`：native の文脈と辞書をちょうど1回閉じる（`stopReleasesNativeContext`・`nativeContextClosedAtMostOnce`） | `encReentrantPull`：最後のブロックの放出待ちに圧縮器を呼ばない（`noCompressAfterFinish`） |
| `io_file` | `srcBeginEmit`→`srcFinishEmit`：先読みチャンクを全部送ってから完了（`sourceCompletesAfterAllChunks`） | `sinkAbruptStop`：書き込み前の要素を持ったまま止まってもチャネルを1回閉じて失敗（`stoppedSinkClosedOnce`・`sinkSuccessOnlyWithoutPendingWrite`） | `srcReentrantPull`：emitMultiple の最中の pull で先読みしない（`readAheadBounded`） |
| `input_stream_sink_contract` | `readerReads`：読み切ったチャンクだけをステージに知らせる（`tellsOnlyOfFinishedChunks`） | `streamStops`：待っている読み手を失敗で起こす（`timesOutOnlyWithoutNews`）。`asOutputStream` の待っている書き手は、Pekko と同じく起こさない（`output_stream_source_contract`） | `stageHearsTheReader`：枠の無いチャンクを求めず、pull を重ねない（`asksOnlyWithRoom`） |
| `io_tcp` | `pushBytes`→`writeAck`：WriteAck の前に次の Write も close も送らない（`singleWriteInFlight`・`closeOnlyAfterWritesDrained`） | `upstreamFinish` を接続の前に受けても何も送らず、接続の後に close（`noCommandBeforeConnection`） | `writeAck` の中で貯めたバイトを次の 1 つの Write として送る（`singleWriteInFlight`） |
| `io_tls` | `userPush`→`wrapAccepted`：受け付け済みの平文を暗号化してから送信側を閉じる（`acceptedPlaintextDrainedBeforeClose`） | `completeStage`・`failTls`：転送バッファをプールへ1回だけ返す（`buffersReleasedOnce`） | `unwrapNeedsWrap`：unwrap→wrap の再入を上限で止める（`reentriesBounded`） |

---

## 3. crate 境界（`fraktor-stream-port`・adaptor・バンドル）：案 A で確定

`docs/design/stream-port-plan.md` §1.5 の依存の表では、`fraktor-stream-adaptor-std`・`-tokio` が依存できるのは `fraktor-stream-port` だけで、kernel にも stream の DSL にも依存できない。だから io のステージの状態機械（GraphStage の論理）は adaptor に置けず、kernel かバンドル `fraktor-stream` のどちらかに置くことになる。同じ表の §1.4 は「ファイル・TCP・TLS・`InputStream` の橋渡し・圧縮」を「no_std にできない（adaptor-std・adaptor-tokio）」とし、「ブロックする変換」も no_std にできないとする。2026-12-10 にオーナーが **案 A** を承認し、境界はこれで確定した。比べた 2 案を記録として残す。

| 案 | ステージの状態機械 | OS の入出力 | MBT の再生 | 計画 §1 との関係・費用 |
|---|---|---|---|---|
| **案 A（2026-12-10 オーナー承認で採用）**：kernel ＋ sans-IO の port | `fraktor-stream-kernel`（no_std・alloc）。port の trait object 越しに入出力を呼ぶ | `fraktor-stream-adaptor-std`・`-tokio` が `fraktor-stream-port` の trait を実装 | `fraktor-stream-kernel` の試験で偽の port を使い、`.qnt` の run を OS なしで再生できる | §1.5 の依存の表には合う。§1.4 の「io は no_std にできない」は、入出力そのもの（adaptor）に限ると読み替える変更になる。kernel に io の状態機械が入るぶん kernel が大きくなる |
| 案 B（不採用）：バンドル | `fraktor-stream`（std）にステージを置き、adaptor の port を直接使う | 案 A と同じ | `fraktor-stream` の試験で再生する。偽の port は同じく使える | §1.4 の文言どおり。no_std の利用者は io のステージを持てない。バンドルが利用者向けのまとめ以上の論理を持つ |

どちらの案でも、**ブロックする半分は kernel に置かない**。`asInputStream` の読み手の待ち（`InputStreamSinkStage.scala:171`・`:232` の `poll` の待ち）と `asOutputStream` の書き手の待ち（`OutputStreamSourceStage.scala:85` の `Semaphore.tryAcquire`）は、スレッドを止める待ちなので adaptor-std の `std::sync` で作る（`parking_lot` は使わない）。kernel（案 A）またはバンドル（案 B）に置くのは、待ち行列への投入・pull の可否（`hasRoom`）・許可の数え方というステージ側の判断だけ。

段 10A の 12 の再生の登録は案 A に合わせて `package: fraktor-stream-kernel` で書いた。

| crate | 案 A で置くもの | 置かないもの |
|---|---|---|
| `fraktor-stream-domain` | §4 の純粋な判定。`no_std`、依存なし | 状態・I/O |
| `fraktor-stream-port`（新規、`no_std`、依存なし） | `FileChannelPort`（open・位置指定の read・write・close）、`BlockingByteSourcePort`／`BlockingByteSinkPort`（`InputStream`・`OutputStream` の橋渡しの OS 側）、`TcpConnectionPort`（connect・ack つき write・`Close`／`ConfirmedClose`／`Abort`・受信イベント）、`TlsEnginePort`（`SSLEngine` の形の wrap／unwrap／handshake status／close_inbound／close_outbound）、`CompressionCodecPort`（compress・flush・finish・close と inflate） | 実装、`std` |
| `fraktor-stream-kernel` | framing・JSON scanner・`ByteStringParser`・圧縮と復号のステージ・FileSource／FileSink のステージ・StreamConverters のステージ側・TCP の接続ステージ・TLS の phase machine。`#[cfg(feature = "std")]` を置かない | OS の型、ブロックする待ち |
| `fraktor-stream-adaptor-std`（新規） | `std::fs` の file port、`std::io::{Read, Write}` の橋渡しとブロックする待ち、`std::net` の TCP port（試行の結果による）、TLS engine port（試行の結果による）、圧縮 codec port | ステージの状態機械 |
| `fraktor-stream-adaptor-tokio`（新規、feature `tokio`） | tokio の TCP port（試行の結果による） | 同上 |
| `fraktor-stream`（バンドル、新規） | adaptor の port を kernel のステージへ配線する利用者向けの `FileIO`・`StreamConverters`・`Tcp`・`TLS`・`Compression` と、blocking-io dispatcher の既定 | 再エクスポート（利用者向けのまとめはリリース前の別作業） |

段 10B の前に試して決める項目（Issue #79 の受け入れ条件。段 10A では決めない）：

1. **TCP を std と tokio のどちらで作るか。** `TcpConnectionPort` は ack つき write と close の種類だけを持ち、どちらの実装も同じ port の裏に置ける。試行では TcpSpec の half-close 4 件（175・209・241・277 行）を両方で流し、観察の差を一次実測で出す。
2. **TLS をどの実装で原典と同じ観察にするか。** `TlsEnginePort` は `SSLEngine` と同じ wrap／unwrap の形にする。`rustls` の `Connection` は sans-IO なのでこの形に合う見込みだが未測。`TlsTransportOutputCancelSpec`・`TlsGraphStageIsolatedSpec` の打ち切り報告と TLS 1.2 の再交渉（`NegotiateNewSession`）が同じに観察できるかを試行で測り、オーナーへの判断材料にする（`GAP-STL-002`）。
3. **圧縮の実装と外部依存。** 2026-12-11 にオーナーが案 3A を承認した（オーナー承認。codec は `fraktor-stream-adaptor-std` に置かず、独立 crate に隔離する。deflate・gzip は `fraktor-stream-adaptor-deflate`（`miniz_oxide`、純 Rust、no_std）と kernel の自前の gzip ヘッダ・CRC-32、zstd は `fraktor-stream-adaptor-zstd`（`zstd` crate、libzstd、MIT/Apache-2.0）。`fraktor-stream-kernel` と `fraktor-stream-adaptor-std` の外部依存は増やさず、`parking_lot` は使わない（`scripts/check_crate_dependencies.py` の `EXTERNAL_ALLOWED` が強制する）。
4. **blocking-io dispatcher（#17）。** FileIO と StreamConverters の既定の dispatcher は actor 側の #17 が入ってからバンドルで配線する（`GAP-SFI-002`）。

---

## 4. `fraktor-stream-domain` + Lean 4（`sorry 0`）引き継ぎ対象（7 モジュール・24 定理）

翻訳元はどれも `.qnt` の `pure def` で、Quint では値だけを確かめている。段 10B 以降の実装 PR で、判定を `fraktor-stream-domain` に切り出して同じ PR で Lean 4 で証明する。

| モジュール | 翻訳元（`.qnt` の pure def） | 実装段 | 定理数 | 主な定理 |
|---|---|---|---:|---|
| `framing` | `io_framing`：`lengthFieldDecision`・`delimiterOverflow`・`outerByteClass` | 10B | 6 | 最大長超過が負の長さより優先・負の長さは computeFrameSize 指定時に無視・最小チャンク長未満の拒否・受け付けの必要十分条件・区切りなしの超過判定の単調性・外側のバイト分類が 3 値で閉じる |
| `byte_string_parser` | `io_framing`：解析ループの上限（`RECURSION_LIMIT`） | 10B | 1 | 要素を出さない段が上限回続けば必ず失敗に至る |
| `compression` | `io_compression` の `zstdSettingsValid`・`zstdDecompressionSettingsValid`・`dictionarySliceValid`・`dictionaryShape`・`compressedOutputPushes` | 10B-2 | 本文 §6 | level と windowLog の範囲、既定の windowLog 0、辞書スライスの範囲と offset・length の組、圧縮結果を push する条件 |
| `compression` | `io_inflate` の `gzipHeaderDecision`・`gzipFlagSet`・`gzipTrailerDecision`・`crc32Update` | 10B-2 | 本文 §6 | method に先立つ magic の検証、FLG のビット、trailer の CRC-32 と ISIZE（2^32 で割った余り）、分割しても同じ CRC-32 更新結果 |
| `compression` | `io_zstd_decompression` の `zstdFinishDecision`・`zstdOutputPending` | 10B-2 | 本文 §6 | 上流完了時の判定と保留出力の有無 |
| `file_io` | `io_file`：`isEndOfFile`・`selectDispatcher` | 10B-1 | 2 | 短い読み込みと 0 以下の読み込みが EOF・属性の上書きが既定に勝つ |
| `converters` | `input_stream_sink_contract`：`hasRoom`・`readerMisreads` | 10B-1 | 3 | 空き 1 以下では pull しない・pull 中は pull しない・読み込み引数の範囲 |
| `tcp` | `io_tcp`：`upstreamFinishCommand`・`downstreamCancelCommand` | 10E | 3 | ConfirmedClose は half-close で読み側が開いているときだけ・full-close の取り消しは書き込み中なら保留・half-close の取り消しは上流完了かつ書き込みなしのときだけ Close |
| `tls` | `io_tls`：`shouldReportInboundTruncation`・`transportOutputCancellationReady`・`hasCompleteTlsRecord`・`configuredEngineSource` | 10F | 5 | 打ち切り報告は確立済みかつ未閉のときだけ・取り消し処理の可否・ヘッダ 5 バイト未満は不完全・TLS でない先頭は完全扱い・空白でないプロパティが勝つ |

**厳格 4 類による `Lean 対象外`**（Quint と MBT と試験で受け持つ）：

- ① 内部可変性・スレッド・並行：`InputStreamSinkStage` の `LinkedBlockingDeque`、`OutputStreamSourceStage` の `Semaphore`、`AsyncCallback` の配送（4 つの変換の契約と MBT で受け持つ）。ロックの外に出せる判定（`may_pull`・`is_valid`）は対象外にせず §4 の `converters` に入れた。
- ② I/O・FFI・外部環境：ファイルのチャネル、OS のソケット、TLS エンジンの暗号処理、zstd の native 文脈（port の裏。`io_file`・`io_tcp`・`io_tls`・`io_compression` の状態機械と MBT で受け持つ）。
- ③ 段 10A そのもの（仕様・設計文書・Quint 定義と登録だけ）。

---

## 5. MBT 再生の形

- 再生の登録は `.qnt` 1 つにつき正（`stream-io-<x>.json`、`role: positive`）と負の対照（`stream-io-<x>-negative.json`、`role: negative`）の 2 つ。`layer: runtime`、`mode: quint-connect`、`job: check`・`step: cargo test`（CI の `quint-connect MBT` の段は `fraktor-stream-kernel` の試験を流さないので、段 2B の `stream-graph-interpreter.json` と同じ `cargo test` に載せる。段 10B-1 で io_framing・io_file の 4 登録をこの形に直した）、`package`・`target_crate` は `fraktor-stream-kernel`（§3 の案 A）、試験は `crates/stream/kernel/tests/io_<x>_mbt_test.rs` の `io_<x>_runs_replay_on_interpreter` と `io_<x>_rejects_negative_controls`。
- §3 の案 A のとおりステージの状態機械を kernel に置き、試験は偽の port で `.qnt` の run を再生する。adaptor の実物の入出力は adaptor の結合試験と原典 Spec の移植で確かめる。
- どの登録にも `selection_tracking_issue: 1900` がある。各実装 PR は、その PR で足した MBT 再生が CI に選ばれるようになった同じ PR で対応する登録の `selection_tracking_issue` を外す（`docs/design/stream-port-plan.md` §4.6）。
- `scripts/check_mbt_gate.py`（CI には入っていない構造検査）は、段 10A の 12 登録について `DEAD_REGISTRATION`（試験のファイルがまだ無い）を 12 件出していた。段 10B-1 で io_framing・io_file の試験を足して 8 件、段 10B-2 で io_compression の試験を足して 6 件になった。残りはストリームの変換・io_tcp・io_tls の 6 登録で、試験のファイルは後の実装 PR で足す。それ以外の指摘（`INVALID_SCHEMA`・`LAYER_CRATE_MISMATCH`・`MISSING_NEGATIVE_CONTROL` など）は 0 件。

---

## 6. 段階 PR 引き継ぎ順（段 10A → 段 10B〜10F）

1. **段 10A（本設計の対象）**: 6 ドメインの仕様鎖、6 `.qnt`、6 `quint-verify/io_*.json`、12 `mbt-replays/stream-io-*.json`。製品コードなし。
2. **段 10B-1（2026-12-10 オーナー承認の案 A）**: 試行（TCP の std／tokio、TLS 実装、圧縮の依存）の一次実測と判断の材料、`fraktor-stream-port`・`fraktor-stream-adaptor-std`・バンドル `fraktor-stream` の作成、framing と `ByteStringParser`（`SFR` の 3 Spec、58 件中 56 件）、FileIO（`SFI` の 2 Spec、22 件中 18 件）、StreamConverters の `fromInputStream`・`fromOutputStream`（`SSC` の 2 Spec、17 件中 16 件）、`domain::framing`・`domain::byte_string_parser`・`domain::file_io`・`domain::converters`（12 定理）、`io_framing`・`io_file` の MBT 再生と負の対照、`stream-io-framing*.json`・`stream-io-file*.json` の `selection_tracking_issue` 解除。残りは `GAP-SFR-002`（BidiFlow、#74）、`GAP-SFR-003`（throttle、#75）、`GAP-SFI-002`（blocking-io dispatcher、#17）、`GAP-SSC-002`（#17）、`GAP-SSC-003`（`asInputStream`・`asOutputStream` は `getAsyncCallback` が要る、#75）。
3. **段 10B-2 圧縮（案 3A、オーナー承認**: 圧縮（`SCO` の 10 Spec、56 件中 55 件が通り、原典 v2.0.0 自身が pending の 1 件（`CoderSpec.scala:93-96`）は写さず、その入力に対する原典の復号器の振る舞いを `emits_decoded_prefix_then_fails_on_corrupt_subsequent_block` で確かめる、`GAP-SCO-003`、#1228）。`fraktor-stream-port` の codec port（`DeflaterPort`・`InflaterPort`・`DeflateCodecFactoryPort`・`ZstdCompressContextPort`・`ZstdDecompressContextPort`・`ZstdDictCompressPort`・`ZstdCodecFactoryPort`）、kernel の `kernel::compression`（`CompressorStage`・`DeflateCompressor`・`GzipCompressor`・`ZstdCompressor`・`InflateDecoderStep`・`ZstdDecompressorStage`・設定と辞書）、`fraktor-stream-adaptor-deflate`・`fraktor-stream-adaptor-zstd`、バンドルの `dsl::Compression`、`domain::compression`（Lean 4 で証明）、`io_compression`・`io_inflate`・`io_zstd_decompression` の MBT（Quint の run を実ステージと台本付き codec port で再生し、変異トレースを退ける）、登録の解除。`ByteStringParser` の `ParseStep::on_truncation` は完了も選べる `Truncation` を返し、`on_stop` で段の停止に資源を返す（`DeflateDecompressor` の `onTruncation = completeStage()` と `postStop = inflater.end()`）。
4. **段 10D（#17・#75 依存）**: FileIO と StreamConverters の残り（dispatcher の 4 件、`emit as soon as read`、`asInputStream`・`asOutputStream` の 30 件）、ストリームの変換の MBT と登録の解除。`domain::file_io`・`domain::converters`（5 定理）は段 10B-1 で入れた。
5. **段 10E（#61 依存）**: TCP（`STC`）、`domain::tcp`（3 定理）、`io_tcp` の MBT、登録の解除、`TcpSpec.scala:696`・`:892` の 2 件の移植。
6. **段 10F（TLS 試行の判断の後）**: TLS（`STL` の 7 Spec）、`domain::tls`（5 定理）、`io_tls` の MBT、登録の解除、#79 の完了確認（残る `selection_tracking_issue` 0）。

---

## 7. 段 10A 検証実測記録（Apalache 48s 上限・負の対照ミュータント）

全 6 仕様について `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant`（Apalache、Mac）と `--step=mutantStep` を実測した。壁時計は `quint verify` の起動から終了まで。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]`（`max_steps=6`） | Apalache ミュータント（`--step=mutantStep`） | ミュータントと破れる不変条件・反例の状態 |
|---|---:|---|---|---|
| `io_framing.qnt` | 16 passing | `[ok]` 5.95s（壁時計 6.75s） | `[violation]` 3.93s（壁時計 4.91s） | `bugCompleteWithTruncatedFrame` → State 3 で `completionLeavesNoTruncatedFrame` が破れる |
| `io_compression.qnt` | 15 passing | `[ok]` 5.31s（壁時計 6.08s） | `[violation]` 3.44s（壁時計 4.16s） | `bugCompleteTruncatedMember` → State 2 で `decoderCompletesOnMemberBoundary` が破れる |
| `io_file.qnt` | 17 passing | `[ok]` 4.84s（壁時計 5.64s） | `[violation]` 4.35s（壁時計 5.19s） | `bugCompleteBeforeChunksDelivered` → State 5 で `sourceCompletesAfterAllChunks` が破れる |
| `io_stream_converters.qnt`（#3843 で 4 つの変換の契約に置き換えた） | 21 passing | `[ok]` 7.35s（壁時計 8.25s） | `[violation]` 5.62s（壁時計 6.54s） | `bugAckPartialChunk` → State 5 で `ackOnlyAfterChunkConsumed` が破れる |
| `io_tcp.qnt` | 15 passing | `[ok]` 3.91s（壁時計 4.67s） | `[violation]` 3.65s（壁時計 4.53s） | `bugCloseWithWriteInFlight` → State 3 で `closeOnlyAfterWritesDrained` が破れる |
| `io_tls.qnt` | 21 passing | `[ok]` 7.99s（壁時計 8.81s） | `[violation]` 5.64s（壁時計 6.49s） | `bugCloseOutboundDroppingAccepted` → State 3 で `acceptedPlaintextDrainedBeforeClose` が破れる |

- 最も遅い `io_tls.qnt` でも 8.81s で、CI の目安 60 秒の 80%（48 秒）を大きく下回る。`quint-verify/io_*.json` の `timeout_sec` は段 6A と同じ 48。
- ミュータントのほかに、各 `.qnt` は EARS ごとの負の対照の run（`bug*Test`）を持ち、`quint test` で不変条件が破れることを確かめている（`links.yaml` の `negative_control_runs`）。
