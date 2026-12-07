# AetherDB for Go

AetherDB はバイト列のキーと値を単一ファイルに保存する組み込みデータベースです。ブランチの作成、過去のコミットの読み取り、スナップショットと更新の並行利用に対応します

`Open` でファイルを開き、`Update` のコールバックで更新し、`View` で読み取ります。`SnapshotAt` で取得したスナップショットは呼び出し側で閉じます。スナップショットから取得したバイト列は読み取り専用で、スナップショットを閉じるまで有効です

`DiffCommits` と `DiffBranches` は、反復開始時に両端を同じ世代で解決し、キーのバイト順で差分を返します。インライン値は生の値を、Blob は32バイトのアドレスと判別フラグを返します。反復が進んだ後も使うバイト列はコピーしてください。キャンセル可能な差分取得には `db.DiffCommitsContext(ctx, from, to)` または `db.DiffBranchesContext(ctx, from, to)` を使います。nil コンテキストでは `ErrInvalidQuery` を返します。キャンセル後も反復を続けると `ctx.Err()` を 1 回返します。ループを抜けると読み取り参照を直ちに解放します

`Hash32.String()` はダイジェストを小文字 64 桁の 16 進文字列にします。`ParseHash32` は大文字と小文字を受理し、ゼロ値も復号できます。64 桁の 16 進文字列に一致しない入力は `ErrInvalidHash` を返します

`Merge(target, source)` は target、source の順で親を記録します。`WithFastForward()` を指定すると祖先から先端へ直接進み、`WithResolver` で競合の解決方法を指定できます。既定では全競合のキーと値を所有する `*MergeConflictError` を返します。`DeleteBranch` で `main` 以外のブランチを削除できます

`Compact(ctx, RetentionPolicy{})` は、全公開ブランチの全履歴を保持してファイルを置換します。取得済みのスナップショットと反復中の差分は元のファイルで読み取りを続けます。置換後に新しく開けるスナップショットは保持した履歴のコミットに限られます。`Options.AutoCompact.Enabled` でファイルの成長時の自動実行を有効にできます。従来の位置指定の初期化は `Options{FS: fs, Clock: clock}` のようにフィールド名を指定してください。独自ストレージは `CompactFS` を実装すると置換に対応できます。置換の成否が不明な場合は `ErrCompactUnknown` が返るため、データベースを閉じて開き直します

`KeepLastCommits` で保護対象の先端を1件目とする世代数を、`KeepDuration` で親をたどる期間を指定できます。併用時は両方の保持範囲の和集合を残します。公開先端、遠隔更新の保留候補、未解決の競合を解消するための祖先は保護されます。自動コンパクションと `aetherctl compact --keep-last N --keep-duration D` にも同じ条件が適用されます

`db.ExportSnapshot(ctx, path, SnapshotExportOptions{Policy: RetentionPolicy{KeepLastCommits: 1}})` で書き手の履歴を保持したまま独立した DB を配布できます。出力から保留 CAS を除外し、`Branches` で `main` を含むブランチを選べます。静止中の DB では `ReadOnlyDB.ExportSnapshot` と `aetherctl snapshot --out release.db --keep-last 1 data.db` が書き手ロックを取らずに動作します。書き出しは候補を検証した後、出力ファイルを権限 `0600` で原子的に置換します。リネーム後の親ディレクトリ同期に失敗すると `ErrCompactUnknown` を返します。この場合は出力のクラッシュ後の永続性が未確定で、元 DB での処理は続行できます

検証済みの配布用 DB には可搬なチャンク索引 `<db>.cidx` を同梱できます。`SnapshotExportOptions{WriteChunkIndex: true}` または `aetherctl snapshot --with-index --out release.db data.db` を指定します。本体の永続化後に索引公開が失敗した場合、`ExportSnapshot` は本体の確定統計と `ErrChunkIndexPublish` に一致するエラーを返します。`aetherctl index build release.db` で索引を再生成できます。`index build` と `index clean` は既存 DB の書き手ロックを取得します

信頼できる DB と索引の組には `Options{VerifyMode: VerifyLazy}` または `OpenReadOnlyWithOptions(ctx, path, ReadOnlyOptions{VerifyMode: VerifyLazy})` を指定できます。起動時に索引、物理ログの先頭・末尾、管理木とそのコミット先端を検証し、各チャンクの符号化・パディング・ハッシュは初回読取時に確認します。木の読取では通過する親子のキー境界も検査します。索引が不在、旧世代、または使用不能なら全量復旧します。未信頼の入力や全グラフ・件数の照合には既定の `VerifyOnOpen`、`db.Verify(ctx)`、`ReadOnlyDB.Verify`、または `aetherctl verify` を使用します。書き込み可能な遅延オープンには `DurabilityFull` が必要です

`db.WriteChunkIndex(ctx)` は現在の世代を同期して索引を生成します。`Options.PersistChunkIndex` はコンパクションとクローズ時に索引を更新します。通常の更新では差分をメモリ上に保持し、既存の Snapshot は元のマッピングを借用し続けます。索引に対応していない独自ストレージでは遅延オープン時に全量復旧し、明示的な索引書き込みには `ErrChunkIndexUnsupported` を返します。バイト配置と固定ベクタは[形式仕様](spec/FORMAT.md#optional-chunk-index-sidecar-cidx)を参照してください

半開区間のキーを降順に読むには `ReverseScan`、`ReverseScanSeq`、`Collection.ReverseScan` を使います。独自の読み手は `ReverseScanner` を実装すると降順で逐次読み取りできます。それ以外の読み手は指定範囲をコピーして逆順に返します。生成クエリでは `Desc()` で主キー降順を選べます

Linux、macOS、FreeBSD、OpenBSD、NetBSD、DragonFly BSD の `Open` は DB 本体を排他ロックします。運用 CLI を含む2番目の書き手は `ErrAlreadyOpen` を受け取ります。現行ファイルを参照する Snapshot がある間はロックが続きます。`OpenReadOnly` と `OpenReadOnlyContext` は、既存ファイルをロックや修復を伴わずに開きます。ハンドルと全 Snapshot を閉じ、すべての差分反復を終えるまで、書き手の停止を維持するか整合コピーを使用してください

`db.Batch(ctx, branch, fn)` は同じブランチへの並行更新をまとめます。既定では最大128件、合流待ちは最大5ミリ秒で、`MaxBatchSize` と `MaxBatchDelay` で調整できます。コールバックのエラーや panic の際は各処理を1回再実行する場合があるため、コールバックはべき等に記述してください。単独のコールバックは1回だけ実行します。`runtime.Goexit()` を呼んだコールバックの書き込みは破棄し、その呼び出し元の goroutine を終了します。公開時に `ErrCommitUnknown` が起きると全員に同じ候補ハッシュが返り、再オープンして先端を確認できます

既定の `DurabilityFull` はコミットごとに同期します。`Options{Durability: DurabilityNormal}` ではプロセス異常終了や電源断で、直近の完全同期以降のローカル更新が失われる可能性があります。アプリケーションで永続化が必要な時点に `db.SyncToDisk(ctx)` を呼びます。正常な Close、コンパクション、キャッシュのフラッシュ、遠隔同期によるローカル公開も完全同期の境界です

新規 DB は Core Format v1 を使います。`Open(path, nil)` で生キーと型付きテーブルの両方を扱えます。統合前の DB ファイルとリモートのコミットは互換性がありません。旧データを保全する場合はローカルファイルを分け、HTTP CAS ストアまたは S3 のバケットやプレフィックスも分けます。保留中のリモート更新は切り替え前に元のストアで確定してください。コンパクションの復旧は、DB の親ディレクトリで名前を変更できる主体が信頼できることを前提とします

`Update` 内で `tx.SetSchema` と `tx.Table(id)` を使うと、行と生キーの変更をまとめて公開できます。`RecordBuilder` にフィールド順で値を渡します。`snapshot.Table(id)` で取得した行は借用値で、各型のアクセサは値の有無も返します。既存テーブルには末尾に NULL 許可の列を追加できます。生キーの差分は `DiffCommits` と `DiffBranches` で取得します。`DiffTableCommits` と `DiffTableBranches` は対象テーブルを比較し、Blob に格納した行も解決します。生成コードでも型付き差分、トランザクション内の点引き、行の所有コピーを利用できます。行の競合には `WithRowResolver` を使います

`Push`、`Pull`、`Sync` は `Remote` とブランチ履歴を同期します。`httpcas` はクライアントと永続ストア用の HTTP Handler を提供します。`s3remote` は静的認証情報または認証情報を更新するコールバックで S3 と Cloudflare R2 のリクエストに署名します。バケットを一覧取得でき、対象プレフィックスの `chunks/` と `refs/` のオブジェクトを読み書きできる権限が必要です。参照されるチャンクは履歴を保持する期間中、同じ内容で保存してください。R2 の署名リージョンは `auto` です。同じプレフィックスの `hints/` に対する読み取りと条件付き作成を許可すると、長い履歴の Pull で親コミットを先読みできます。ヒントへのアクセスを許可していないバケットでも同期できます

既定で全履歴を取得します。`SyncOptions{Mode: SyncPartial}` で部分取得を選べます。再オープン時に `Options.Remote` を指定すれば遅延取得を続けられ、オフラインでは取得済みの範囲を読めます。`FlushCache` または正常な Close で取得済みの読み取り結果を永続化します。競合した先端は `Conflicts` で列挙し、`ResolveConflict` でマージできます。遠隔更新の成否が不明なときは同じ同期先とブランチで再試行します

チャンク転送の既定並列度は 16 です。`SyncOptions.Concurrency` または `aetherctl sync push/pull --concurrency` で変更でき、1 を指定するとチャンク転送が直列になります。Go では S3 の存在確認と公開時の読み取りの並列度を `s3remote.Config.HeadConcurrency` で指定します。圧縮済みコピーから差分を取得するときは、完全 Pull または Sync に `PreserveHistoryBoundaries: true` を指定すると履歴境界を保持できます。CLI では `aetherctl sync pull --preserve-history-boundaries` を使います。マージに必要な祖先が境界を越える場合は `ErrHistoryBoundary` が返ります

`Aggregate`、`ProjectColumnar`、`SearchFTS`、`SearchVector`、`HybridQuery` では `QueryTarget{Branch: "main"}` または `QueryTarget{Commit: hash}` で対象を選びます。テーブルで厳密なグループ集計、日本語 BM25、ローカルの AEMB モデルによる埋め込み、ベクトル検索を利用できます。再オープン時に `Options.SearchDefinitions` と `Options.Models` を渡すか、`RegisterSearchDefinition` または問い合わせ固有の定義を使います。結果には評価したコミットと所有された主キーが含まれます。再生成可能な索引は `<path>.derived` に保存します。独自 FS では `DerivedFS` で索引を永続化できます。[検索形式と固定ベクタ](spec/SEARCH.md)

`aether-gen` で型付きの行アクセス、スキーマ移行、Snapshot クエリを生成できます。Go ファイル、スキーマロック、任意の IR の権限は `0644` です。`aether-gen --help` にスキーマ、互換性、CI の例があります。Go コンパイララッパー `aether-fuse` を有効にすると、クエリを最適化し、全件走査、索引列、トランザクションの使い方を検査します。同じブロックで無条件に再代入するクエリには、物理キー制約を順に追加できます。`aether-fuse --help` にビルド例と各診断の対処法があります。[スキーマ IR と生成方法](spec/SCHEMA.md)

テーブルスキーマにセカンダリ索引と一意制約を宣言すると、範囲走査、カーソルによるページング、一意キー検索の API を生成できます。最初の索引を構築する前に、読み手、書き手、CLI、リモート検証器をすべて対応版へ更新してください。索引付き履歴を旧版で開くと復旧時に世代を失うおそれがあります。全ブランチの head は `aetherctl verify --verify-indexes <db>` で行と索引を照合できます [索引の宣言と移行](spec/SCHEMA.md#declarative-secondary-indexes)

運用 CLI の形式は `aetherctl <command> [action] [flags] <db>` です。inspect、verify、branches、log、diff、export、snapshot、compact、index build/clean、derived rebuild/clean、sync status/push/pull を使用できます。フラグはすべて `<db>` の前に置きます。`aetherctl help` と `aetherctl help <command> [action]` でフラグの制約、アクセス種別、出力項目と例を確認できます。診断には書き手を停止した DB または整合したコピーを指定します。読み取り系は未確定末尾を含む本体とサイドカーの内容を保持します。全体の `derived clean` は既存 DB のサイドカーが不在でも成功します。テーブル指定の削除は対象コミットのスキーマから全テーブルの列投影を識別し、そのコミットに未識別の索引があるときは `--definition` を求めます。HTTP トークンと S3 署名用資格情報は環境変数から取得します。`DB.DerivedEntries` は開いているサイドカーの索引キーと対応するコミットアドレスを返します

`verify --strict` は保持範囲内の未取得チャンクがないこと（`missing_count == 0`）を要求し、履歴圧縮による切断を許容します。`verify --no-history-cut` は `history_cut_count == 0` を要求します。ローカル完全性と全履歴の両方を要求するには `aetherctl verify --strict --no-history-cut --json data.db` を使います。終了コードは成功が 0、実行失敗が 1、引数エラーが 2、指定の検証条件を満たさない場合が 3 です。`--json` は成否を stdout に出力し、stderr は空です。終了コード 3 の出力には `error.kind = "incomplete_closure"`、両方の件数と境界一覧が含まれます。終了コード 3 の人向け表示も stdout に出力します

Go 1.26 以降の標準ライブラリで動作します。1プロセスがファイルを所有し、同じファイルへの更新を直列化します。バイナリ形式とテストベクタは [Core Format](spec/FORMAT.md) にあります
