# AetherDB for Go

AetherDB は Go 1.26 以降の標準ライブラリだけで動作する、単一ファイル型の組み込みデータベースです。バイト列 KV と構造化テーブル、永続ブランチ、過去コミットの Snapshot、更新と並行する読み取り、3 方向マージ、履歴保持付きコンパクション、リモート CAS 同期（HTTP、S3 / Cloudflare R2、Google Cloud Storage）、宣言的セカンダリ索引、任意の可搬チャンク索引、ローカル集計・日本語全文検索・ベクトル検索を提供します

- **英語概要**: [README.md](README.md)
- **AI エージェント向け英語ガイド**: [docs/ai/INDEX.md](docs/ai/INDEX.md) · [実装と誤用防止ガイド](docs/ai/USAGE.md) · [CLI リファレンス](docs/ai/CLI.md)
- **形式・スキーマ仕様**: [Core Format v1](spec/FORMAT.md) · [スキーマ IR とセカンダリ索引](spec/SCHEMA.md) · [検索形式と固定ベクタ](spec/SEARCH.md)

## 基本 KV・ブランチ・差分・マージ

`Open` で DB を開き、`Update` のコールバックで更新し、`View` で現在のブランチを読み取ります。`SnapshotAt` または `SnapshotAtContext` で取得したスナップショットは必ず呼び出し側で閉じてください。スナップショットから借用したバイト列は読み取り専用で、そのスナップショットを閉じるまで有効です

- **差分**: `DiffCommits` と `DiffBranches` は反復開始時に両端を同一世代で解決し、キーのバイト順で返します。インライン値は生の値を、Blob は 32 バイトのアドレスと判別フラグを返します。反復が進んだ後も使うバイト列はコピーしてください。キャンセル可能な差分取得には `db.DiffCommitsContext(ctx, from, to)` または `db.DiffBranchesContext(ctx, from, to)` を使います（nil コンテキストは `ErrInvalidQuery`、キャンセル後の継続反復は `ctx.Err()` を 1 回返却、ループ離脱で読み取り参照を即時解放）
- **逆順スキャン**: 降順の半開区間には `ReverseScan`、`ReverseScanSeq`、`Collection.ReverseScan` を使います。独自読み手は `ReverseScanner` を実装すると逐次逆順走査でき、それ以外の読み手は対象範囲をコピーして逆順に返します。生成クエリは `Desc()` で主キー降順を選べます
- **ハッシュ**: `Hash32.String()` は小文字 64 桁の 16 進文字列を返します。`ParseHash32` は大文字・小文字 64 桁（ゼロ値含む）を受理し、不正入力は `ErrInvalidHash` を返します
- **マージとブランチ**: `Merge(target, source)` は target、source の順で親を記録します。`WithFastForward()` で祖先から直接進み、`WithResolver` で競合方針を指定できます（既定は全競合を所有する `*MergeConflictError`）。`DeleteBranch` は `main` 以外のブランチを削除しますが、いずれかのリモートに保留 CAS（`Tag 05`）が残るブランチは `ErrSyncOutcomeUnknown` で拒否します

## ロック・バッチ更新・耐久性

- **ファイル所有と排他ロック**: 1 プロセスがファイルを所有し、ブランチをまたぐ書き込みを直列化します。Linux、macOS、FreeBSD、OpenBSD、NetBSD、DragonFly BSD の `Open` は DB 本体を排他ロックし、運用 CLI を含む 2 番目の書き手には `ErrAlreadyOpen` を返します。現行ファイルを参照する Snapshot が開いている間はロックが維持されます
- **読み取り専用オープン**: `OpenReadOnly`、`OpenReadOnlyContext`、`OpenReadOnlyWithOptions` は既存ファイルをロックや修復なしで開きます。ハンドル・全 Snapshot・全差分反復を閉じるまで、書き手の停止を維持するか整合コピーを使用してください
- **グループコミット（`Batch`）**: `db.Batch(ctx, branch, fn)` は同一ブランチへの並行更新をまとめます（既定: `MaxBatchSize = 128`、`MaxBatchDelay = 5ms`）。同一グループの他コールバックのエラーや panic により個別再実行が 1 回起こり得るため、コールバックはべき等に記述してください（単独実行は 1 回のみ）。`runtime.Goexit()` を呼んだコールバックの書き込みは破棄され、その goroutine が終了します。公開失敗時に `ErrCommitUnknown` が返った場合は全員に同じ候補ハッシュが返るため、再オープンしてブランチ先端を確認してください
- **耐久性**: 既定の `DurabilityFull` はコミットごとにディスク同期します。`Options{Durability: DurabilityNormal}` はプロセス異常終了や電源断で直近の完全同期以降のローカル更新を失う可能性があるため、アプリの区切りで `db.SyncToDisk(ctx)` を呼びます（正常な `Close`、`Compact`、`FlushCache`、遠隔同期のローカル公開も完全同期の境界になります）
- **Core Format v1**: 新規 DB は生キーと型付きテーブルの両方で Core Format v1 を使用します。統合前の実験ファイルやリモートコミットとは非互換のため、移行時は保留中のリモート更新を元ストアで確定したうえで新しいローカルファイルとリモートプレフィックスを用意してください。コンパクション復旧は DB の親ディレクトリでリネームできる主体が信頼できることを前提とします

## コンパクション・履歴保持・配布スナップショット

- **インプレース圧縮**: `Compact(ctx, RetentionPolicy{})` は全現行ブランチの全履歴を保持してファイルを置換します。取得済み Snapshot と反復中の差分は元のファイルで継続できます。`Options.AutoCompact.Enabled` で成長時の自動実行を有効化できます（`Options{FS: fs, Clock: clock}` のようにフィールド名で指定してください）。独自ストレージは `CompactFS` を実装できます。置換の成否が不明な場合は `ErrCompactUnknown` が返るため DB を閉じて開き直します
- **保持ポリシー**: `KeepLastCommits`（保護対象の先端を 1 件目とする世代数）と `KeepDuration`（期間内の親を辿る）の併用時は和集合を残します。ローカルのコンパクションは公開ブランチ先端、保留リモート候補、および未解決競合の解決に必要な祖先（`Tag 04`）を保護します。`aetherctl compact --keep-last N --keep-duration D` にも同じ条件が適用されます
- **非破壊の配布スナップショット（`ExportSnapshot`）**: `db.ExportSnapshot(ctx, path, SnapshotExportOptions{Policy: RetentionPolicy{KeepLastCommits: 1}})` により、書き手 DB の履歴を保持したまま権限 `0600` の独立 DB を原子的に書き出せます。`ExportSnapshot` は保留 CAS（`Tag 05`）だけでなく **ローカル競合記録（`Tag 04`）も常時除外** するため、書き手側の未解決衝突によって配布ファイルが肥大化することはありません（書き手本体の `Compact` での `Tag 04` 保護は維持されます）。また、別の書き手が排他ロック中の出力先は上書き・競合置換せず `ErrAlreadyOpen` を返します。`Branches` で出力ブランチを絞れます（永続 Ref あり時は `main` 必須）。静止中の DB では `ReadOnlyDB.ExportSnapshot` と `aetherctl snapshot --out release.db --keep-last 1 data.db` が書き手ロックなしで動作します。公開後の片付けや親ディレクトリ同期失敗時は出力側について `ErrCompactUnknown` を返し、元 DB の利用は継続できます

## 任意のチャンク索引（`.cidx`）と検証モードの使い分け

検証済み DB には可搬なチャンク索引サイドカー `<db>.cidx` を同梱できます（[バイト配置と固定ベクタ](spec/FORMAT.md#optional-chunk-index-sidecar-cidx)）

- **生成と保守**: `SnapshotExportOptions{WriteChunkIndex: true}`、`aetherctl snapshot --with-index --out release.db data.db`、`db.WriteChunkIndex(ctx)`、`aetherctl index build <db>`、または `Options{PersistChunkIndex: true}`（コンパクションと正常クローズ時に更新、通常 `Update` はメモリ上の小差分で保持）を使用します。`ExportSnapshot` で DB 本体の永続化後に `.cidx` 公開が失敗した場合は、本体の確定統計 `CompactStats` と `ErrChunkIndexPublish` に一致するエラーを返すため、`aetherctl index build` で索引だけを再生成できます。索引非対応の独自 `FS` で `PersistChunkIndex: true` を指定すると、`Open` 時に即座に `ErrChunkIndexUnsupported` を返します
- **`VerifyLazy` と `VerifyOnOpen` の使い分け**:

| ワークロード | 推奨オープンモード | 理由 |
| --- | --- | --- |
| 信頼できる `(db, .cidx)` 配布物に対し、セカンダリ索引の `Limit(N)` や主キー点引きで応答する読み手 | `VerifyLazy`（`Open` または `OpenReadOnlyWithOptions`） | 起動時は `.cidx`・先頭/末尾フレーム・管理木・先端のみ検証し、各チャンクは初回読取時に検証・通過経路の境界も検査するため起動時間とヒープを大幅に削減できる |
| 起動直後に全行をスキャンしてオンメモリキャッシュを構築する読み手 | `VerifyOnOpen`（既定） | `VerifyOnOpen` は全チャンクを並列検証する。`VerifyLazy` は初回読取ごとに直列で BLAKE3 検証し `.cidx` 取得も加わるため逆効果になり得る |
| 未信頼ファイル、障害復旧、全グラフ・件数の完全照合 | `VerifyOnOpen`、`db.Verify(ctx)`、`ro.Verify(ctx)`、`aetherctl verify` | `VerifyLazy` は検証済み生成元からの `(db, .cidx)` 組を前提に破損・切詰め・不一致を検知するモードであり、未訪問サブツリーの件数証明は行わない |

- `.cidx` が不在・旧世代・使用不能の場合は自動で全量復旧へフォールバックします。書き込み可能な遅延オープンには `DurabilityFull` が必須です（`DurabilityNormal`＋`VerifyLazy` は `ErrInvalidVerifyMode`）。`aetherctl inspect --json <db>` の `chunk_index.available` と `chunk_index.matches` でサイドカーの整合状態を確認できます

## 型付きスキーマ・セカンダリ索引・一意制約

`Update` 内で `tx.SetSchema` と `tx.Table(id)` を使うと行と生キーの変更を同一コミットで公開できます。`RecordBuilder` でフィールド順に値を渡し、`snapshot.Table(id)` で借用行を読み取り、`DiffTableCommits` / `DiffTableBranches` で Blob 含むテーブル差分を取得し、行競合には `WithRowResolver` を使います。既存テーブルは末尾への NULL 許可列追加で進化できます

- **コード生成とクエリ融合**: `aether-gen` は型付きアクセサ、移行ヘルパー、型付き差分、トランザクション内点引き、所有コピー `Copy()`、Snapshot クエリを生成します（出力および `schema.lock.json` は権限 `0644`）。任意のコンパイララッパー `aether-fuse`（`-toolexec`）は対象クエリを融合し、全件走査・走査中変更・再入書込・検索列の静的検査を行います。[spec/SCHEMA.md](spec/SCHEMA.md)
- **宣言的セカンダリ索引**: スキーマに複合順索引や `UNIQUE` 制約を宣言し、範囲走査・`.After(cursor)` ページング・一意検索 API を生成できます。最初の索引を構築する前に、すべての読み手・書き手・CLI・リモート検証器を対応版へ更新してください（旧版での復旧や切り戻しは非対応です）。全ブランチ先端の行と索引の照合は `aetherctl verify --verify-indexes <db>` で行えます
- **同期・サイズ費用のトレードオフ**: セカンダリ索引は `TableRoot` Prolly Tree を共有します。時系列順キー（`published_at DESC` 等）への追記は末尾付近の少数 Leaf のみ更新するため差分同期が軽い一方、**UUID・外部 ID・URL・ハッシュ等の分散キーに対する索引は変更行ごとに別 Leaf を書き換えるため、1 本あたりの日次 push/pull 要求数とスナップショットサイズが大きく増えます**。分散キー索引はオンライン索引検索や `UNIQUE` 強制が本当に必要な列だけに絞ってください
- **`UNIQUE` 制約違反と値の入れ替え**: `WriteCollection.Put`（生成コード `Put<T>` 含む）および `aether.EnsureIndexes`、`RegisterSchemaWithIndexes`、`MigrateSchemaWithIndexes`、生成コード `RegisterSchema` / `MigrateSchema` は `ErrUniqueViolation` をラップした `*aether.UniqueViolationError` を返します。`errors.As` で `TableID`・`IndexID` と独立コピー済みの `Key`・`ExistingKey` を取得できます（`Error()` と `json.Marshal` には両主キーを含めません）。同一トランザクション内の遅延検査はなく書き込みごとに即時検証されるため、2 行間で一意値を入れ替える場合は移動対象行を先に `Delete` してから `Put` してください

## リモート同期（`httpcas` / `s3remote` / `gcsremote`）と競合管理

`Push`、`Pull`、`Sync` は `Remote` とブランチ履歴を同期します。`Remote.GetRef` が返す公開済みコミットは、全祖先コミット・スキーマ・木・Blob を含む完全かつ不変な閉包がリモートに存在する契約です

- **標準リモート**: `httpcas` は HTTP CAS クライアントと Handler を提供します。`s3remote` は静的認証情報または更新コールバックで S3 と Cloudflare R2 に署名し、既定で `https://` を必須とします（ローカルエミュレータ用途のみ `AllowInsecureHTTP: true` で明示許可、R2 の署名リージョンは `auto`）。`gcsremote` は Google Cloud Storage JSON API と `ifGenerationMatch` による世代条件付き更新、標準ライブラリ 4 経路 ADC（`DefaultTokenSource`: `AETHER_GCS_TOKEN`、`GOOGLE_APPLICATION_CREDENTIALS`、ローカル `gcloud` ADC、Cloud Run / GCE メタデータサーバー）、HTTPS 限定 Bearer 認証（平文 `http://` は `STORAGE_EMULATOR_HOST` 等の無認証エミュレータ専用）、およびテナント間で認証と HTTP 接続を共有しつつ検証状態を分離する `Client.Sub(prefix)` を提供します。プレフィックス配下の `chunks/` と `refs/` に必要な権限を付与し（GCS の読み手は `storage.buckets.get` 不要で `roles/storage.objectViewer` のみ、書き手は `refs/` に `objects.{get,list,create,delete}`、`chunks/` と `hints/` に削除なしの `objects.{get,list,create}`、簡易構成なら `roles/storage.objectUser`）、参照チャンクは履歴保持期間中そのまま維持してください。任意の `hints/` オブジェクトは長い Pull を高速化し、不在や権限拒否時でも同期は継続します
- **取得モードと並列度**: 既定は全履歴取得で、`SyncOptions{Mode: SyncPartial}` で部分取得を選べます（再オープン時に `Options.Remote` を渡して遅延取得を継続、`FlushCache` または正常 `Close` で永続化）。チャンク転送の既定並列度は 16 です（`SyncOptions.Concurrency` / `--concurrency`、1 で直列。オブジェクトストアのプローブと公開時読取は `s3remote.Config.HeadConcurrency` および `gcsremote.Config.HeadConcurrency`）。圧縮済みコピーからの差分追従には `PreserveHistoryBoundaries: true`（CLI: `aetherctl sync pull --preserve-history-boundaries`）を指定し、マージに必要な祖先が境界を越えると `ErrHistoryBoundary` が返ります
- **複数書き手と競合の寿命**: 単一親の線形 fast-forward `Push` は履歴長に依らず新規コミット数に比例（1 コミット追加で `O(1)`）して動作し、分岐マージでもリモート既知祖先と境界祖先から未変更サブツリー・Blob を枝刈りします。それでも不要なマージコミットや一意競合を避けるため、複数書き手運用では書き込み前に `Pull` してから更新・`Push`（または `Sync`）することを推奨します。競合先端は `DB.Conflicts` で参照し `ResolveConflict` で明示解決できます。`DB.Merge` 単体では `Tag 04` は削除されず、後続の同期（`Pull`・`Push`・`Sync`）または `ResolveConflict` 完了時に **`LocalHead` と `RemoteHead` の両方** がブランチ先端の祖先となった記録が自動整理されます。保留 CAS（`Tag 05`）に対し `Pull` は観測専用（リモート先端が候補コミットまたはその子孫のときのみ解消し、CAS は再送しない）として振る舞うため、`ErrSyncOutcomeUnknown` は同じリモート ID とブランチで `Push` または `Sync` により再試行してください（別系統先端へ進んだ場合は `Tag 05` を保持したまま `ErrSyncOutcomeUnknown` を返します）
- **実運用パターンの実装例**: 競合検出テスト付きの実装例を `examples/catalog_release`（不変リリース配布とマニフェスト CAS、所有コピー型および参照カウント付き `VerifyLazy` 無停止切替、別作業ファイルでの差分 `Pull`）、`examples/multitenant_partial`（認可済みテナント分離、`remote.id` による同期前の保存先照合、`Client.Sub` による認証・接続共有、リモート反映確認後の応答、未解決競合・保留 CAS を除外する安全な LRU 退避）、`examples/multiwriter_conflicts`（遅れた書き手の自動マージ、修正コミットによる自動整理、明示解決、未解決競合を漏らさない配布出力）に同梱しています

## 分析と検索

`QueryTarget{Branch: "main"}` または `QueryTarget{Commit: hash}` と `Aggregate`、`ProjectColumnar`、`SearchFTS`、`SearchVector`、`HybridQuery` で厳密なグループ集計、日本語 BM25 全文検索、ローカル AEMB 埋め込み、HNSW ベクトル検索を利用できます。定義は `Options.SearchDefinitions` / `Options.Models`、`RegisterSearchDefinition`、またはクエリ引数で指定します。ハイブリッド検索の非ゼロ重みは `[1e-100, 1e100]` の有限値である必要があり（範囲外は `ErrInvalidQuery`）、`TypedQuery.Exact()` は `NearVector` との呼び出し順によらず有効です。再生成可能な索引は `<path>.derived` に保存されます（独自 FS は `DerivedFS`、`DB.DerivedEntries` で開いている索引エントリを確認可能）。[spec/SEARCH.md](spec/SEARCH.md)

## 運用・生成 CLI（`aetherctl`・`aether-gen`・`aether-fuse`）

運用 CLI は `aetherctl <command> [action] [flags] <db>` の形式で、`inspect`、`verify`、`branches`、`log`、`diff`、`export`、`snapshot`、`compact`、`index build/clean`、`derived rebuild/clean`、`sync status/push/pull` を提供します

- **すべてのフラグは必ず `<db>` の前に指定** し（`-` 始まりの位置引数には `--` を使用、`--branch -h` のようなフラグ値はデータとして解釈）、リモート資格情報は環境変数または ADC のみから渡します（HTTP: `AETHER_REMOTE_TOKEN`、S3 / R2: `AWS_ACCESS_KEY_ID`・`AWS_SECRET_ACCESS_KEY`・`AWS_SESSION_TOKEN`・`AWS_ENDPOINT_URL`・`AWS_REGION`、GCS `gs://`: `AETHER_GCS_TOKEN`・`GOOGLE_APPLICATION_CREDENTIALS`・ローカル `gcloud` ADC・Cloud Run / GCE メタデータサーバー・無認証エミュレータ用 `STORAGE_EMULATOR_HOST`）。S3 と `AETHER_REMOTE_TOKEN` 付き HTTP は既定で `https://` 必須です（ローカルエミュレータ用途のみ `--allow-insecure-http` で許可、`gs://` への指定は終了コード `2` で拒否）
- 読み取り系コマンドは書き手を停止した DB または整合コピーに対して実行してください。未確定末尾を含む DB・`.derived`・`.cidx` をすべて保持します。全体の `derived clean` は `.derived` 不在でも成功し、テーブル単位削除では対象コミットに未識別索引がある場合に `--definition` が必要です
- `verify --strict` は `missing_count == 0` を要求して履歴切断を許容し、`verify --no-history-cut` は `history_cut_count == 0` を要求します。両方を要求するには `aetherctl verify --strict --no-history-cut --json data.db` を使います
- 終了コードは成功 `0`、実行失敗 `1`、引数エラー `2`、検証条件不一致 `3`（stdout に `error.kind = "incomplete_closure"`、両件数、境界一覧を出力）です。`--json` 指定時は stdout に 1 個の JSON エンベロープのみ出力し stderr は空になります
- 詳細は `aetherctl help`、`aether-gen --help`、`aether-fuse --help`、または [AI CLI Reference（英語）](docs/ai/CLI.md) を参照してください
