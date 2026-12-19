# Backend

## 動かす

```sh
go run .
```

Prodみたいに：

```sh
go run . --profile prod --uuids <MinecraftアカウントのUUID>
```

## スクリプト

Magicに登録されているスクリプトを実行できる。テストのためすごく便利。

```sh
# スクリプト一覧を表示
go run . --scripts

# スクリプトを実行（引数は対話形式で入力）
go run . -r <スクリプト名>
# または
go run . --run <スクリプト名>
```

### 利用可能なスクリプト

- **`create-account`** — DBにアカウントを作成する
  - `Username`（必須）: Minecraftのユーザー名
  - `UUID`（任意）: MinecraftのUUID（空欄の場合はランダム生成）
- **`create-session`** — 既存アカウント用の開発セッショントークンを発行する（バックエンド起動中・dev環境のみ）
  - `Account username or UUID`（必須）: アカウントのユーザー名またはUUID
- **`create-server`** — 既存アカウント用にサーバーを作成する（オーナーは自動的にメンバーに追加される）
  - `Server name`（必須）: サーバー名
  - `Owner UUID or username`（必須）: オーナーのUUIDまたはユーザー名
- **`add-member`** — 既存アカウントをサーバーのメンバーに追加する
  - `Server ID (UUID)`（必須）: 対象サーバーのUUID
  - `Account UUID or username`（必須）: 追加するアカウントのUUIDまたはユーザー名
- **`wipe`** — DBをリセットし、`DATA_DIRECTORY` 内の `server-*` ディレクトリをすべて削除する
