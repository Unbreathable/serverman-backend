# Helper

## 動かすために

1. `backend`を実行 (../backend), `go run .`でできる（Dockerは必要）
2. ここに`go run . -id <server_id> -url http://<server address>`でHelperを実行
3. こういうメッセージが出るはず：

```sh
{"path":"/tmp/kkg-3718057896-control.sock"}
```

4. このpathの部分をコッピー (`<some-path>.sock`のところ)
5. 何かのツールでそのUnixSocketとつながって、`{"state": "available"}`が出たら、`host`でサーバーをスタートできる

## Unix Socketでのやり取り

Helperからは状態が変わるたびに1行のJSONが送られてくる。ユーザーからはコマンド（改行区切りのテキスト）を送る。

- `port` は `started` と `bridged` の状態でのみ含まれる（例: `{"state":"started","port":25565}`）
- `error` の状態では `error` 属性にエラーメッセージが入る（例: `{"state":"error","error":"..."}`）

### サーバーをホストする場合の例

```mermaid
sequenceDiagram
    participant U as User
    participant H as Helper

    H->>U: {"state":"checking"}
    H->>U: {"state":"available"}
    U->>H: host
    H->>U: {"state":"sync"}
    opt EULAに未同意の場合
        H->>U: {"state":"eula"}
        U->>H: accept
    end
    H->>U: {"state":"starting"}
    H->>U: {"state":"started","port":25565}
    U->>H: stop
    H->>U: {"state":"stopping"}
    H->>U: {"state":"exiting"}
```

### ブリッジで参加する場合の例

```mermaid
sequenceDiagram
    participant U as User
    participant H as Helper

    H->>U: {"state":"checking"}
    H->>U: {"state":"hosted"}
    U->>H: join
    H->>U: {"state":"bridging"}
    H->>U: {"state":"bridged","port":54321}
    U->>H: stop
    H->>U: {"state":"exiting"}
```

## 状態遷移図

```mermaid
stateDiagram-v2
    [*] --> checking

    state "待機" as Idle {
        checking --> available : 自動
        checking --> waiting : 自動
        checking --> hosted : 自動
        available --> waiting : 自動
        available --> hosted : 自動
        waiting --> hosted : 自動
        waiting --> available : 自動
        hosted --> available : 自動
    }

    state "ホスト" as Hosting {
        sync --> eula : 自動
        sync --> starting : 自動
        eula --> starting : accept
        starting --> started : 自動
        starting --> stopping : 自動
        started --> connection_lost : 自動
        connection_lost --> started : 自動
        started --> stopping : stop / 自動
    }

    state "ブリッジ" as Bridging {
        bridging --> bridged : 自動
    }

    available --> sync : host
    hosted --> bridging : join

    Hosting --> Idle : 自動
    Idle --> exiting : stop
    Hosting --> exiting : stop / 自動
    Bridging --> exiting : stop / 自動

    Idle --> error : 自動
    Hosting --> error : 自動
    Bridging --> error : 自動

    error --> [*]
    exiting --> [*]
```

※ `started` 以外の状態では `stop` で直接 `exiting` に遷移する。

## TODO

### Kinda important

- Handle `SIGTERM`/`SIGINT` gracefully when hosting: emit `ActionStop` instead of immediately canceling `machineCtx` so `stateStopping` can stop the MC server, flush uploads, and send `stop_hosting` before exiting (with a second signal forcing immediate exit)
- Do local symlinking per MC version for all of `libraries/`, `versions/`, and `.fabric/`
- Think about batching deletes to make sure they are not all a single request

### Wanna still do

- Rewrite the entire `chunk-intercept-mod`
- Make a proper binary protocol that is actually non-blocking and streams things dynamically, current one is kinda limited

### Nice to have

- Optimize the hell out of the storage engine
- Set proper server defaults (`white-list=false` by default)
- Download Lithium (server performance mod) automatically into the `mods/` folder
- Find a way to let the user send commands to the console using state machine inputs (will require changing actions slightly)
