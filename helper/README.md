# Helper

## 動かすために

1. `backend`を実行 (../backend), `go run .`でできる（Dockerは必要）
2. ここに`go run . -id <server_id> -url http://<server address>`でHelperを実行
3. こういうメッセージが出るはず：

```sh
5:04PM INF helper > control socket listening path=<some-path>.sock
```

4. このpathの部分をコッピー (`<some-path>.sock`のところ)
5. 何かのツールでそのUnixSocketとつながって、`{"state": "available"}`が出たら、`host`でサーバーをスタートできる

## TODO

### Kinda important

- Do local symlinking per MC version for all of `libraries/`, `versions/`, and `.fabric/`
- Think about batching deletes to make sure they are not all a single request
- Fix the entire error chain: Sync errors -> stop the server

### Wanna still do

- Rewrite the entire `chunk-intercept-mod`
- Make a proper binary protocol that is actually non-blocking and streams things dynamically, current one is kinda limited

### Nice to have

- Optimize the hell out of the storage engine
- Set proper server defaults (`white-list=false` by default)
- Download Lithium (server performance mod) automatically into the `mods/` folder
- Find a way to let the user send commands to the console using state machine inputs (will require changing actions slightly)
