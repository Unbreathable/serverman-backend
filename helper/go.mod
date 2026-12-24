module github.com/Unbreathable/serverman-backend/helper

go 1.27.4

require (
	github.com/Liphium/lutil v1.0.1
	github.com/Liphium/neoroute/client/sdk/v2 v2.0.0-rc.1
	github.com/Liphium/neoroute/client/transporter/websocket/v2 v2.0.0-rc.2
	github.com/Liphium/pgo v0.2.0
	github.com/Liphium/pgo/checker v0.3.1
	github.com/Unbreathable/serverman-backend/blockbucket v0.0.0-00010101000000-000000000000
	github.com/dgraph-io/badger/v4 v4.9.6
	github.com/fsnotify/fsnotify v1.10.1
	github.com/gofrs/flock v0.13.2
	github.com/stretchr/testify v1.12.1
	github.com/zeebo/xxh3 v1.2.0
	golang.org/x/sync v0.25.0
	resty.dev/v3 v3.0.0-rc.4
)

replace github.com/Unbreathable/serverman-backend/blockbucket => ../blockbucket

require (
	github.com/Unbreathable/hdiff-go v0.0.1-rc.2 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coder/websocket v1.8.15 // indirect
	github.com/dgraph-io/ristretto/v2 v2.2.0 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/flatbuffers v25.2.10+incompatible // indirect
	github.com/klauspost/compress v1.18.0 // indirect
	github.com/lmittmann/tint v1.2.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/philhofer/fwd v1.2.0 // indirect
	github.com/tinylib/msgp v1.6.5 // indirect
	go.etcd.io/bbolt v1.5.1 // indirect
	go.opentelemetry.io/auto/sdk v1.2.1 // indirect
	go.opentelemetry.io/otel v1.41.0 // indirect
	go.opentelemetry.io/otel/metric v1.41.0 // indirect
	go.opentelemetry.io/otel/trace v1.41.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
	google.golang.org/protobuf v1.36.7 // indirect
)
