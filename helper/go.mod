module github.com/Unbreathable/serverman-backend/helper

go 1.27.4

require (
	github.com/Liphium/lutil v1.0.1
	github.com/Liphium/neoroute/client/sdk/v2 v2.0.0-rc.1
	github.com/Liphium/neoroute/client/transporter/websocket/v2 v2.0.0-rc.1
	github.com/Unbreathable/serverman-backend/blockbucket v0.0.0-00010101000000-000000000000
	github.com/stretchr/testify v1.12.1
)

replace github.com/Unbreathable/serverman-backend/blockbucket => ../blockbucket

require (
	github.com/coder/websocket v1.8.15 // indirect
	github.com/lmittmann/tint v1.2.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/philhofer/fwd v1.2.0 // indirect
	github.com/tinylib/msgp v1.6.5 // indirect
	go.etcd.io/bbolt v1.5.1 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/sys v0.45.0 // indirect
)
