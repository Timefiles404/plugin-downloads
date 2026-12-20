module vantaloom.dev/plugins/downloads

go 1.26.0

require (
	connectrpc.com/connect v1.21.1
	vantaloom.dev/proto v0.0.0
	vantaloom.dev/sdk/go v0.0.0
)

require (
	github.com/hashicorp/yamux v0.1.2 // indirect
	github.com/planetscale/vtprotobuf v0.6.0 // indirect
	golang.org/x/net v0.55.0 // indirect
	golang.org/x/text v0.37.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	vantaloom.dev/proto => ../../Vantaloom-ui/proto/gen/go
	vantaloom.dev/sdk/go => ../../Vantaloom-ui/sdk/go
)
