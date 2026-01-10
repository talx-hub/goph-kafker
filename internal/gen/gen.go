package gen

//go:generate protoc --proto_path=../.. --go_out=../.. --go_opt=module=github.com/talx-hub/goph-kafker ../../proto/v1/order.proto
//go:generate protoc --proto_path=../.. --go_out=../.. --go_opt=module=github.com/talx-hub/goph-kafker ../../proto/v1/common.proto
//go:generate protoc --proto_path=../.. --go_out=../.. --go_opt=module=github.com/talx-hub/goph-kafker ../../proto/v1/order_events.proto
