package gen

//go:generate protoc --proto_path=../.. --go_out=../.. --go_opt=module=github.com/talx-hub/goph-kafker ../../proto/order/v1/order.proto
