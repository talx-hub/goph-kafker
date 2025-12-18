.PHONY: proto
proto:
	protoc --go_out=. --go_opt=module=github.com/talx-hub/goph-kafker proto/order/v1/order.proto
