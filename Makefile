.PHONY: proto
proto:
	protoc --go_out=. --go_opt=module=github.com/talx-hub/goph-kafker proto/order/v1/order.proto

.PHONY: run-kafka
run-kafka:
	docker-compose -f ./docker/docker-compose.zookeeper.yaml up -d

.PHONY: create-topic
create-topic:
	docker exec -it docker-kafka1-1 \
        kafka-topics \
           --create \
           --topic order-events \
           --bootstrap-server localhost:9092 \
           --partitions 3 \
           --replication-factor 2 \
           --config min.insync.replicas=2

.PHONY: run-app
run-app:
	docker-compose -f ./docker/docker-compose.common.yaml up --scale app=2 -d
