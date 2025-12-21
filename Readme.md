# Goph-Kafker

Проект демонстрирует работу с Apache Kafka, Confluent Schema Registry и Protobuf на языке Go. Включает в себя генерацию событий заказов, их публикацию в Kafka и пакетную обработку (batch consumption) с десериализацией.

## Архитектура

Проект разделен на несколько логических частей:
- **Domain**: Бизнес-логика и модели данных (`internal/domain`).
- **App**: Основные приложения/воркеры:
    - `eventproducer`: Генерирует и отправляет события заказов.
    - `batch_consumer`: Читает события из Kafka пачками и обрабатывает их.
    - `message_consumer`: Читает события из Kafka по одному и обрабатывает их.
- **Transport**: Слой работы с внешними системами (Kafka, Schema Registry).
- **Mapper**: Преобразование между Protobuf-сообщениями и доменными моделями.
- **Proto**: Определения схем данных в формате Protobuf.

## Технологии
- **Go 1.25**
- **Apache Kafka**
- **Confluent Schema Registry**
- **Protobuf**
- **Docker & Docker Compose**

## Как запустить

### 1. Подготовка окружения
Для запуска необходим Docker. Инфраструктура (Kafka, Zookeeper, Schema Registry, Kafka UI) описана в директории `docker/` и Makefile.

Запустите инфраструктуру и дождитесь запуска всех контейнеров:
```bash
make run-kafka
```
```bash
docker ps --format "table {{.ID}}\t{{.Status}}\t{{.Names}}\t{{.Ports}}"
```
Создайте топик и дождитесь сообщения об успехе:
```bash
make create-topic
```
Проверить, что топик создан, можно следующей командой:
```bash
docker exec -it \
    docker-kafka1-1 \ # имя контейнера с Kafka
    kafka-topics \
      --list \
      --bootstrap-server localhost:9092
```
Запустите приложение:
```bash
make run-app
```
Эта команда запускает 2 реплики приложения: `docker-app-1`, `docker-app-2`.
Последить за их работой можно через:
```bash
docker logs -f docker-app-1
```

После запуска:
- **Kafka UI** будет доступен по адресу: [http://localhost:8083](http://localhost:8083)

## Структура событий
Модули проекта перекидываются событиями, происходящими с заказами.
В коде присутствует генератор заказов, а так же eventproducer, который прокидывает созданный заказ через игрушечный пайплайн. Проходя по этапам пайплайна заказ изменяется, а producer вызывает методы
publisher'а, тем самым создавая события. Созданные событие публикуются в Kafka.

Проект использует события `OrderCreated` и `OrderStatusChanged`, которые упакованы в `oneof` сообщение `OrderEvent`. Все схемы регистрируются в Schema Registry при первой отправке.
