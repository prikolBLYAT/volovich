# Лаба 4 — Redis Sink

Собственный плагин Kafka Connect для Java 11. Читает существующий топик `postgres.public.students`; Debezium, его слот и настройки источника не меняются. Elasticsearch Sink будет читать те же табличные топики независимо.

- `r`, `c`, `u`: сохраняет `after` как JSON по существующему ключу `<UUID>` с TTL 86400 секунд. В карточке есть `student_id`, который ожидает лаба 3.
- `d`: берёт UUID из `before` и удаляет тот же ключ. Следующий tombstone пропускается.
- Лаба 1 при необходимости дочитает сведения о группе и специальности из PostgreSQL. Плагин не обрабатывает `TRUNCATE`; неожиданная операция останавливает задачу.

## Сборка и подключение

1. Запустить `mvn verify` в этой папке. Готовый плагин — `target/redis-cdc-sink-1.0.0.jar`. API Kafka Connect берётся из воркера, Redis-клиент входит в JAR.
2. Поместить JAR в отдельный подкаталог `plugin.path` воркера. После загрузки воркером проверить появление `ru.volovich.lab4.RedisSinkConnector` в `GET /connector-plugins`.
3. Использовать `redis-sink.json` как тело `POST /connectors`. На `docker-vl` значение читает `AvroConverter` через Schema Registry. Не добавлять SMT, убирающий `op`, `before` или `after`. В репозиторном Compose override порт Connect публикуется только на `127.0.0.1`, а `Lab4SecretProvider` читает только `/data/lab4/credentials.properties` и только два ключа лабы. Установить JAR из этой сборки до применения override; сам файл секретов в Git не добавлять.
4. Для проверки на синтетическом студенте выполнить `INSERT`, `UPDATE` и `DELETE`, после каждого шага проверить `GET <UUID>`. Последний результат должен быть `(nil)`. Одного статуса `RUNNING` недостаточно.

Документация: [Kafka Connect SinkTask](https://kafka.apache.org/28/javadoc/org/apache/kafka/connect/sink/SinkTask.html), [события Debezium PostgreSQL](https://debezium.io/documentation/reference/2.7/connectors/postgresql.html), [Redis SET](https://redis.io/docs/latest/commands/set/), [Redis DEL](https://redis.io/docs/latest/commands/del/).
