# Лабораторная работа №4 — CDC из PostgreSQL в Elasticsearch и Redis

## Как идут данные

```text
PostgreSQL WAL → Debezium (pgoutput) → Kafka
                                      ├─ postgres.public.*        → Confluent Elasticsearch Sink
                                      └─ postgres.public.students → наш Redis Sink на Java
```

Debezium использует публикацию `pub` и слот `debezium_slot`. Он отправляет начальный снимок и последующие изменения в существующие табличные топики. Коннекторы получают события независимо: у каждого свои offsets. Префикс `postgres.public.` снимается только в Elasticsearch Sink для выбора индекса, а не в самом Kafka.

- **Redis.** `RedisSinkConnector` передаёт настройки в `RedisSinkTask`. Для `r`, `c` и `u` задача сохраняет `after` как JSON по существующему UUID-ключу студента, срок хранения — сутки. Для `d` берёт UUID из `before` и удаляет этот ключ. Следующий tombstone не требует повторной обработки. Sink не обращается к PostgreSQL: все поля он получает из события.
- **Elasticsearch.** Confluent Sink 14.1.11 читает все табличные топики `postgres.public.*`. Для `course_materials` наш `MaterialKey` превращает `Struct{id=UUID}` в UUID существующего документа. `UPSERT` оставляет поля, которых нет в событии, в том числе `content_text` у уже загруженных материалов. Для новых материалов полнотекстовое поле не создаётся из `metadata` автоматически. Удаление передаётся как tombstone, по которому sink удаляет документ.

Код плагина и команды сборки: [Labs/lab4/redis-sink](../../Labs/lab4/redis-sink/README.md).

## Что проверено на docker-vl

27 ноября 2026 года пересоздан только контейнер `kafka-connect`. После запуска воркер нашёл плагины, `postgres-source` возобновил работу, оба sink-коннектора и все их задачи перешли в `RUNNING`. Elasticsearch получил данные в десять табличных индексов, включая `attendance` и `attendance_y2026m09`: это отдельные топики источника.

Для сквозной проверки в PostgreSQL добавили синтетического студента `1fba465e-a3e5-4b70-917f-fb9a195f3798` и материал `49dc4c52-08f4-4b95-8796-4fb584a93d85`. Затем изменили и удалили только эти записи.

| SQL | Kafka в обоих топиках | Redis | Elasticsearch |
|---|---|---|---|
| `INSERT` | `op=c` | По UUID видна карточка с `Lab4Create`; TTL 86399 секунд | Студент и материал появились в своих индексах |
| `UPDATE` | `op=u` | Тот же UUID, значение `Lab4Update`; TTL обновился | Обновились те же документы |
| `DELETE` | `op=d` | UUID-ключ отсутствует | Оба документа отсутствуют |

После проверки этих строк нет и в PostgreSQL. SHA-256 текстов 320 ранее существовавших материалов до подключения sink и после теста совпал: `a799593b1b07e4bd1de2bbca8ee6aedd5e26e392f15f24a3d91c9e48321178df`. Отдельно прошли четыре локальных Java-теста (`mvn verify`).

## Что показать на защите

- В [Control Center](http://10.50.50.15:9021/) открыть `postgres.public.students` и показать события `c`, `u`, `d` по тестовому UUID. Аналогично можно открыть `postgres.public.course_materials`. Удалённые записи уже не видны в Redis и Elasticsearch, но события остаются в Kafka, пока действуют правила хранения топика.
- На `docker-vl` запросить состояние регистрации и задач: `curl -fsS 'http://127.0.0.1:8083/connectors?expand=status'`.
- В Java показать обработку `before` и `after` в `RedisSinkTask` и объяснить, почему `MaterialKey` нужен только для индекса, где `_id` уже был UUID.

На сервере основной Compose находится в `/root/practics/kafka/docker-compose.yaml`, дополнение лабы — в `/root/practics/kafka/docker-compose.lab4.yaml`. Конфиги без паролей лежат в `/root/practics/kafka/connectors/lab4/`. Версия override в репозитории ограничивает чтение секретов и публикует REST только на loopback; это изменение проверено отдельно и ещё не применено на работающем стенде. Генератор и сброс слота или offsets для демонстрации не нужны.
