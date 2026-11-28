# Лаба 5: MongoDB Kafka Sink

| Конфигурация `POST /connectors` | Топики | Целевая коллекция (`db`) |
| --- | --- | --- |
| `mongo-smoke-sink.json` | `postgres.public.groups` | `lab5_groups_smoke` — штатный `PostgresHandler`, Create/Update/Delete |
| `mongo-hierarchy-sink.json` | `postgres.public.groups`, `postgres.public.students` | `lab5_groups_hierarchy` — `GroupsCdcHandler` |
| `mongo-university-sink.json` | `postgres.public.universities`, `postgres.public.institutes`, `postgres.public.departments` | существующая `university_hierarchy` — `UniversityHierarchyHandler` |

Конфиги для групп оставлены для проверки и отката. Для задания используется реальный класс `com.mongodb.kafka.connect.MongoSinkConnector` (в DOCX ошибочно добавлен пакет `.sink`).

## Сборка и подключение

1. Из этой папки: `mvn -B -ntp package` (Java 11; локально Maven 3.9.11). Артефакт: `target/mongo-cdc-handler-1.0.0.jar`.
2. Для CP 6.2 / Connect 2.8 использовать [официальный `mongo-kafka-connect-1.16.0-all.jar`](https://repo.maven.apache.org/maven2/org/mongodb/kafka/mongo-kafka-connect/1.16.0/mongo-kafka-connect-1.16.0-all.jar) вместе с JAR из шага 1 **в одной директории плагина** из `plugin.path`. В JAR из шага 1 включён только [pgJDBC](https://jdbc.postgresql.org/download/) из зависимостей; не копировать `original-*.jar` и не держать в каталоге несколько версий Mongo Sink. Версия 1.16.0 собрана с Connect API 2.6.0; ветка 2.x собрана с API 3.x. Загрузку в живом воркере проверить отдельно.
3. Конфиги групп используют ключ `mongodb_uri`, университетский — `org_mongodb_uri`, `org_pg_url`, `org_pg_user`, `org_pg_password`. Worker должен разрешать alias `file` для `/data/lab5/credentials.properties`. Файл хранить вне Git, монтировать только для чтения. `org_pg_url` — `jdbc:postgresql://…` **без учётных данных**: драйвер может писать URL в журнал. Нужен доступ на чтение трёх таблиц основного PostgreSQL и роль MongoDB только для `db.university_hierarchy`. Не открывать Kafka Connect REST недоверенным пользователям.
4. Значение наследует настроенный в worker `AvroConverter` и Schema Registry. Не распаковывать Debezium envelope через SMT: нужны `op`, `source`, `before`, `after`. Kafka `HoistField$Key` оборачивает строку `Struct{id=<UUID>}` в Connect Struct с полем `id`, потому что Mongo Sink ожидает BSON-объект ключа, а не сырую строку.
5. Конфиги не переопределяют offset reset: Kafka Connect 2.8 для sink по умолчанию использует `earliest` при отсутствии сохранённого offset, если worker не переопределил это значение. Для начального наполнения должны быть доступны события snapshot или история, покрывающая нужные UUID. Существующие offset не сбрасывать; смена политики worker вне этой работы.

## Иерархия университета и порядок

- `r/c/u/d` — сигнал перечитать один университет в основном PostgreSQL, а не применить старое содержимое `before/after`. Один параметризованный `LEFT JOIN` по `universities.id` читает согласованный снимок запроса. Нужны PK `universities(id)` и индексы `institutes(university_id)` и `departments(university_id, institute_id)` (либо эквивалентные для условий соединения). Нет запроса на каждого потомка или кеша между событиями.
- Одно событие даёт одну замену с upsert по строковому `university_id` (существующий `_id: ObjectId` сохраняется) или удаление по тому же ключу, если университета нет. Ошибка SQL останавливает обработку, а не считается отсутствием строки. При первом запуске сверить исходный набор UUID и уникальный индекс Mongo по `university_id`: документы без событий сами не сверяются.
- `tasks.max=1` и упорядоченная bulk-запись не дают параллельным обработчикам записать более старый SQL-снимок поверх нового. Порядок между топиками не требуется: повтор и запоздавшее событие читают текущее состояние и не воскрешают удалённого потомка. Других писателей в эту коллекцию при работе sink быть не должно.
- Нужен исходный envelope и `REPLICA IDENTITY FULL` для всех трёх таблиц. Ключи `id` и родительский `university_id` неизменны. Кафедру можно перенести между институтами одного университета; перенос между университетами отклоняется. Kafka tombstone игнорируется. [Mongo Sink 1.16.0](https://github.com/mongodb/mongo-kafka/blob/r1.16.0/src/main/java/com/mongodb/kafka/connect/sink/MongoSinkTopicConfig.java) сохраняет пользовательские параметры в `originalsStrings()` и создаёт обработчик через публичный конструктор с `MongoSinkTopicConfig`.

## Резервная иерархия групп

- Один документ на группу: `_id` и метаданные группы на верхнем уровне, `students` — объект `UUID → данные студента`. При первом событии студента может появиться документ без метаданных; group `r/c/u` применяет `$set` только к метаданным и не затирает `students`.
- Student `d` по первичному ключу удаляет только `students.<UUID>`; `before.group_id` не нужен. Tombstone Kafka игнорируется. `REPLICA IDENTITY` менять не надо.
- При student `u` `GroupsMongoSinkConnector` наследует официальный Sink и добавляет в его task ровно одну запись очистки. Сначала `upsert` в целевую группу (даже если её CDC ещё не пришёл), затем `$unset` того же UUID во всех **других** группах. Условный `updateMany` с одним `upsert` не годится: при наличии бывшей группы запрос найдёт её и не вставит отсутствующую целевую. [Контракт `CdcHandler` 1.16.0](https://github.com/mongodb/mongo-kafka/blob/r1.16.0/src/main/java/com/mongodb/kafka/connect/sink/cdc/CdcHandler.java) возвращает максимум один `WriteModel`, поэтому обе операции передаются в [штатную упорядоченную bulk-запись](https://github.com/mongodb/mongo-kafka/blob/r1.16.0/src/main/java/com/mongodb/kafka/connect/sink/StartedMongoSinkTask.java). Это не транзакция: сбой между шагами может временно оставить две копии; повтор из того же offset исправляет состояние.
- При group `d` остаётся только `{_id, deleted: true}` без метаданных и студентов: запоздавшее событие другого топика не воскресит группу. Живые полные группы: `{deleted: {$ne: true}, name: {$exists: true}}`. Не удалять эти маркеры, пока возможно дочитывание старых событий. Предполагается обычный порядок Kafka внутри партиции каждого PK и отсутствие повторного использования UUID удалённых групп; произвольная доставка старых событий после новых или ручная перемотка одной таблицы в существующую проекцию не поддерживаются.

## Локальные тесты

`mvn -B -ntp test` — Struct, HoistField, модели записей и защитные проверки. Для теста реальной записи запусти **отдельный одноразовый** `mongod` на `127.0.0.1` с новым каталогом данных, затем `mvn -B -ntp -Dlab5.mongo.port=<порт> package`. Тесты читают JSON выше, подставляют локальный URI и присваивают каждому сценарию уникальную БД; существующие данные не очищаются. Проверяются штатный CRUD, snapshot студента до группы, перенос в ещё не спроецированную группу, повтор, DELETE без старой группы и запоздавшее событие после удаления группы. Kafka-брокер и Avro wire формат эти тесты не поднимают: на входе реальные Connect Struct после десериализации.

Для университетского интеграционного теста добавь `-Dlab5.org.pg.port=<порт>`, указав **отдельный одноразовый** PostgreSQL на `127.0.0.1` с пустой БД `lab5_org_test` и тестовым администратором `lab5fixture` / `fixture-local`. Тест сам создаёт таблицы и роль только для чтения. Проверяются отражение через штатный task, точная структура BSON, сохранение `_id`, перенос кафедры, удаление и повторы.
