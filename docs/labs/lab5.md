# Практика №5. CDC в Neo4j и MongoDB

Используем тот же `postgres-source` (Debezium, `pgoutput`) и топики `postgres.public.*`, что и в работе №4. Для Neo4j и MongoDB добавляем отдельные sink-коннекторы, источник и существующие sink не перенастраиваем.

Зачем нужна эта схема, чем отличаются хранилища и что происходит с записью на каждом шаге: [описание реализации и технологий](lab5-theory.md).

## Neo4j

В каталоге [`Labs/lab5/neo4j`](../../Labs/lab5/neo4j/) пять файлов Cypher. `render_sink.py` собирает из них настройки `neo4j.cypher.topic.<топик>` для Kafka Connect. В `event` приходит вся запись Debezium, включая `op`, `before` и `after`.

| Топик | Что меняется в графе |
|---|---|
| `groups` | `Group`, связи со студентами и расписанием, если те пришли раньше |
| `students` | `Student` и `BELONGS_TO`; при переводе старая связь удаляется |
| `courses` | `Course` и связь с уже пришедшими лекциями |
| `lectures` | `Lecture`, `OF_COURSE` и связь с уже пришедшими занятиями |
| `schedule` | `Schedule`, `HAS_SCHEDULE` и `FOR_LECTURE` |

`r/c/u` записывают `after` через `MERGE` по UUID. При `d` удаляем узел и его связи по `before.id`. Пустое Kafka-сообщение после удаления не меняет граф. Дочерние записи сохраняют свои внешние ключи, поэтому связь можно достроить, когда запись о родителе приходит позже. `schema.cypher` содержит индексы и ограничения для поиска узлов и связей. Для `Group.id` переиспользуем индекс лабы №3.

Имя и код специальности не входят в событие `courses`: для знакомого `speciality_id` берём их из имеющихся курсов в графе. Если для специальности в графе ещё нет метаданных, их нужно заполнить отдельно; иначе отчёту №2 этих полей не хватит. Оргиерархию в граф не переносим.

В конфиге Neo4j `latest` рассчитан на уже заполненный учебный граф: новый sink читает изменения после старта, без повторной загрузки всей истории. Это не восстанавливает события, произошедшие до подключения.

### Проверка обработчиков

Из корня проекта, с доступом к учебному Neo4j и локальным `.env` (`NEO4J_HOST`, `NEO4J_BOLT_PORT`, `NEO4J_AUTH`):

```bash
LAB5_GRAPH_TESTS=1 uv run --no-project --with 'neo4j>=5.26,<6' --with python-dotenv python -B Labs/lab5/neo4j/test_graph.py -v
```

Тест подаёт события в те же запросы, что используются в конфиге. Строит граф с приходом дочерних строк раньше родительских, проверяет обновления, удаление, повторы, пустые сообщения и перевод в другую группу. Тестовые записи создаются внутри транзакции, которая откатывается. Это проверка Cypher на реальном Neo4j, не сквозной тест через Kafka.

## MongoDB

В [`Labs/lab5/mongo`](../../Labs/lab5/mongo/) два конфига: штатный `PostgresHandler` проверяет CRUD в `lab5_groups_smoke`, а собственный Java `GroupsCdcHandler` объединяет `groups` и `students` в `lab5_groups_hierarchy`. `university_hierarchy` не участвует. В документе группы студенты лежат под своими UUID, поэтому повтор не добавляет вторую запись. При переводе сначала записываем студента в целевую группу, затем удаляем его из старой. Эти две записи не атомарны: если процесс упадёт между ними, повтор события завершит перенос. Подробности и команды сборки есть в [README MongoDB](../../Labs/lab5/mongo/README.md).

## Подготовка стенда

Neo4j 5.26 и MongoDB 8.0 уже запущены на `docker-vl`, оба доступны из сети `practics_db_net`. Повторно их не создаём. Для Kafka Connect 6.2.0 / Java 11 используем [Neo4j Sink 5.1.19](https://github.com/neo4j/neo4j-kafka-connector/releases/tag/5.1.19) и MongoDB Sink 1.16.0 с нашим Java JAR. JAR Neo4j и оба JAR MongoDB размещаем в двух отдельных каталогах `data/connect-jars`.

[`kafka-connect.override.yaml`](../../Labs/lab5/kafka-connect.override.yaml) подключается последним, после базового Compose и серверного override лабы №4. Он оставляет REST на `127.0.0.1:8083`, включает ограниченный `Lab4SecretProvider` и разрешает только `auto.offset.reset=latest` для Neo4j Sink. Собранный заново JAR Redis Sink содержит оба класса настроек worker. Прежний файл секретов лабы №4 остаётся на месте; для лабы №5 нужен отдельный `/data/lab5/credentials.properties` с полями `neo4j_user`, `neo4j_password`, `mongodb_uri`. Реальные значения хранятся только на сервере.

После подключения проверяем `INSERT → UPDATE → DELETE` на новых UUID и перевод студента между двумя тестовыми группами. Перед перезапуском и после него проверяем `postgres-source`, Redis Sink и Elasticsearch Sink. Генератор, тома, слоты и сохранённые offsets не трогаем.

### 1. Собрать JAR и подготовить настройки

На машине с Java 11, Maven и Python 3 из корня репозитория:

```bash
mvn -B -ntp -f Labs/lab4/redis-sink/pom.xml verify
mvn -B -ntp -f Labs/lab5/mongo/pom.xml package
python3 Labs/lab5/neo4j/render_sink.py > neo4j-config.json
```

Первая сборка обновляет JAR существующего Redis Sink, в котором также лежат классы настроек worker. Вторая собирает только наш MongoDB-плагин. Он работает вместе со штатным MongoDB Sink, а не вместо него. `neo4j-config.json` содержит только объект `config`; его можно передать непосредственно в `PUT /connectors/lab5-neo4j-cdc-sink/config`. MongoDB JSON-файлы уже содержат `name` и `config`, то есть готовы для `POST /connectors`.

### 2. Подготовить сервер

Команды ниже предполагают доступ с правами на Docker и рабочий каталог `/root/practics/kafka`. Базовый файл — `docker-compose.yaml`; в `docker-compose.lab4.yaml` остаётся действующая конфигурация лабы №4. Перед заменой скопировать старый `data/connect-jars/lab4-volovich/redis-cdc-sink-1.0.0.jar` в закрытый каталог **вне** `connect-jars`, иначе worker может загрузить обе версии.

- `data/connect-jars/lab5-neo4j/neo4j-kafka-connect-5.1.19.jar`: официальный JAR, SHA-256 `0e557923709c0a6b0d1ac6adb2fa4e9bc2a0de50e80bccc4b3f30804933c9447`.
- `data/connect-jars/lab5-mongo/`: [официальный MongoDB Sink JAR](https://repo.maven.apache.org/maven2/org/mongodb/kafka/mongo-kafka-connect/1.16.0/mongo-kafka-connect-1.16.0-all.jar) с SHA-256 `7ca14154b9faaad79894ee6f9e8e0af2a52e0a2c56af9153337be400dae76261` и собранный `mongo-cdc-handler-1.0.0.jar` рядом.
- `data/connect-jars/lab4-volovich/redis-cdc-sink-1.0.0.jar`: новый JAR взамен старого, под тем же именем. Старый остаётся в резервной копии.
- `connectors/lab5/`: `schema.cypher`, конфиги MongoDB и сгенерированный конфиг Neo4j. `Labs/lab5/kafka-connect.override.yaml` разместить рядом с базовым Compose под именем `docker-compose.lab5.yaml`.
- `data/lab5/credentials.properties`: ключи `neo4j_user`, `neo4j_password`, `mongodb_uri`. Файл на хосте `root:1000`, `0640`, с read-only bind mount в worker. В URI указывать пользователя, которому разрешены только `db.lab5_groups_smoke` и `db.lab5_groups_hierarchy`. Никаких реальных паролей в конфигурациях коннекторов, Git или командах в истории shell.

Каталоги плагинов должны быть доступны на чтение и проход для `appuser` (UID/GID `1000`): каталоги `0755`, JAR `0644`. Если создавать каталоги с `umask 077`, явно проверить режим: один недоступный подкаталог может помешать загрузке всех плагинов из `/data/connect-jars`.

Граф уже создан в предыдущих работах. Применить к нему только индексы и ограничения:

```bash
docker exec -i neo4j sh -c '
  export NEO4J_USERNAME="${NEO4J_AUTH%%/*}" NEO4J_PASSWORD="${NEO4J_AUTH#*/}"
  exec cypher-shell --fail-fast
' < connectors/lab5/schema.cypher
```

### 3. Пересоздать только Kafka Connect

Проверить слияние Compose без вывода его полного содержимого и перезапустить только нужный worker:

```bash
cd /root/practics/kafka
compose=(docker compose -p kafka -f docker-compose.yaml -f docker-compose.lab4.yaml -f docker-compose.lab5.yaml)
"${compose[@]}" config --quiet
"${compose[@]}" up -d --no-deps kafka-connect
curl -fsS http://127.0.0.1:8083/connector-plugins
```

Перед регистрацией новых sink убедиться, что старые `postgres-source`, `redis-students-sink`, `elasticsearch-cdc-sink` и их задачи в `RUNNING`. `RUNNING` для самого коннектора недостаточно: задача при этом может иметь статус `FAILED`.

Проверочные URL: `/connectors/<имя>/status`, `/connectors/<имя>/topics`, `/connector-plugins`. REST слушает loopback на самом `docker-vl`; не открывать управляющий порт в сеть для запуска проверки.

### 4. Зарегистрировать три sink

Если их ещё нет, отправить MongoDB-конфиги из `connectors/lab5/` в том формате, в котором они лежат в репозитории:

```bash
for f in mongo-smoke-sink.json mongo-hierarchy-sink.json; do
  curl -fsS -X POST -H 'Content-Type: application/json' \
    --data-binary "@connectors/lab5/$f" http://127.0.0.1:8083/connectors
done

# Путь к JSON из шага 1, если на сервер перенесён именно объект config:
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data-binary @neo4j-config.json \
  http://127.0.0.1:8083/connectors/lab5-neo4j-cdc-sink/config
```

На текущем стенде `connectors/lab5/neo4j-sink.json` уже обёрнут в `{"name": ..., "config": ...}` и тоже регистрируется через `POST /connectors`. Не регистрировать повторно под новым именем: новый sink использует другие offsets, а два потребителя не нужны. Для чтения статусов без вывода конфигов и секретов:

```bash
curl -fsS 'http://127.0.0.1:8083/connectors?expand=status' | \
  python3 -c 'import sys,json; print({k:(v["status"]["connector"]["state"], [t["state"] for t in v["status"]["tasks"]]) for k,v in json.load(sys.stdin).items()})'
```

Как читать результат: новых sink три (`lab5-neo4j-cdc-sink`, `lab5-mongo-postgres-smoke`, `lab5-mongo-groups-hierarchy`), старых коннекторов тоже три, у каждого должна быть одна задача `RUNNING`. Для MongoDB первый запуск обрабатывает сохранённый snapshot; Neo4j начинает с конца топика, если у этого sink ещё нет offset.

### 5. Прогнать демонстрацию

На `docker-vl` скрипт уже установлен в `/root/practics/kafka/connectors/lab5/smoke.py`. Запускать с правом `docker exec`:

```bash
sudo python3 -B /root/practics/kafka/connectors/lab5/smoke.py
```

Из репозитория на том же хосте: `sudo python3 -B Labs/lab5/smoke.py`. Источник — база PostgreSQL `postgres`, **не** `db` из `POSTGRES_DB` контейнера. В MongoDB результат, наоборот, лежит в `db`. Для проверки скрипт читает целевые базы через их CLI внутри контейнеров. Пароли не выводятся.

1. `preflight`: выбираются новые UUID и проверяется отсутствие совпадающих записей.
2. `INSERT`: создаются две группы, студент, курс, лекция и занятие. Проверяем целиком путь `Student → Group → Schedule → Lecture → Course` и документ группы со студентом.
3. `UPDATE`: меняются поля всех пяти таблиц. Проверяем новые значения во всех проекциях, где эти поля используются.
4. `TRANSFER`: студент и занятие переводятся во вторую группу. Neo4j должен показать ровно одну актуальную связь для каждого; MongoDB — карточку студента только под UUID новой группы.
5. `DELETE`: убираются тестовые строки. В графе не должно остаться их узлов, в MongoDB проверочная коллекция не содержит тестовых групп, а в иерархической остаются только маркеры удаления групп (`deleted: true`, без метаданных и студентов).

Скрипт печатает UUID и в `finally` удаляет только свои строки из PostgreSQL. Если запуск принудительно оборван, сверить именно напечатанные UUID. Не заменять очистку сбросом или повторным запуском генератора.

#### Посмотреть события Kafka отдельно

Сначала, **до прогона**, узнать конечный offset нужного топика. Для примера — `students`:

```bash
docker exec broker kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list broker:29092 --topic postgres.public.students --time -1
```

На стенде эти топики имеют по одной партиции (`0`). После прогона подставить её исходный offset и UUID студента из вывода `smoke.py`. Команда ниже выводит только операции этого UUID, не весь конверт с данными:

```bash
START=166  # пример для зафиксированного прогона; для нового взять значение до запуска
STUDENT=9a5c5545-2654-446c-8083-b5b89a7d0519
docker exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server broker:29092 --topic postgres.public.students \
  --partition 0 --offset "$START" --max-messages 5 --timeout-ms 10000 \
  --property schema.registry.url=http://schema-registry:8081 \
  --property print.key=true \
  --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer | \
  python3 -c 'import json,sys; key="Struct{id="+sys.argv[1]+"}"; rows=(line.partition("\t") for line in sys.stdin); print([json.loads(v)["op"] if v.strip()!="null" else "tombstone" for k,sep,v in rows if sep and k==key])' "$STUDENT"
```

Если во время демонстрации были чужие записи в том же топике, `--max-messages` взять по разнице конечных offsets до/после, а не по ожидаемому числу CRUD-событий. Чтение явной партиции с заданной позиции не перематывает рабочую группу Kafka Connect.

### Что показать преподавателю

1. Открыть `students.cypher` и показать, как `MERGE` сохраняет один `Student`, а старое `BELONGS_TO` удаляется. Затем показать конфиг с пятью параметрами `neo4j.cypher.topic.*`.
2. Открыть `GroupsCdcHandler.java`, показать ветки `GROUPS` и `STUDENTS`, затем `GroupsMongoSinkConnector.java`: почему при переводе сначала `upsert`, а потом удаление старой копии. Штатный `PostgresHandler` работает в отдельной проверочной коллекции.
3. Если попросят запуск, показать статусы, прогнать `smoke.py` и связать один UUID с `op` в Kafka и результатами в Neo4j и MongoDB. Доступный на стенде Control Center (`http://10.50.50.15:9021/`) удобен для просмотра топиков; проверка REST выполняется на самом `docker-vl`.

### Фактический результат на `docker-vl`

Сквозной прогон 27 ноября 2026 г. (UTC) завершился с кодом `0`. `INSERT`, `UPDATE`, `TRANSFER`, `DELETE student` и `DELETE remaining` прошли в Neo4j и в обеих коллекциях MongoDB. В PostgreSQL тестовых строк не осталось. В Neo4j после прогона осталось 32 группы, 160 студентов, 32 курса, 320 лекций и 1 440 занятий. В MongoDB — 32 активные группы с 160 студентами, 32 документа в проверочной коллекции и 2 документа в `university_hierarchy`. До прогона сверены все 160 пар «студент → группа» между PostgreSQL и MongoDB.

Прочитанные диапазоны Kafka (партиция `0`, правая граница не включена):

| Топик | Offsets | Операции по тестовым UUID |
| --- | --- | --- |
| `postgres.public.groups` | `[32, 39)` | Первая группа: `c, u, d, tombstone`; вторая: `c, d, tombstone` |
| `postgres.public.students` | `[166, 171)` | `c, u, u, d, tombstone` |
| `postgres.public.courses` | `[32, 36)` | `c, u, d, tombstone` |
| `postgres.public.lectures` | `[320, 324)` | `c, u, d, tombstone` |
| `postgres.public.schedule` | `[1440, 1445)` | `c, u, u, d, tombstone` |

На сервере результаты сохранены в `/root/practics/kafka/connectors/lab5/smoke-full-kmzeGpMn.log` и `kafka-full-kmzeGpMn.json` в том же каталоге. После прогона все шесть коннекторов и их задачи были в `RUNNING`; у sink лабы №5 не было отставания. Redis Sink и Elasticsearch Sink также дошли до конца проверенных топиков: после удаления тестового студента ключ Redis отсутствовал, а Elasticsearch ответил `404` на чтение его документа. `debezium_slot` остался активным, новые топики не создавались.

### Если стенд не отвечает

- `8083` недоступен с другого компьютера: так и задумано. Запускать `curl` непосредственно на `docker-vl` либо использовать согласованный SSH-туннель.
- Worker запускается, но не видит плагины или пишет `AccessDeniedException` при просмотре `connect-jars`: проверить права прохода по каталогам от UID `1000` и читаемость JAR. Лишь затем перезапускать worker.
- Задача `FAILED` или отстаёт: проверить статус задачи, имя топика и Kafka lag командой `docker exec broker kafka-consumer-groups --bootstrap-server broker:29092 --describe --group connect-lab5-neo4j-cdc-sink`. Не печатать целиком конфиги и логи с параметрами подключения.
- События в Kafka есть, а MongoDB пуста: проверить, что префикс `postgres.public.`, база MongoDB `db`, доступен Schema Registry и сохранён `HoistField$Key`. Если исходный snapshot уже удалён из Kafka, `earliest` не восстановит его. Не сбрасывать offsets в существующей проекции наугад.

### Откат

Если проблема только в новой проекции, остановить соответствующий sink через `PUT /connectors/<имя>/pause` и проверить статус. Если новый worker не запускается, сохранить причину из лога без секретов, восстановить прежний Redis JAR из резервной копии, временно вынести только новые `lab5-neo4j` и `lab5-mongo` из `data/connect-jars` и запустить Compose лабы №4 без нового override. Перед таким откатом работающего worker сначала убрать только три регистрации лабы №5 через REST, чтобы старому worker не пришлось запускать отсутствующие плагины. Не удалять тома, данные, `debezium_slot` или offsets. На `docker-vl` резервная копия исходного Redis JAR: `/root/practics/kafka/lab5-rollback.kmzeGpMn/`.
