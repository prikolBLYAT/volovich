package ru.volovich.lab4;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.json.JSONObject;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public final class RedisSinkTask extends SinkTask {
    private static final String TOPIC = "postgres.public.students";
    private final JsonConverter json = new JsonConverter();
    private Jedis redis;

    public RedisSinkTask() {
        json.configure(Map.of("schemas.enable", false), false);
    }

    @Override
    public void start(Map<String, String> properties) {
        AbstractConfig config = new AbstractConfig(RedisSinkConnector.CONFIG, properties, false);
        Password password = config.getPassword("redis.password");
        var client = DefaultJedisClientConfig.builder().timeoutMillis(3000);
        if (password != null) {
            client.password(password.value());
        }
        redis = new Jedis(new HostAndPort(config.getString("redis.host"), config.getInt("redis.port")), client.build());
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        try {
            write(records, (key, profile) -> redis.setex(key, 86400, profile), redis::del);
        } catch (JedisConnectionException e) {
            throw new RetriableException("Нет соединения с Redis; пачка не подтверждена", e);
        }
    }

    void write(Collection<SinkRecord> records, BiConsumer<String, String> set, Consumer<String> delete) {
        for (SinkRecord record : records) {
            if (!TOPIC.equals(record.topic())) {
                throw new DataException("Redis Sink принимает только " + TOPIC);
            }
            if (record.value() == null) {
                // Debezium уже передал UUID в событии удаления перед tombstone.
                continue;
            }
            if (!(record.value() instanceof Struct)) {
                throw new DataException("Ожидалась структура события Debezium");
            }
            Struct event = (Struct) record.value();
            String op = event.getString("op");
            if ("d".equals(op)) {
                delete.accept(key(event.getStruct("before")));
            } else if ("r".equals(op) || "c".equals(op) || "u".equals(op)) {
                Struct row = event.getStruct("after");
                String id = key(row);
                String value = new String(json.fromConnectData(TOPIC, row.schema(), row), StandardCharsets.UTF_8);
                set.accept(id, new JSONObject(value).put("student_id", id).toString());
            } else {
                throw new DataException("Неизвестная операция Debezium для students");
            }
        }
    }

    private static String key(Struct row) {
        String id = row == null ? null : row.getString("id");
        if (id == null || !id.matches("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")) {
            throw new DataException("В событии Debezium нет корректного UUID студента");
        }
        return UUID.fromString(id).toString();
    }

    @Override
    public void stop() {
        if (redis != null) {
            redis.close();
        }
    }

    @Override
    public String version() {
        return RedisSinkConnector.VERSION;
    }
}
