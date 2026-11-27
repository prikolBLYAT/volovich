package ru.volovich.lab4;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RedisSinkTaskTest {
    private static final String TOPIC = "postgres.public.students";
    private static final String ID = "00000000-0000-0000-0000-000000000001";
    private static final String KEY = ID;
    private static final String OTHER_KEY = "00000000-0000-0000-0000-000000000002";
    private static final Schema ROW = SchemaBuilder.struct().optional()
            .field("id", Schema.STRING_SCHEMA).field("first_name", Schema.OPTIONAL_STRING_SCHEMA).build();
    private static final Schema EVENT = SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA).field("before", ROW).field("after", ROW).build();

    @Test
    void snapshotAndCreateWriteJsonAndUpdateOverwritesTheSameKey() {
        Map<String, String> redis = new HashMap<>();
        apply(redis, event("r", null, row(ID, "Анна")));
        assertProfile(redis, "Анна");
        apply(redis, event("c", null, row(ID, "Иван")));
        assertProfile(redis, "Иван");
        apply(redis, event("u", null, row(ID, "Пётр")));
        assertProfile(redis, "Пётр");
    }

    @Test
    void deleteNeedsOnlyTheOldIdAndCanBeReplayedWithItsTombstone() {
        Map<String, String> redis = new HashMap<>(Map.of(KEY, "{}", OTHER_KEY, "чужая карточка"));
        SinkRecord delete = event("d", row(ID, null), null);
        apply(redis, delete, record(TOPIC, null), delete);
        assertEquals(Map.of(OTHER_KEY, "чужая карточка"), redis);
    }

    @Test
    void rejectsInvalidIdsAndUnexpectedTopicsWithoutWriting() {
        Map<String, String> redis = new HashMap<>();
        assertThrows(DataException.class, () -> apply(redis, event("d", row("1-1-1-1-1", null), null)));
        assertThrows(DataException.class, () -> apply(redis, record("postgres.public.groups", null)));
        assertThrows(DataException.class, () -> apply(redis, event("c", null, null)));
        assertThrows(DataException.class, () -> apply(redis, event("t", null, null)));
        assertTrue(redis.isEmpty());
    }

    private static void assertProfile(Map<String, String> redis, String name) {
        assertEquals(1, redis.size());
        JSONObject profile = new JSONObject(redis.get(KEY));
        assertEquals(ID, profile.getString("student_id"));
        assertEquals(name, profile.getString("first_name"));
    }

    private static Struct row(String id, String name) {
        return new Struct(ROW).put("id", id).put("first_name", name);
    }

    private static SinkRecord event(String op, Struct before, Struct after) {
        return record(TOPIC, new Struct(EVENT).put("op", op).put("before", before).put("after", after));
    }

    private static SinkRecord record(String topic, Struct value) {
        return new SinkRecord(topic, 0, null, null, value == null ? null : EVENT, value, 0);
    }

    private static void apply(Map<String, String> redis, SinkRecord... records) {
        new RedisSinkTask().write(List.of(records), redis::put, redis::remove);
    }
}
