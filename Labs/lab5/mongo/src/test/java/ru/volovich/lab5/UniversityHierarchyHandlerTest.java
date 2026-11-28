package ru.volovich.lab5;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.transforms.HoistField;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.kafka.connect.sink.MongoSinkTopicConfig;
import com.mongodb.kafka.connect.sink.converter.SinkConverter;

class UniversityHierarchyHandlerTest {
    static final String U = "00000000-0000-4000-8000-000000000001";
    static final String I = "00000000-0000-4000-8000-000000000002";
    static final String D = "00000000-0000-4000-8000-000000000003";
    static final String I2 = "00000000-0000-4000-8000-000000000004";
    static final BsonDocument FILTER = BsonDocument.parse("{university_id:'" + U + "'}");
    private static final String PREFIX = "postgres.public.";
    private static final Schema ROW = SchemaBuilder.struct().optional().field("id", Schema.STRING_SCHEMA)
            .field("university_id", Schema.OPTIONAL_STRING_SCHEMA).build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("schema", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).build();
    private static final Schema ENVELOPE = SchemaBuilder.struct().field("op", Schema.STRING_SCHEMA)
            .field("source", SOURCE).field("before", ROW).field("after", ROW).build();
    private static final SinkConverter CONVERTER = new SinkConverter();

    @Test void routesAllRowOperationsByAffectedUniversity() {
        var calls = new ArrayList<UUID>();
        for (String table : List.of("universities", "institutes", "departments")) {
            String id = table.equals("universities") ? U : table.equals("institutes") ? I : D;
            var handler = handler(table, uuid -> { calls.add(uuid); return null; });
            for (String op : List.of("c", "u", "d", "r")) {
                var model = (DeleteOneModel<?>) handler.handle(CONVERTER.convert(event(table, op, id))).orElseThrow();
                assertEquals(FILTER, model.getFilter().toBsonDocument());
            }
        }
        assertEquals(12, calls.size());
        assertTrue(calls.stream().allMatch(UUID.fromString(U)::equals));
    }

    @Test void childFirstAndReplayedEventsUseOnlyTheCurrentSqlProjection() {
        var full = BsonDocument.parse("{university_id:'" + U + "',name:'U',institutes:[{institute_id:'" + I
                + "',departments:[{department_id:'" + D + "'}]}]}");
        var withoutChild = BsonDocument.parse("{university_id:'" + U + "',name:'U',institutes:[]}");
        var current = new BsonDocument[] { full };
        var childHandler = handler("departments", uuid -> current[0]);
        var child = CONVERTER.convert(event("departments", "c", D));
        assertEquals(full, ((ReplaceOneModel<?>) childHandler.handle(child).orElseThrow()).getReplacement());
        current[0] = withoutChild;
        var parent = handler("universities", uuid -> current[0]);
        assertEquals(withoutChild, ((ReplaceOneModel<?>) parent.handle(
                CONVERTER.convert(event("universities", "r", U))).orElseThrow()).getReplacement());
        for (int i = 0; i < 2; i++) {
            var replay = (ReplaceOneModel<?>) childHandler.handle(child).orElseThrow();
            assertEquals(withoutChild, replay.getReplacement());
            assertEquals(FILTER, replay.getFilter().toBsonDocument());
            assertTrue(replay.getReplaceOptions().isUpsert());
        }
        current[0] = null;
        assertInstanceOf(DeleteOneModel.class, childHandler.handle(child).orElseThrow());
    }

    @Test void rejectsInvalidRoutingWithoutReadingSqlAndIgnoresTombstones() {
        var handler = handler("departments", uuid -> fail("Unexpected SQL read"));
        assertThrows(DataException.class, () -> handler.handle(CONVERTER.convert(event("institutes", "c", I))));
        assertThrows(DataException.class, () -> handler("students", uuid -> fail("Unexpected SQL read"))
                .handle(CONVERTER.convert(event("students", "c", D))));
        assertThrows(DataException.class, () -> handler.handle(CONVERTER.convert(event("departments", "t", D))));
        assertThrows(DataException.class, () -> handler.handle(CONVERTER.convert(event("departments", "d", D, null, U))));
        assertThrows(DataException.class, () -> handler.handle(CONVERTER.convert(event("departments", "u", D, U, I2))));
        assertThrows(DataException.class, () -> handler.handle(CONVERTER.convert(event("departments", "c", "1-1-1-1-1"))));
        assertTrue(handler.handle(CONVERTER.convert(event("departments", null, D))).isEmpty());
    }

    @Test void sqlErrorIsNotMistakenForAnAbsentUniversityAndDoesNotLeakCredentials() {
        var handler = handler("universities", uuid -> { throw new SQLException("private-url", "08001"); });
        var error = assertThrows(ConnectException.class, () -> handler.handle(CONVERTER.convert(event("universities", "c", U))));
        assertFalse(error.getMessage().contains("private-url"));
        assertNull(error.getCause());
    }

    private static UniversityHierarchyHandler handler(String table, UniversityHierarchyHandler.HierarchyReader reader) {
        return new UniversityHierarchyHandler(new MongoSinkTopicConfig(PREFIX + table, Map.of("database", "test"), false), reader);
    }

    static SinkRecord event(String table, String op, String id) {
        return event(table, op, id, U, U);
    }

    private static SinkRecord event(String table, String op, String id, String beforeUniversity, String afterUniversity) {
        Struct envelope = null;
        if (op != null) {
            var source = new Struct(SOURCE).put("schema", "public").put("table", table);
            envelope = new Struct(ENVELOPE).put("op", op).put("source", source);
            if (List.of("u", "d").contains(op)) envelope.put("before", row(id, beforeUniversity));
            if (!op.equals("d")) envelope.put("after", row(id, afterUniversity));
        }
        var record = new SinkRecord(PREFIX + table, 0, Schema.STRING_SCHEMA, "Struct{id=" + id + "}",
                envelope == null ? null : ENVELOPE, envelope, 1);
        try (var hoist = new HoistField.Key<SinkRecord>()) {
            hoist.configure(Map.of("field", "id"));
            return hoist.apply(record);
        }
    }

    private static Struct row(String id, String university) {
        return new Struct(ROW).put("id", id).put("university_id", university);
    }
}
