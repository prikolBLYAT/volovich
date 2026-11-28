package ru.volovich.lab5;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.transforms.HoistField;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

import com.mongodb.client.model.UpdateManyModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.WriteModel;
import com.mongodb.kafka.connect.sink.MongoSinkTopicConfig;
import com.mongodb.kafka.connect.sink.cdc.debezium.rdbms.postgres.PostgresHandler;
import com.mongodb.kafka.connect.sink.converter.SinkConverter;

class GroupsCdcHandlerTest {
    static final String GROUPS = "postgres.public.groups";
    static final String STUDENTS = "postgres.public.students";
    static final String A = "00000000-0000-4000-8000-000000000001";
    static final String B = "00000000-0000-4000-8000-000000000002";
    static final String STUDENT = "00000000-0000-4000-8000-000000000003";
    static final String OTHER = "00000000-0000-4000-8000-000000000004";
    private static final Schema ROW = SchemaBuilder.struct().optional().field("id", Schema.STRING_SCHEMA)
            .field("group_id", Schema.OPTIONAL_STRING_SCHEMA).field("name", Schema.OPTIONAL_STRING_SCHEMA)
            .field("first_name", Schema.OPTIONAL_STRING_SCHEMA).field("curator", Schema.OPTIONAL_STRING_SCHEMA).build();
    private static final Schema ENVELOPE = SchemaBuilder.struct().field("op", Schema.STRING_SCHEMA)
            .field("before", ROW).field("after", ROW).build();
    private static final SinkConverter CONVERTER = new SinkConverter();

    @Test void smokeUsesTheSameWrappedKeyForCreateUpdateDeleteAndIgnoresTombstone() {
        var handler = new PostgresHandler(new MongoSinkTopicConfig(GROUPS, Map.of("database", "test"), false));
        for (String op : List.of("c", "u", "d")) {
            var model = handler.handle(CONVERTER.convert(group(op, A, "A"))).orElseThrow();
            String filter = model instanceof com.mongodb.client.model.DeleteOneModel
                    ? ((com.mongodb.client.model.DeleteOneModel<?>) model).getFilter().toBsonDocument().toJson()
                    : ((com.mongodb.client.model.ReplaceOneModel<?>) model).getFilter().toBsonDocument().toJson();
            assertEquals(BsonDocument.parse("{_id:{id:'Struct{id=" + A + "}'}}"), BsonDocument.parse(filter));
        }
        assertTrue(handler.handle(CONVERTER.convert(event(GROUPS, null, A, null, null))).isEmpty());
    }

    @Test void groupSnapshotUpdatesMetadataButNeverReplacesStudents() {
        var model = (UpdateOneModel<?>) write(group("r", A, "A"));
        var update = model.getUpdate().toBsonDocument();
        assertEquals(BsonDocument.parse("{name:'A',curator:null}"), update.getDocument("$set"));
        assertEquals(BsonDocument.parse("{students:{}}"), update.getDocument("$setOnInsert"));
    }

    @Test void updateUpsertsTargetBeforeCleaningOnlyTheSameStudentFromOtherGroups() {
        var records = GroupsMongoSinkConnector.HierarchyTask.expand(List.of(student("u", STUDENT, B, "$name")));
        assertEquals(2, records.size());
        var upsert = (UpdateOneModel<?>) write(records.get(0));
        assertTrue(upsert.getOptions().isUpsert());
        assertEquals(BsonDocument.parse("{_id:'" + B + "'}"), upsert.getFilter().toBsonDocument());
        var cleanup = (UpdateManyModel<?>) write(records.get(1));
        assertEquals(BsonDocument.parse("{_id:{$ne:'" + B + "'},'students." + STUDENT + "':{$exists:true}}"),
                cleanup.getFilter().toBsonDocument());
        assertEquals(BsonDocument.parse("{$unset:{'students." + STUDENT + "':''}}"), cleanup.getUpdate().toBsonDocument());
    }

    @Test void deleteUsesPrimaryKeyWhenBeforeHasNoGroupOrIsMissing() {
        var keyedOnly = event(STUDENTS, "d", STUDENT, null, null);
        var beforeIdOnly = student("d", STUDENT, null, null);
        var model = (UpdateManyModel<?>) write(keyedOnly);
        assertEquals(BsonDocument.parse("{'students." + STUDENT + "':{$exists:true}}"), model.getFilter().toBsonDocument());
        assertEquals(model.getUpdate(), ((UpdateManyModel<?>) write(beforeIdOnly)).getUpdate());
        assertTrue(new GroupsCdcHandler(new MongoSinkTopicConfig(STUDENTS, Map.of("database", "test"), false))
                .handle(CONVERTER.convert(event(STUDENTS, null, STUDENT, null, null))).isEmpty());
    }

    @Test void refusesAmbiguousDeletesAndInvalidFieldPaths() {
        assertThrows(DataException.class, () -> write(event(STUDENTS, "d", STUDENT, row(OTHER, null), null)));
        assertThrows(DataException.class, () -> write(student("u", STUDENT, "$bad.path", null)));
        assertThrows(DataException.class, () -> write(student("t", STUDENT, null, null)));
    }

    private static WriteModel<BsonDocument> write(SinkRecord record) {
        return new GroupsCdcHandler(new MongoSinkTopicConfig(record.topic(), Map.of("database", "test"), false))
                .handle(CONVERTER.convert(record)).orElseThrow();
    }

    static SinkRecord group(String op, String id, String name) {
        return event(GROUPS, op, id, "d".equals(op) || "u".equals(op) ? row(id, null) : null,
                "d".equals(op) ? null : row(id, null).put("name", name));
    }

    static SinkRecord student(String op, String id, String group, String name) {
        return event(STUDENTS, op, id, "d".equals(op) || "u".equals(op) ? row(id, null) : null,
                "d".equals(op) ? null : row(id, group).put("first_name", name));
    }

    private static Struct row(String id, String group) {
        return new Struct(ROW).put("id", id).put("group_id", group);
    }

    private static SinkRecord event(String topic, String op, String id, Struct before, Struct after) {
        var record = new SinkRecord(topic, 0, Schema.STRING_SCHEMA, "Struct{id=" + id + "}",
                op == null ? null : ENVELOPE,
                op == null ? null : new Struct(ENVELOPE).put("op", op).put("before", before).put("after", after), 1);
        try (var hoist = new HoistField.Key<SinkRecord>()) {
            hoist.configure(Map.of("field", "id"));
            return hoist.apply(record);
        }
    }
}
