package ru.volovich.lab5;

import static org.junit.jupiter.api.Assertions.*;
import static ru.volovich.lab5.GroupsCdcHandlerTest.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import org.bson.BsonDocument;
import org.bson.BsonString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.kafka.connect.MongoSinkConnector;
import com.mongodb.kafka.connect.sink.MongoSinkTask;

@EnabledIfSystemProperty(named = "lab5.mongo.port", matches = "[0-9]+")
class MongoSinkTest {
    @Test void stockPostgresHandlerCreatesUpdatesAndDeletes() throws Exception {
        withSink("mongo-smoke-sink.json", (task, collection) -> {
            task.put(List.of(group("c", A, "A")));
            assertEquals("A", collection.find().first().getString("name").getValue());
            task.put(List.of(group("u", A, "renamed")));
            assertEquals(1, collection.countDocuments());
            assertEquals("renamed", collection.find().first().getString("name").getValue());
            task.put(List.of(group("d", A, null)));
            assertEquals(0, collection.countDocuments());
        });
    }

    @Test void snapshotMoveReplayAndDeletesConvergeWithStudentsFirst() throws Exception {
        withSink("mongo-hierarchy-sink.json", (task, collection) -> {
            var snapshot = student("r", STUDENT, A, "first");
            task.put(List.of(snapshot, snapshot, student("c", OTHER, A, "other"), group("r", A, "A")));
            assertEquals(2, find(collection, A).getDocument("students").size());
            assertEquals("A", find(collection, A).getString("name").getValue());

            var move = student("u", STUDENT, B, "$literal text");
            task.put(List.of(move, move, group("r", B, "B")));
            assertFalse(find(collection, A).getDocument("students").containsKey(STUDENT));
            assertTrue(find(collection, A).getDocument("students").containsKey(OTHER));
            assertEquals("$literal text", find(collection, B).getDocument("students").getDocument(STUDENT)
                    .getString("first_name").getValue());

            var delete = student("d", STUDENT, null, null);
            task.put(List.of(delete, delete));
            assertTrue(find(collection, B).getDocument("students").isEmpty());
            assertEquals(1, find(collection, A).getDocument("students").size());

            task.put(List.of(group("d", A, null), student("u", OTHER, A, "late"), student("d", OTHER, null, null)));
            assertEquals(BsonDocument.parse("{_id:'" + A + "',deleted:true}"), find(collection, A));
            assertEquals(2, collection.countDocuments());
        });
    }

    private static BsonDocument find(MongoCollection<BsonDocument> collection, String id) {
        return collection.find(new BsonDocument("_id", new BsonString(id))).first();
    }

    private static void withSink(String file, Scenario scenario) throws Exception {
        // Только изолированный локальный mongod; каждый тест пишет в новую БД и не делает drop.
        String uri = "mongodb://127.0.0.1:" + System.getProperty("lab5.mongo.port") + "/?serverSelectionTimeoutMS=5000";
        var props = new HashMap<String, String>();
        BsonDocument.parse(Files.readString(Path.of(file))).getDocument("config")
                .forEach((key, val) -> props.put(key, val.asString().getValue()));
        props.put("connection.uri", uri);
        props.put("database", "lab5_test_" + UUID.randomUUID().toString().replace("-", ""));
        var connector = (MongoSinkConnector) Class.forName(props.get("connector.class")).getConstructor().newInstance();
        var task = (MongoSinkTask) connector.taskClass().getConstructor().newInstance();
        try (var client = MongoClients.create(uri)) {
            task.start(props);
            try {
                scenario.run(task, client.getDatabase(props.get("database")).getCollection(props.get("collection"), BsonDocument.class));
            } finally {
                task.stop();
            }
        }
    }

    private interface Scenario {
        void run(MongoSinkTask task, MongoCollection<BsonDocument> collection);
    }
}
