package ru.volovich.lab5;

import static org.junit.jupiter.api.Assertions.*;
import static ru.volovich.lab5.UniversityHierarchyHandlerTest.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import org.bson.BsonDocument;
import org.bson.BsonObjectId;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.Driver;

import com.mongodb.client.MongoClients;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.kafka.connect.MongoSinkConnector;
import com.mongodb.kafka.connect.sink.MongoSinkTask;

@EnabledIfSystemProperty(named = "lab5.mongo.port", matches = "[0-9]+")
@EnabledIfSystemProperty(named = "lab5.org.pg.port", matches = "[0-9]+")
class UniversityHierarchySinkTest {
    @Test void projectsCommittedChangesThroughOfficialTaskAndPreservesObjectId() throws Exception {
        // Только одноразовые локальные серверы с синтетическими данными и паролями.
        String pg = "jdbc:postgresql://127.0.0.1:" + System.getProperty("lab5.org.pg.port") + "/lab5_org_test";
        String mongo = "mongodb://127.0.0.1:" + System.getProperty("lab5.mongo.port") + "/?serverSelectionTimeoutMS=5000";
        Class.forName(Driver.class.getName());
        try (var sql = DriverManager.getConnection(pg, "lab5fixture", "fixture-local"); var db = sql.createStatement();
             var client = MongoClients.create(mongo)) {
            db.execute("CREATE ROLE lab5_org_reader LOGIN PASSWORD 'reader-local'");
            db.execute("CREATE TABLE public.universities(id uuid PRIMARY KEY, name text, short_name text, address text, website text)");
            db.execute("CREATE TABLE public.institutes(id uuid PRIMARY KEY, university_id uuid NOT NULL REFERENCES public.universities ON DELETE CASCADE, name text, short_name text, dean text)");
            db.execute("CREATE TABLE public.departments(id uuid PRIMARY KEY, university_id uuid NOT NULL REFERENCES public.universities ON DELETE CASCADE, institute_id uuid NOT NULL REFERENCES public.institutes ON DELETE CASCADE, name text, short_name text, head text)");
            db.execute("GRANT SELECT ON public.universities, public.institutes, public.departments TO lab5_org_reader");
            db.execute("INSERT INTO public.universities VALUES ('" + U + "','University','U','Address','Website')");
            db.execute("INSERT INTO public.institutes VALUES ('" + I2 + "','" + U + "','Second','I2',NULL), ('"
                    + I + "','" + U + "','First','I1','Dean')");
            db.execute("INSERT INTO public.departments VALUES ('" + D + "','" + U + "','" + I + "','Department','D','Head')");

            var props = new HashMap<String, String>();
            BsonDocument.parse(Files.readString(Path.of("mongo-university-sink.json"))).getDocument("config")
                    .forEach((key, val) -> props.put(key, val.asString().getValue()));
            assertEquals("db", props.put("database", "lab5_test_" + UUID.randomUUID().toString().replace("-", "")));
            assertEquals("university_hierarchy", props.get("collection"));
            props.put("connection.uri", mongo);
            props.put("org.pg.url", pg);
            props.put("org.pg.user", "lab5_org_reader");
            props.put("org.pg.password", "reader-local");
            var connector = (MongoSinkConnector) Class.forName(props.get("connector.class")).getConstructor().newInstance();
            connector.start(props);
            var task = (MongoSinkTask) connector.taskClass().getConstructor().newInstance();
            var collection = client.getDatabase(props.get("database")).getCollection(props.get("collection"), BsonDocument.class);
            collection.createIndex(BsonDocument.parse("{university_id:1}"), new IndexOptions().unique(true));
            var objectId = new BsonObjectId(new ObjectId());
            collection.insertOne(FILTER.clone().append("_id", objectId));
            var expected = BsonDocument.parse("{university_id:'" + U + "',name:'University',short_name:'U',address:'Address',website:'Website',institutes:["
                    + "{institute_id:'" + I + "',name:'First',short_name:'I1',dean:'Dean',departments:["
                    + "{department_id:'" + D + "',name:'Department',short_name:'D',head:'Head'}]},"
                    + "{institute_id:'" + I2 + "',name:'Second',short_name:'I2',dean:null,departments:[]}]}")
                    .append("_id", objectId);

            task.start(connector.taskConfigs(1).get(0));
            try {
                var child = event("departments", "c", D);
                task.put(List.of(child));
                assertEquals(expected, collection.find(FILTER).first());
                task.put(List.of(child, event("universities", "r", U)));
                assertEquals(1, collection.countDocuments());

                db.execute("UPDATE public.departments SET institute_id='" + I2 + "' WHERE id='" + D + "'");
                task.put(List.of(event("departments", "u", D), child));
                var institutes = expected.getArray("institutes");
                var moved = institutes.get(0).asDocument().getArray("departments").remove(0);
                institutes.get(1).asDocument().getArray("departments").add(moved);
                assertEquals(expected, collection.find(FILTER).first());

                db.execute("DELETE FROM public.departments WHERE id='" + D + "'");
                task.put(List.of(event("departments", "d", D), event("departments", null, D), child));
                institutes.get(1).asDocument().getArray("departments").clear();
                assertEquals(expected, collection.find(FILTER).first());
                db.execute("DELETE FROM public.institutes WHERE university_id='" + U + "'");
                task.put(List.of(event("institutes", "d", I)));
                institutes.clear();
                assertEquals(expected, collection.find(FILTER).first());

                db.execute("DELETE FROM public.universities WHERE id='" + U + "'");
                task.put(List.of(event("universities", "d", U), child));
                assertNull(collection.find(FILTER).first());

                db.execute("INSERT INTO public.universities VALUES ('" + U + "','University','U','Address','Website')");
                task.put(List.of(event("universities", "c", U), event("universities", "d", U)));
                var inserted = collection.find(FILTER).first();
                assertNotEquals(objectId, inserted.getObjectId("_id"));
                assertEquals(expected, inserted.append("_id", objectId));
                assertEquals(1, collection.countDocuments());
            } finally {
                task.stop();
                connector.stop();
            }
        }
    }
}
