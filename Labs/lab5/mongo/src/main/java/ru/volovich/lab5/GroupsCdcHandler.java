package ru.volovich.lab5;

import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import org.apache.kafka.connect.errors.DataException;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;

import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateManyModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.kafka.connect.sink.MongoSinkTopicConfig;
import com.mongodb.kafka.connect.sink.cdc.CdcHandler;
import com.mongodb.kafka.connect.sink.converter.SinkDocument;

public final class GroupsCdcHandler extends CdcHandler {
    static final String GROUPS = "postgres.public.groups";
    static final String STUDENTS = "postgres.public.students";
    static final String CLEANUP = "lab5Cleanup";
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final Pattern KEY = Pattern.compile("Struct\\{id=(" + UUID.pattern() + ")}");
    private static final List<String> GROUP_FIELDS = List.of("name", "enrollment_year", "curator", "speciality_id", "department_id");
    private static final List<String> STUDENT_FIELDS = List.of("id", "group_id", "first_name", "second_name", "email", "phone", "student_card_number", "status");

    public GroupsCdcHandler(MongoSinkTopicConfig config) {
        super(config);
    }

    @Override
    public Optional<WriteModel<BsonDocument>> handle(SinkDocument doc) {
        if (doc.getValueDoc().isEmpty()) return Optional.empty();
        BsonDocument value = doc.getValueDoc().orElseThrow();
        String op = text(value, "op");
        boolean delete = op.equals("d");
        if (!delete && !List.of("c", "r", "u").contains(op)) throw new DataException("Неподдерживаемая операция CDC");

        BsonDocument key = doc.getKeyDoc().orElseThrow(() -> new DataException("Нет ключа CDC"));
        var match = KEY.matcher(text(key, "id"));
        if (!match.matches()) throw new DataException("Некорректный UUID в ключе CDC");
        BsonString id = new BsonString(match.group(1));
        BsonDocument row = row(value, delete ? "before" : "after", delete);
        if ((!delete || row.containsKey("id")) && !id.equals(row.get("id"))) {
            throw new DataException("Идентификаторы строки и ключа CDC не совпадают");
        }

        switch (getConfig().getTopic()) {
            case GROUPS:
                return Optional.of(group(id, row, delete));
            case STUDENTS:
                String path = "students." + id.getValue();
                if (delete) return Optional.of(removeStudent(path, null));
                BsonString group = new BsonString(text(row, "group_id"));
                if (!UUID.matcher(group.getValue()).matches()) throw new DataException("Некорректный group_id");
                if (BsonBoolean.TRUE.equals(key.get(CLEANUP))) return Optional.of(removeStudent(path, group));
                // Запоздавшее событие студента не восстанавливает уже удалённую группу.
                BsonDocument literal = new BsonDocument("$literal", new BsonDocument(id.getValue(), select(row, STUDENT_FIELDS)));
                BsonDocument merge = new BsonDocument("$mergeObjects", new BsonArray(List.of(new BsonString("$students"), literal)));
                BsonArray condition = new BsonArray(List.of(new BsonString("$deleted"), new BsonString("$$REMOVE"), merge));
                BsonDocument set = new BsonDocument("students", new BsonDocument("$cond", condition));
                return Optional.of(new UpdateOneModel<>(new BsonDocument("_id", group),
                        List.of(new BsonDocument("$set", set)), new UpdateOptions().upsert(true)));
            default:
                throw new DataException("Неподдерживаемый топик CDC");
        }
    }

    private static WriteModel<BsonDocument> group(BsonString id, BsonDocument row, boolean delete) {
        BsonDocument filter = new BsonDocument("_id", id);
        if (delete) {
            return new ReplaceOneModel<>(filter, new BsonDocument("_id", id).append("deleted", BsonBoolean.TRUE),
                    new ReplaceOptions().upsert(true));
        }
        BsonDocument update = new BsonDocument("$set", select(row, GROUP_FIELDS))
                .append("$setOnInsert", new BsonDocument("students", new BsonDocument()))
                .append("$unset", new BsonDocument("deleted", new BsonString("")));
        return new UpdateOneModel<>(filter, update, new UpdateOptions().upsert(true));
    }

    private static UpdateManyModel<BsonDocument> removeStudent(String path, BsonString keepGroup) {
        // shortcut: поиск по группам без индекса; при росте коллекции проверить wildcard-индекс для students.
        BsonDocument filter = new BsonDocument(path, new BsonDocument("$exists", BsonBoolean.TRUE));
        if (keepGroup != null) filter.append("_id", new BsonDocument("$ne", keepGroup));
        return new UpdateManyModel<>(filter, new BsonDocument("$unset", new BsonDocument(path, new BsonString(""))));
    }

    private static BsonDocument select(BsonDocument row, List<String> fields) {
        BsonDocument result = new BsonDocument();
        for (String field : fields) if (row.containsKey(field)) result.put(field, row.get(field));
        return result;
    }

    private static BsonDocument row(BsonDocument value, String field, boolean nullable) {
        BsonValue row = value.get(field);
        if (row != null && row.isDocument()) return row.asDocument();
        if (nullable && (row == null || row.isNull())) return new BsonDocument();
        throw new DataException("Ожидался документ CDC: " + field);
    }

    private static String text(BsonDocument doc, String field) {
        BsonValue value = doc.get(field);
        if (value == null || !value.isString()) throw new DataException("Ожидалась строка CDC: " + field);
        return value.asString().getValue();
    }
}
