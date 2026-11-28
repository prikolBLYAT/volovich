package ru.volovich.lab5;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.postgresql.Driver;

import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.kafka.connect.sink.MongoSinkTopicConfig;
import com.mongodb.kafka.connect.sink.cdc.CdcHandler;
import com.mongodb.kafka.connect.sink.converter.SinkDocument;

public final class UniversityHierarchyHandler extends CdcHandler {
    private static final Map<String, String> TABLES = Map.of(
            "postgres.public.universities", "universities",
            "postgres.public.institutes", "institutes",
            "postgres.public.departments", "departments");
    private static final String SQL = "SELECT u.id AS university_id, u.name AS u_name, u.short_name AS u_short_name, u.address, u.website, "
            + "i.id AS institute_id, i.name AS i_name, i.short_name AS i_short_name, i.dean, "
            + "d.id AS department_id, d.name AS d_name, d.short_name AS d_short_name, d.head "
            + "FROM public.universities u "
            + "LEFT JOIN public.institutes i ON i.university_id = u.id "
            + "LEFT JOIN public.departments d ON d.university_id = u.id AND d.institute_id = i.id "
            + "WHERE u.id = ? ORDER BY i.id, d.id";

    private final HierarchyReader reader;

    public UniversityHierarchyHandler(MongoSinkTopicConfig config) {
        this(config, sqlReader(config));
    }

    UniversityHierarchyHandler(MongoSinkTopicConfig config, HierarchyReader reader) {
        super(config);
        this.reader = reader;
    }

    @Override
    public Optional<WriteModel<BsonDocument>> handle(SinkDocument doc) {
        if (doc.getValueDoc().isEmpty()) return Optional.empty();
        var value = doc.getValueDoc().orElseThrow();
        String table = TABLES.get(getConfig().getTopic());
        var source = document(value, "source");
        if (table == null || !table.equals(text(source, "table")) || !"public".equals(text(source, "schema"))) {
            throw new DataException("Таблица CDC не соответствует топику иерархии");
        }
        String op = text(value, "op");
        UUID university;
        switch (op) {
            case "u":
                university = universityId(doc, document(value, "after"), table);
                if (!university.equals(universityId(doc, document(value, "before"), table))) {
                    throw new DataException("Перенос между университетами не поддерживается");
                }
                break;
            case "r":
            case "c":
                university = universityId(doc, document(value, "after"), table);
                break;
            case "d":
                university = universityId(doc, document(value, "before"), table);
                break;
            default:
                throw new DataException("Неподдерживаемая операция CDC");
        }

        var filter = new BsonDocument("university_id", new BsonString(university.toString()));
        try {
            var replacement = reader.read(university);
            // Не задаём _id: MongoDB сохраняет существующий ObjectId.
            return Optional.of(replacement == null ? new DeleteOneModel<>(filter)
                    : new ReplaceOneModel<>(filter, replacement, new ReplaceOptions().upsert(true)));
        } catch (SQLException e) {
            // Не передаём текст и cause драйвера: там могут быть детали подключения.
            throw new ConnectException("Не удалось прочитать иерархию из PostgreSQL (SQLSTATE " + e.getSQLState() + ")");
        }
    }

    private static UUID universityId(SinkDocument doc, BsonDocument row, String table) {
        String id = text(row, "id");
        var key = doc.getKeyDoc().orElseThrow(() -> new DataException("Нет ключа CDC"));
        if (!("Struct{id=" + id + "}").equals(text(key, "id"))) {
            throw new DataException("Идентификаторы строки и ключа CDC не совпадают");
        }
        UUID rowId = uuid(id);
        return table.equals("universities") ? rowId : uuid(text(row, "university_id"));
    }

    private static UUID uuid(String value) {
        try {
            UUID id = UUID.fromString(value);
            if (id.toString().equals(value)) return id;
        } catch (IllegalArgumentException ignored) {
            // Не включаем содержимое сообщения в ошибку.
        }
        throw new DataException("Некорректный UUID строки CDC");
    }

    private static BsonDocument document(BsonDocument doc, String field) {
        var value = doc.get(field);
        if (value == null || !value.isDocument()) throw new DataException("Ожидался документ CDC: " + field);
        return value.asDocument();
    }

    private static String text(BsonDocument doc, String field) {
        var value = doc.get(field);
        if (value == null || !value.isString()) throw new DataException("Ожидалась строка CDC: " + field);
        return value.asString().getValue();
    }

    private static HierarchyReader sqlReader(MongoSinkTopicConfig config) {
        var settings = config.originalsStrings();
        String url = required(settings, "org.pg.url");
        if (!url.startsWith("jdbc:postgresql://")) throw new ConfigException("org.pg.url: требуется JDBC URL PostgreSQL");
        var props = new Properties();
        props.setProperty("user", required(settings, "org.pg.user"));
        props.setProperty("password", required(settings, "org.pg.password"));
        props.setProperty("loginTimeout", "5");
        props.setProperty("socketTimeout", "10");
        var driver = new Driver();
        // shortcut: новое соединение на событие; при росте нагрузки измерить и вынести пул в lifecycle task.
        return id -> {
            try (var connection = driver.connect(url, props); var statement = connection.prepareStatement(SQL)) {
                statement.setObject(1, id);
                try (var rows = statement.executeQuery()) {
                    return assemble(rows);
                }
            }
        };
    }

    private static String required(Map<String, String> settings, String key) {
        String value = settings.get(key);
        if (value == null || value.isBlank() || value.startsWith("${")) {
            throw new ConfigException("Не настроен параметр " + key);
        }
        return value;
    }

    private static BsonDocument assemble(ResultSet rows) throws SQLException {
        if (!rows.next()) return null;
        var institutes = new BsonArray();
        var university = new BsonDocument("university_id", sqlText(rows, "university_id"))
                .append("name", sqlText(rows, "u_name")).append("short_name", sqlText(rows, "u_short_name"))
                .append("address", sqlText(rows, "address")).append("website", sqlText(rows, "website"))
                .append("institutes", institutes);
        String previousInstitute = null;
        BsonArray departments = null;
        do {
            String instituteId = rows.getString("institute_id");
            if (instituteId == null) break;
            if (!instituteId.equals(previousInstitute)) {
                previousInstitute = instituteId;
                departments = new BsonArray();
                institutes.add(new BsonDocument("institute_id", new BsonString(instituteId))
                        .append("name", sqlText(rows, "i_name")).append("short_name", sqlText(rows, "i_short_name"))
                        .append("dean", sqlText(rows, "dean")).append("departments", departments));
            }
            String departmentId = rows.getString("department_id");
            if (departmentId != null) {
                departments.add(new BsonDocument("department_id", new BsonString(departmentId))
                        .append("name", sqlText(rows, "d_name")).append("short_name", sqlText(rows, "d_short_name"))
                        .append("head", sqlText(rows, "head")));
            }
        } while (rows.next());
        return university;
    }

    private static BsonValue sqlText(ResultSet rows, String field) throws SQLException {
        String value = rows.getString(field);
        return value == null ? BsonNull.VALUE : new BsonString(value);
    }

    @FunctionalInterface
    interface HierarchyReader {
        BsonDocument read(UUID id) throws SQLException;
    }
}
