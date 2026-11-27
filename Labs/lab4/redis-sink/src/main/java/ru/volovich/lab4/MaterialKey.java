package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.transforms.Transformation;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class MaterialKey<R extends ConnectRecord<R>> implements Transformation<R> {
    private static final Pattern KEY = Pattern.compile(
            "Struct\\{id=([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})}");

    @Override
    public R apply(R record) {
        if (!"postgres.public.course_materials".equals(record.topic())) {
            return record;
        }
        // В существующем индексе _id — UUID, а StringConverter отдаёт Struct{id=UUID}.
        Matcher key = KEY.matcher(String.valueOf(record.key()));
        if (!key.matches()) {
            throw new DataException("Неожиданный ключ в топике course_materials");
        }
        return record.newRecord(record.topic(), record.kafkaPartition(), Schema.STRING_SCHEMA, key.group(1),
                record.valueSchema(), record.value(), record.timestamp());
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void configure(Map<String, ?> properties) {
    }

    @Override
    public void close() {
    }
}
