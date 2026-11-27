package ru.volovich.lab4;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MaterialKeyTest {
    @Test
    void usesExistingElasticsearchIdForWritesAndDeletesOnlyInMaterials() {
        String id = "00000000-0000-0000-0000-000000000001";
        MaterialKey<SinkRecord> transform = new MaterialKey<>();
        String materials = "postgres.public.course_materials";
        assertEquals(id, transform.apply(record(materials, "Struct{id=" + id + "}", "row")).key());
        assertEquals(id, transform.apply(record(materials, "Struct{id=" + id + "}", null)).key());
        assertThrows(DataException.class, () -> transform.apply(record(materials, "garbage", null)));
        SinkRecord other = record("postgres.public.attendance", "Struct{id=" + id + ",date=1}", "row");
        assertSame(other, transform.apply(other));
    }

    private static SinkRecord record(String topic, String key, String value) {
        return new SinkRecord(topic, 0, Schema.STRING_SCHEMA, key, Schema.OPTIONAL_STRING_SCHEMA, value, 0);
    }
}
