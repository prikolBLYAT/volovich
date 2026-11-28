package ru.volovich.lab5;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;

import com.mongodb.kafka.connect.MongoSinkConnector;
import com.mongodb.kafka.connect.sink.MongoSinkTask;

public final class GroupsMongoSinkConnector extends MongoSinkConnector {
    @Override
    public Class<? extends Task> taskClass() {
        return HierarchyTask.class;
    }

    public static final class HierarchyTask extends MongoSinkTask {
        @Override
        public void start(Map<String, String> props) {
            if (!"true".equals(props.get("bulk.write.ordered")) || !"none".equals(props.get("errors.tolerance"))
                    || props.keySet().stream().anyMatch(p -> p.startsWith("topic.override.") || p.equals("mongo.errors.tolerance"))) {
                throw new ConfigException("Для иерархии нужен упорядоченный bulk без пропуска ошибок и переопределений топиков");
            }
            super.start(props);
        }

        @Override
        public void put(Collection<SinkRecord> records) {
            super.put(expand(records));
        }

        static List<SinkRecord> expand(Collection<SinkRecord> records) {
            List<SinkRecord> result = new ArrayList<>(records.size());
            for (SinkRecord record : records) {
                result.add(record);
                if (GroupsCdcHandler.STUDENTS.equals(record.topic()) && record.value() instanceof Struct
                        && "u".equals(((Struct) record.value()).getString("op"))) {
                    if (!(record.key() instanceof Struct)) throw new DataException("Ожидался ключ CDC после HoistField");
                    // Один вызов CdcHandler выдаёт одну запись; очистка должна идти после upsert назначения.
                    result.add(record.newRecord(record.topic(), record.kafkaPartition(), null,
                            Map.of("id", ((Struct) record.key()).getString("id"), GroupsCdcHandler.CLEANUP, true),
                            record.valueSchema(), record.value(), record.timestamp()));
                }
            }
            return result;
        }
    }
}
