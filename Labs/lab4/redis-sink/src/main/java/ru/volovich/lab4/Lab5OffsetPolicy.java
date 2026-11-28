package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.policy.ConnectorClientConfigRequest;
import org.apache.kafka.connect.connector.policy.ConnectorClientConfigOverridePolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public final class Lab5OffsetPolicy implements ConnectorClientConfigOverridePolicy {
    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public void close() {}

    @Override
    public List<ConfigValue> validate(ConnectorClientConfigRequest request) {
        boolean consumer = request.clientType() == ConnectorClientConfigRequest.ClientType.CONSUMER;
        String connector = request.connectorClass().getName();
        return request.clientProps().entrySet().stream().map(entry -> {
            var value = new ConfigValue(entry.getKey(), entry.getValue(), List.of(), new ArrayList<>());
            if (!consumer || !isAllowed(request.connectorName(), connector, entry.getKey(), entry.getValue())) {
                value.addErrorMessage("Разрешено только заданное смещение источника для sink лабы 5");
            }
            return value;
        }).collect(Collectors.toList());
    }

    // Другие настройки клиента, в том числе адрес брокера, менять нельзя.
    static boolean isAllowed(String name, String connector, String property, Object value) {
        return "auto.offset.reset".equals(property) && "latest".equals(value)
                && (("lab5-neo4j-cdc-sink".equals(name) && "org.neo4j.connectors.kafka.sink.Neo4jConnector".equals(connector))
                 || ("lab5-mongo-university-hierarchy".equals(name) && "com.mongodb.kafka.connect.MongoSinkConnector".equals(connector)));
    }
}