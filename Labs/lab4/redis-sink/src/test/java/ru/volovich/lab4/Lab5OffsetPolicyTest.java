package ru.volovich.lab4;

import org.apache.kafka.connect.connector.policy.ConnectorClientConfigOverridePolicy;
import org.junit.jupiter.api.Test;

import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Lab5OffsetPolicyTest {
    @Test
    void allowsOnlyIntendedConsumerOffsets() {
        String neo4j = "org.neo4j.connectors.kafka.sink.Neo4jConnector";
        String mongo = "com.mongodb.kafka.connect.MongoSinkConnector";
        String graph = "lab5-neo4j-cdc-sink";
        String org = "lab5-mongo-university-hierarchy";
        assertTrue(Lab5OffsetPolicy.isAllowed(graph, neo4j, "auto.offset.reset", "latest"));
        assertTrue(Lab5OffsetPolicy.isAllowed(org, mongo, "auto.offset.reset", "latest"));
        assertFalse(Lab5OffsetPolicy.isAllowed(graph, neo4j, "auto.offset.reset", "earliest"));
        assertFalse(Lab5OffsetPolicy.isAllowed(org, mongo, "bootstrap.servers", "broker:29092"));
        assertFalse(Lab5OffsetPolicy.isAllowed("lab5-mongo-postgres-smoke", mongo, "auto.offset.reset", "latest"));
        assertFalse(Lab5OffsetPolicy.isAllowed(org, neo4j, "auto.offset.reset", "latest"));
    }

    @Test
    void kafkaConnectCanDiscoverPolicy() {
        assertTrue(ServiceLoader.load(ConnectorClientConfigOverridePolicy.class).stream()
                .anyMatch(provider -> provider.type() == Lab5OffsetPolicy.class));
    }
}