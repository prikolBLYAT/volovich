package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.ConfigProvider;
import org.junit.jupiter.api.Test;

import java.util.ServiceLoader;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Lab4SecretProviderTest {
    @Test
    void kafkaConnectCanDiscoverProvider() {
        assertTrue(ServiceLoader.load(ConfigProvider.class).stream()
                .anyMatch(provider -> provider.type() == Lab4SecretProvider.class));
    }

    @Test
    void rejectsOtherFilesAndUnknownKeysBeforeReading() {
        Lab4SecretProvider provider = new Lab4SecretProvider();
        String intended = "/data/lab4/credentials.properties";
        assertThrows(ConfigException.class, () -> provider.get("/data/other.properties"));
        assertThrows(ConfigException.class, () -> provider.get("/data/lab4/../other.properties", Set.of("redis")));
        assertThrows(ConfigException.class, () -> provider.get(intended, Set.of("redis", "unrelated")));
    }
}
