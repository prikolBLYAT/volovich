package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigData;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.FileConfigProvider;

import java.util.Map;
import java.util.Set;

public final class Lab4SecretProvider extends FileConfigProvider {
    private static final Map<String, Set<String>> ALLOWED = Map.of(
            "/data/lab4/credentials.properties", Set.of("redis", "elasticsearch"),
            "/data/lab5/credentials.properties", Set.of("neo4j_user", "neo4j_password", "mongodb_uri",
                    "org_mongodb_uri", "org_pg_url", "org_pg_user", "org_pg_password")
    );

    @Override
    public ConfigData get(String path) {
        return super.get(path, allowedKeys(path));
    }

    @Override
    public ConfigData get(String path, Set<String> keys) {
        // Конфиг коннектора не должен разрешать чтение других файлов воркера.
        if (!allowedKeys(path).containsAll(keys)) {
            throw new ConfigException("Ключ не входит в список секретов для этого файла");
        }
        return super.get(path, keys);
    }

    private Set<String> allowedKeys(String path) {
        Set<String> keys = path == null ? null : ALLOWED.get(path);
        if (keys == null) {
            throw new ConfigException("Разрешены только файлы секретов для лаб 4 и 5");
        }
        return keys;
    }
}
