package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigData;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.FileConfigProvider;

import java.util.Set;

public final class Lab4SecretProvider extends FileConfigProvider {
    private static final String FILE = "/data/lab4/credentials.properties";
    private static final Set<String> KEYS = Set.of("redis", "elasticsearch");

    @Override
    public ConfigData get(String path) {
        return get(path, KEYS);
    }

    @Override
    public ConfigData get(String path, Set<String> keys) {
        // Конфиг коннектора не должен разрешать чтение других файлов воркера.
        if (!FILE.equals(path) || !KEYS.containsAll(keys)) {
            throw new ConfigException("Разрешены только заданные секреты лабы 4");
        }
        return super.get(FILE, keys);
    }
}
