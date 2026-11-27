package ru.volovich.lab4;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public final class RedisSinkConnector extends SinkConnector {
    static final String VERSION = "1.0.0";
    static final ConfigDef CONFIG = new ConfigDef()
            .define("redis.host", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Хост Redis")
            .define("redis.port", ConfigDef.Type.INT, 6379, ConfigDef.Range.between(1, 65535),
                    ConfigDef.Importance.MEDIUM, "Порт Redis")
            .define("redis.password", ConfigDef.Type.PASSWORD, null, ConfigDef.Importance.HIGH, "Пароль Redis");

    private Map<String, String> properties;

    @Override
    public void start(Map<String, String> properties) {
        this.properties = Map.copyOf(properties);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return RedisSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return Collections.nCopies(maxTasks, properties);
    }

    @Override
    public ConfigDef config() {
        return CONFIG;
    }

    @Override
    public void stop() {
    }

    @Override
    public String version() {
        return VERSION;
    }
}
