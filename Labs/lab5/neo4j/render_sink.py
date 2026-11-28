import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
TABLES = ("groups", "students", "courses", "lectures", "schedule")
PREFIX = "postgres.public."


def config():
    settings = {
        "connector.class": "org.neo4j.connectors.kafka.sink.Neo4jConnector",
        "tasks.max": "1",
        "topics": ",".join(PREFIX + table for table in TABLES),
        "consumer.override.auto.offset.reset": "latest",
        "errors.tolerance": "none",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "value.converter.schema.registry.url": "http://schema-registry:8081",
        "neo4j.uri": "bolt://neo4j:7687",
        "neo4j.database": "neo4j",
        "neo4j.authentication.type": "BASIC",
        "neo4j.authentication.basic.username": "${file:/data/lab5/credentials.properties:neo4j_user}",
        "neo4j.authentication.basic.password": "${file:/data/lab5/credentials.properties:neo4j_password}",
        "neo4j.batch-size": "1",
    }
    for table in TABLES:
        settings[f"neo4j.cypher.topic.{PREFIX}{table}"] = (HERE / f"{table}.cypher").read_text(encoding="utf-8").strip()
    return settings


if __name__ == "__main__":
    print(json.dumps(config(), ensure_ascii=True, indent=2))
