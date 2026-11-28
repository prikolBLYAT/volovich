OPTIONAL MATCH (deleted:Schedule {id: event.before.id}) WHERE event.op = 'd'
FOREACH (node IN CASE WHEN deleted IS NULL THEN [] ELSE [deleted] END | DETACH DELETE node)
WITH event.after AS row WHERE event.op IN ['r', 'c', 'u']
MERGE (sc:Schedule {id: row.id})
// Debezium передаёт DATE как число дней, а отчёты читают строку YYYY-MM-DD.
SET sc.date = toString(date('1970-01-01') + duration({days: row.schedule_date})),
    sc.period = row.period, sc.room = row.room, sc.lecturer = row.lecturer,
    sc.group_id = row.group_id, sc.class_id = row.class_id
WITH sc, row
OPTIONAL MATCH (g:Group)-[old:HAS_SCHEDULE]->(sc) WHERE g.id <> row.group_id
DELETE old
WITH DISTINCT sc, row
OPTIONAL MATCH (sc)-[old:FOR_LECTURE]->(l:Lecture) WHERE l.id <> row.class_id
DELETE old
WITH DISTINCT sc, row
CALL {
    WITH sc, row
    MATCH (g:Group {id: row.group_id})
    MERGE (g)-[:HAS_SCHEDULE]->(sc)
}
WITH sc, row
MATCH (l:Lecture {id: row.class_id})
MERGE (sc)-[:FOR_LECTURE]->(l)
