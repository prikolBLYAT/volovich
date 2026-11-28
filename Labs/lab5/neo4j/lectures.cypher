OPTIONAL MATCH (deleted:Lecture {id: event.before.id}) WHERE event.op = 'd'
FOREACH (node IN CASE WHEN deleted IS NULL THEN [] ELSE [deleted] END | DETACH DELETE node)
WITH event.after AS row WHERE event.op IN ['r', 'c', 'u']
MERGE (l:Lecture {id: row.id})
SET l.title = row.title, l.annotation = row.annotation, l.type = row.type,
    l.technical_requirements = row.technical_requirements, l.course_id = row.course_id
WITH l, row
OPTIONAL MATCH (l)-[old:OF_COURSE]->(c:Course) WHERE c.id <> row.course_id
DELETE old
WITH DISTINCT l, row
CALL {
    WITH l, row
    MATCH (c:Course {id: row.course_id})
    MERGE (l)-[:OF_COURSE]->(c)
}
WITH l
MATCH (sc:Schedule {class_id: l.id})
MERGE (sc)-[:FOR_LECTURE]->(l)
