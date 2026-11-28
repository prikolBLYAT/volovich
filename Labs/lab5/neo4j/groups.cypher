OPTIONAL MATCH (deleted:Group {id: event.before.id}) WHERE event.op = 'd'
FOREACH (node IN CASE WHEN deleted IS NULL THEN [] ELSE [deleted] END | DETACH DELETE node)
WITH event.after AS row WHERE event.op IN ['r', 'c', 'u']
MERGE (g:Group {id: row.id})
SET g.name = row.name, g.enrollment_year = row.enrollment_year,
    g.department_id = row.department_id, g.speciality_id = row.speciality_id,
    g.curator = row.curator
WITH g
// Если дочерние записи пришли первыми, их узлы уже хранят внешний ключ.
CALL {
    WITH g
    MATCH (s:Student {group_id: g.id})
    MERGE (s)-[:BELONGS_TO]->(g)
}
WITH g
MATCH (sc:Schedule {group_id: g.id})
MERGE (g)-[:HAS_SCHEDULE]->(sc)
