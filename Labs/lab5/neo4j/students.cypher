OPTIONAL MATCH (deleted:Student {id: event.before.id}) WHERE event.op = 'd'
FOREACH (node IN CASE WHEN deleted IS NULL THEN [] ELSE [deleted] END | DETACH DELETE node)
WITH event.after AS row WHERE event.op IN ['r', 'c', 'u']
MERGE (s:Student {id: row.id})
SET s.first_name = row.first_name, s.second_name = row.second_name,
    s.card = row.student_card_number, s.status = row.status, s.group_id = row.group_id
WITH s, row
// Для перевода достаточно нового group_id: старую группу находим в графе.
OPTIONAL MATCH (s)-[old:BELONGS_TO]->(g:Group) WHERE g.id <> row.group_id
DELETE old
WITH DISTINCT s, row
MATCH (g:Group {id: row.group_id})
MERGE (s)-[:BELONGS_TO]->(g)
