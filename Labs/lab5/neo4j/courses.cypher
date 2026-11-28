OPTIONAL MATCH (deleted:Course {id: event.before.id}) WHERE event.op = 'd'
FOREACH (node IN CASE WHEN deleted IS NULL THEN [] ELSE [deleted] END | DETACH DELETE node)
WITH event.after AS row WHERE event.op IN ['r', 'c', 'u']
// Названия специальностей уже есть в графе, но отсутствуют в событии courses.
CALL {
    WITH row
    OPTIONAL MATCH (known:Course {speciality_id: row.speciality_id})
    WHERE known.speciality_name IS NOT NULL AND known.speciality_code IS NOT NULL
    RETURN known.speciality_name AS speciality_name, known.speciality_code AS speciality_code
    LIMIT 1
}
MERGE (c:Course {id: row.id})
SET c.name = row.name, c.description = row.description, c.semester = row.semester,
    c.department_id = row.department_id, c.speciality_id = row.speciality_id,
    c.duration_hours = row.duration_hours, c.lecture_hours = row.lecture_hours,
    c.practice_hours = row.practice_hours, c.speciality_name = speciality_name,
    c.speciality_code = speciality_code
WITH c
MATCH (l:Lecture {course_id: c.id})
MERGE (l)-[:OF_COURSE]->(c)
