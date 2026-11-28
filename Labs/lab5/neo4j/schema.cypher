// id — ключ в PostgreSQL. Индексы внешних ключей нужны, если дочерний узел пришёл раньше.
// Если уже есть lab3_group_id, оставляем его и не создаём второй индекс.
CREATE INDEX lab5_group_id IF NOT EXISTS FOR (n:Group) ON (n.id);
CREATE CONSTRAINT lab5_student_uuid IF NOT EXISTS FOR (n:Student) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT lab5_course_uuid IF NOT EXISTS FOR (n:Course) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT lab5_lecture_uuid IF NOT EXISTS FOR (n:Lecture) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT lab5_schedule_uuid IF NOT EXISTS FOR (n:Schedule) REQUIRE n.id IS UNIQUE;
CREATE INDEX lab5_student_group IF NOT EXISTS FOR (n:Student) ON (n.group_id);
CREATE INDEX lab5_course_speciality IF NOT EXISTS FOR (n:Course) ON (n.speciality_id);
CREATE INDEX lab5_lecture_course IF NOT EXISTS FOR (n:Lecture) ON (n.course_id);
CREATE INDEX lab5_schedule_group IF NOT EXISTS FOR (n:Schedule) ON (n.group_id);
CREATE INDEX lab5_schedule_lecture IF NOT EXISTS FOR (n:Schedule) ON (n.class_id);
