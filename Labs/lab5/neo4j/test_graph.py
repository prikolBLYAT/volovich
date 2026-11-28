import os
import unittest
from uuid import uuid4

from render_sink import PREFIX, config


@unittest.skipUnless(os.getenv("LAB5_GRAPH_TESTS") == "1", "Нужен стенд Neo4j: LAB5_GRAPH_TESTS=1")
class GraphCdcTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from dotenv import load_dotenv
        from neo4j import GraphDatabase

        load_dotenv()
        uri = f"bolt://{os.environ['NEO4J_HOST']}:{os.environ.get('NEO4J_BOLT_PORT', '7687')}"
        user, _, password = os.environ["NEO4J_AUTH"].partition("/")
        cls.driver = GraphDatabase.driver(uri, auth=(user, password),
                                          notifications_disabled_categories=["DEPRECATION"])
        cls.settings = config()

    @classmethod
    def tearDownClass(cls):
        cls.driver.close()

    def setUp(self):
        self.session = self.driver.session(database="neo4j")
        self.addCleanup(self.session.close)
        self.tx = self.session.begin_transaction()
        self.addCleanup(self.tx.rollback)

    def send(self, table, op, row):
        query = self.settings[f"neo4j.cypher.topic.{PREFIX}{table}"]
        event = None if op is None else {
            "op": op,
            "before": {"id": row["id"]} if op == "d" else None,
            "after": None if op == "d" else row,
        }
        # Та же обёртка, которую Neo4j Sink добавляет вокруг обработчика.
        self.tx.run(f"UNWIND $events AS message WITH message.value AS event CALL {{ WITH * {query}\n}} RETURN null",
                    events=[{"value": event}]).consume()

    def value(self, query, **params):
        return self.tx.run(query, **params).single(strict=True).value()

    def test_crud_and_reordered_topics(self):
        ids = [str(uuid4()) for _ in range(7)]
        g, next_g, s, c, lec, sc, spec = ids
        group = dict(id=g, name="CDC-набор", enrollment_year=2026, speciality_id=spec)
        student = dict(id=s, group_id=g, first_name="До", student_card_number="cdc-5")
        course = dict(id=c, speciality_id=spec, name="CDC-курс", semester=1)
        lecture = dict(id=lec, course_id=c, title="CDC-лекция", type="Lecture", technical_requirements=True)
        schedule = dict(id=sc, group_id=g, class_id=lec, schedule_date=20697, period=1, room="До")
        self.tx.run("CREATE (:Course {id: randomUUID(), speciality_id: $id, speciality_name: 'Тест', speciality_code: 'CDC'})",
                    id=spec).consume()

        for table, row in [("schedule", schedule), ("students", student), ("lectures", lecture),
                           ("courses", course), ("groups", group)]:
            self.send(table, "r", row)
            self.send(table, "r", row)
            self.send(table, None, row)
        chain = """
        MATCH (:Student {id:$s})-[:BELONGS_TO]->(:Group {id:$g})-[:HAS_SCHEDULE]->
          (:Schedule {id:$sc})-[:FOR_LECTURE]->(:Lecture {id:$l})-[:OF_COURSE]->(c:Course {id:$c})
        WHERE c.speciality_code = 'CDC'
        RETURN count(*)
        """
        self.assertEqual(self.value(chain, s=s, g=g, sc=sc, l=lec, c=c), 1)
        self.assertEqual(self.value("MATCH (sc:Schedule {id:$id}) RETURN sc.date", id=sc), "2026-09-01")

        updates = [
            ("students", student, "Student", "first_name", "После"),
            ("groups", group, "Group", "name", "После"),
            ("courses", course, "Course", "name", "После"),
            ("lectures", lecture, "Lecture", "title", "После"),
            ("schedule", schedule, "Schedule", "room", "После"),
        ]
        for table, row, label, field, value in updates:
            self.send(table, "u", row | {field: value})
            self.assertEqual(self.value(f"MATCH (n:{label} {{id:$id}}) RETURN n.{field}", id=row["id"]), value)

        self.send("students", "u", student | {"group_id": next_g})
        self.send("schedule", "u", schedule | {"group_id": next_g})
        self.send("groups", "c", group | {"id": next_g})
        self.assertEqual(self.value("MATCH (:Student {id:$id})-[:BELONGS_TO]->(g) RETURN collect(g.id)", id=s), [next_g])
        self.assertEqual(self.value("MATCH (g)-[:HAS_SCHEDULE]->(:Schedule {id:$id}) RETURN collect(g.id)", id=sc), [next_g])

        for table, row in [("groups", group), ("courses", course), ("lectures", lecture),
                           ("schedule", schedule), ("students", student), ("groups", group | {"id": next_g})]:
            self.send(table, "d", row)
            self.send(table, "d", row)
        self.assertEqual(self.value("MATCH (n) WHERE n.id IN $ids RETURN count(n)", ids=ids), 0)


if __name__ == "__main__":
    unittest.main()
