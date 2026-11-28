"""Сквозная проверка sink лабы №5 на docker-vl: python3 Labs/lab5/smoke.py."""

import argparse
import subprocess
import sys
import time
from uuid import uuid4


class SmokeError(Exception):
    pass


def docker(container, *args, stdin=""):
    try:
        result = subprocess.run(
            ["docker", "exec", "-i", container, *args], input=stdin,
            capture_output=True, encoding="utf-8", errors="replace", timeout=20,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SmokeError(f"{container}: Docker CLI {type(exc).__name__}") from None
    if result.returncode:
        # Сообщения CLI могут содержать параметры подключения и данные.
        raise SmokeError(f"{container}: CLI exited {result.returncode} (diagnostics withheld)")
    return result.stdout.strip()


def pg(sql):
    return docker("postgres", "sh", "-eu", "-c", '''
        export PGUSER="${POSTGRES_USER:?}" PGDATABASE=postgres
        export PGPASSWORD="${POSTGRES_PASSWORD:?}" PGCONNECT_TIMEOUT=5
        export PGOPTIONS='-c lock_timeout=2s -c transaction_timeout=10s'
        exec psql -h 127.0.0.1 -p 5432 -XqAtw -v ON_ERROR_STOP=1 -1 -f -
    ''', stdin=sql + "\n")


def neo(query):
    output = docker("neo4j", "sh", "-eu", "-c", '''
        export NEO4J_USERNAME="${NEO4J_AUTH%%/*}" NEO4J_PASSWORD="${NEO4J_AUTH#*/}"
        test -n "$NEO4J_USERNAME" && test -n "$NEO4J_PASSWORD" && test "$NEO4J_AUTH" != "$NEO4J_PASSWORD" || exit 2
        exec cypher-shell -a bolt://127.0.0.1:7687 -d neo4j --format plain --non-interactive
    ''', stdin=query + ";\n")
    lines = output.lower().splitlines()
    if lines not in (["ok", "true"], ["ok", "false"]):
        raise SmokeError("neo4j: unexpected check output")
    return lines[-1] == "true"


def mongo(script):
    output = docker("mongodb", "mongosh", "--nodb", "--quiet", "--norc", "--eval", '''
        const user = process.env.MONGO_INITDB_ROOT_USERNAME;
        const password = process.env.MONGO_INITDB_ROOT_PASSWORD;
        if (!user || !password) quit(2);
        const auth = encodeURIComponent(user) + ':' + encodeURIComponent(password);
        const db5 = connect('mongodb://' + auth + '@127.0.0.1:27017/db?authSource=admin&serverSelectionTimeoutMS=5000');
        const stock = db5.getCollection('lab5_groups_smoke');
        const hierarchy = db5.getCollection('lab5_groups_hierarchy');
    ''' + script + '\nprint("LAB5 " + Number(stockOK) + Number(hierarchyOK));')
    results = [line for line in output.splitlines() if line.startswith("LAB5 ")]
    if results not in (["LAB5 00"], ["LAB5 01"], ["LAB5 10"], ["LAB5 11"]):
        raise SmokeError("mongodb: unexpected check output")
    return tuple(bit == "1" for bit in results[0][-2:])


def verify(phase, cypher, js, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        states = zip(("Neo4j", "Mongo stock", "Mongo hierarchy"), (neo(cypher), *mongo(js)))
        pending = [name for name, passed in states if not passed]
        if not pending:
            print(f"{phase}: Neo4j OK; Mongo stock OK; Mongo hierarchy OK", flush=True)
            return
        if time.monotonic() >= deadline:
            raise SmokeError(f"{phase}: did not converge: {', '.join(pending)}")
        time.sleep(2)


def smoke():
    a, b, s, c, l, sc = (str(uuid4()) for _ in range(6))
    tag = f"lab5-{a}"
    before, after, other = f"{tag}-c", f"{tag}-u", f"{tag}-b"
    date = "2026-09-01"
    print(f"fixtures: groups={a},{b} student={s} course={c} lecture={l} schedule={sc}", flush=True)

    rows = (("schedule", "Schedule", sc, "lecturer"), ("lectures", "Lecture", l, "annotation"),
            ("courses", "Course", c, "description"), ("students", "Student", s, "student_card_number"),
            ("groups", "Group", a, "curator"), ("groups", "Group", b, "curator"))
    # В запросы подставляем только сгенерированные UUID и фиксированные имена.
    pg_absent = "SELECT NOT (" + " OR ".join(
        f"EXISTS (SELECT 1 FROM public.{table} WHERE id='{key}')" for table, _, key, _ in rows
    ) + ");"
    neo_absent = "RETURN " + " AND ".join(
        f"NOT EXISTS {{ MATCH (:{label} {{id:'{key}'}}) }}" for _, label, key, _ in rows
    ) + " AS ok"
    cleanup = "\n".join(
        f"DELETE FROM public.{table} WHERE id='{key}' AND {marker}='{tag}';"
        for table, _, key, marker in rows
    )
    stock_ids = '[{id:"Struct{id=' + a + '}"}, {id:"Struct{id=' + b + '}"}]'
    mongo_groups = f'''
        const keys = {stock_ids};
        const ids = ['{a}', '{b}'];
    '''
    mongo_absent = mongo_groups + '''
        const stockOK = stock.countDocuments({_id: {$in: keys}}) === 0;
        const hierarchyOK = hierarchy.countDocuments({_id: {$in: ids}}) === 0;
    '''

    def live(phase, name, group, student=True):
        pupil = f"(s:Student {{id:'{s}', first_name:'{name}', group_id:'{group}'}})-[:BELONGS_TO]->" if student else ""
        membership = "COUNT { (s)-[:BELONGS_TO]->() } = 1" if student else f"NOT EXISTS {{ MATCH (:Student {{id:'{s}'}}) }}"
        verify(phase, f"""
            MATCH (:Group {{id:'{a}', name:'{name}'}}), (:Group {{id:'{b}', name:'{other}'}})
            MATCH {pupil}(:Group {{id:'{group}'}})-[:HAS_SCHEDULE]->
                (sc:Schedule {{id:'{sc}', room:'{name}', date:'{date}', group_id:'{group}', class_id:'{l}'}})
                -[:FOR_LECTURE]->(l:Lecture {{id:'{l}', title:'{name}', course_id:'{c}'}})
                -[:OF_COURSE]->(:Course {{id:'{c}', name:'{name}'}})
            WHERE {membership} AND COUNT {{ ()-[:HAS_SCHEDULE]->(sc) }} = 1
                AND COUNT {{ (sc)-[:FOR_LECTURE]->() }} = 1 AND COUNT {{ (l)-[:OF_COURSE]->() }} = 1
            RETURN count(*) = 1 AS ok
        """, mongo_groups + f'''
            const names = ['{name}', '{other}'];
            const path = 'students.{s}';
            const wanted = {f"'{group}'" if student else 'null'};
            const stockOK = stock.countDocuments({{$or: keys.map((_id, i) => ({{_id, name: names[i]}}))}}) === 2;
            const filters = ids.map((_id, i) => ({{_id, name: names[i], deleted: {{$ne: true}},
                ...(_id === wanted ? {{[path + '.id']: '{s}', [path + '.group_id']: _id,
                    [path + '.first_name']: '{name}'}} : {{[path]: {{$exists: false}}}})
            }}));
            const hierarchyOK = hierarchy.countDocuments({{$or: filters}}) === 2;
        ''')

    if pg(pg_absent) != "t":
        raise SmokeError("PostgreSQL preflight: fixture IDs are not free")
    verify("preflight", neo_absent, mongo_absent, timeout=0)
    try:
        pg(fr"""
            SELECT d.speciality_id, d.department_id
            FROM public.department_specialties d JOIN public.specialities s ON s.id=d.speciality_id
            ORDER BY d.id LIMIT 1 \gset
            INSERT INTO public.groups (id, speciality_id, department_id, name, enrollment_year, curator)
                VALUES ('{a}', :'speciality_id', :'department_id', '{before}', 2026, '{tag}'),
                       ('{b}', :'speciality_id', :'department_id', '{other}', 2026, '{tag}');
            INSERT INTO public.students (id, group_id, first_name, second_name, student_card_number)
                VALUES ('{s}', '{a}', '{before}', 'Smoke', '{tag}');
            INSERT INTO public.courses (id, speciality_id, department_id, name, description, semester)
                VALUES ('{c}', :'speciality_id', :'department_id', '{before}', '{tag}', 1);
            INSERT INTO public.lectures (id, course_id, title, annotation, type)
                VALUES ('{l}', '{c}', '{before}', '{tag}', 'Lecture');
            INSERT INTO public.schedule (id, class_id, group_id, schedule_date, period, room, lecturer)
                VALUES ('{sc}', '{l}', '{a}', '{date}', 1, '{before}', '{tag}');
        """)
        live("INSERT", before, a)
        pg(f"""
            UPDATE public.groups SET name='{after}' WHERE id='{a}' AND curator='{tag}';
            UPDATE public.students SET first_name='{after}' WHERE id='{s}' AND student_card_number='{tag}';
            UPDATE public.courses SET name='{after}' WHERE id='{c}' AND description='{tag}';
            UPDATE public.lectures SET title='{after}' WHERE id='{l}' AND annotation='{tag}';
            UPDATE public.schedule SET room='{after}' WHERE id='{sc}' AND lecturer='{tag}';
        """)
        live("UPDATE", after, a)
        pg(f"""
            UPDATE public.students SET group_id='{b}' WHERE id='{s}' AND student_card_number='{tag}';
            UPDATE public.schedule SET group_id='{b}' WHERE id='{sc}' AND lecturer='{tag}';
        """)
        live("TRANSFER", after, b)
        pg(f"DELETE FROM public.students WHERE id='{s}' AND student_card_number='{tag}';")
        live("DELETE student", after, b, student=False)
    finally:
        try:
            if pg(cleanup + "\n" + pg_absent) != "t":
                raise SmokeError("fixture IDs remain in PostgreSQL")
            print("cleanup: PostgreSQL fixture rows absent", flush=True)
        except SmokeError as exc:
            print(f"cleanup failed: {exc}; check the printed fixture IDs", file=sys.stderr, flush=True)
            raise

    # Маркеры удаления не дают запоздавшему событию студента восстановить группу.
    verify("DELETE remaining", neo_absent, mongo_groups + '''
        const stockOK = stock.countDocuments({_id: {$in: keys}}) === 0;
        const dead = hierarchy.find({_id: {$in: ids}}).toArray();
        const hierarchyOK = dead.length === 2 && dead.every(d => d.deleted === true && Object.keys(d).length === 2);
    ''')


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        smoke()
    except SmokeError as exc:
        sys.exit(f"FAIL: {exc}")
    except KeyboardInterrupt:
        sys.exit("Interrupted; check cleanup status and fixture IDs above")
