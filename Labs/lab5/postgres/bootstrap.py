"""Переносит исходную оргструктуру MongoDB в новые справочники PostgreSQL на docker-vl."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
from uuid import UUID


SQL = Path(__file__).with_name("university_hierarchy.sql")


def docker(container, *args, sql=None):
    p = subprocess.run(["docker", "exec", "-i", container, *args], input=sql or "",
                       encoding="utf-8", capture_output=True, timeout=45)
    if p.returncode:
        raise ValueError(f"{container}: код {p.returncode}; данные и параметры подключения скрыты")
    return p.stdout.strip()


def read_mongo():
    out = docker("mongodb", "mongosh", "--nodb", "--quiet", "--norc", "--eval", """
        const e = process.env;
        const auth = encodeURIComponent(e.MONGO_INITDB_ROOT_USERNAME) + ':' + encodeURIComponent(e.MONGO_INITDB_ROOT_PASSWORD);
        const d = new Mongo('mongodb://' + auth + '@127.0.0.1:27017/?authSource=admin').getDB('db');
        print(JSON.stringify(d.university_hierarchy.find({}, {_id: 0}).toArray()));
    """)
    rows = {"universities": [], "institutes": [], "departments": []}

    def uuid(doc, key):
        value = doc[key]
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError(f"Неверный UUID: {key}")
        return value

    def fields(doc, *extra):
        names = ("name", "short_name", *extra)
        if not isinstance(doc["name"], str) or not doc["name"].strip():
            raise ValueError("Нет названия подразделения")
        result = {x: doc[x] for x in names}
        if any(v is not None and not isinstance(v, str) for v in result.values()):
            raise ValueError("Неверный тип в поле подразделения")
        return result

    for u in json.loads(out):
        uid = uuid(u, "university_id")
        rows["universities"].append(dict(id=uid, **fields(u, "address", "website")))
        for i in u["institutes"]:
            iid = uuid(i, "institute_id")
            rows["institutes"].append(dict(id=iid, university_id=uid, **fields(i, "dean")))
            for d in i["departments"]:
                rows["departments"].append(dict(id=uuid(d, "department_id"), university_id=uid,
                                                institute_id=iid, **fields(d, "head")))
    if not rows["universities"] or any(len({r["id"] for r in data}) != len(data) for data in rows.values()):
        raise ValueError("Пустая оргструктура или повторяющиеся UUID")
    return rows


def bootstrap(commit):
    rows = read_mongo()
    columns = {
        "universities": "id uuid, name text, short_name text, address text, website text",
        "institutes": "id uuid, university_id uuid, name text, short_name text, dean text",
        "departments": "id uuid, university_id uuid, institute_id uuid, name text, short_name text, head text",
    }
    sql = ["BEGIN; SET LOCAL lock_timeout = '3s'; SET LOCAL standard_conforming_strings = on;",
           SQL.read_text(encoding="utf-8")]
    for table, spec in columns.items():
        data = json.dumps(rows[table], ensure_ascii=False).replace("'", "''")
        cols = ', '.join(x.split()[0] for x in spec.split(','))
        sql.append(f"""
            INSERT INTO public.{table} ({cols}) SELECT * FROM jsonb_to_recordset('{data}'::jsonb) AS x({spec});
            DO $check$
            BEGIN
                IF (SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY id), '[]'::jsonb) FROM public.{table} t)
                   IS DISTINCT FROM
                   (SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY id), '[]'::jsonb)
                    FROM jsonb_to_recordset('{data}'::jsonb) AS x({spec})) THEN
                    RAISE EXCEPTION 'Данные {table} не совпали с MongoDB';
                END IF;
            END;
            $check$;
        """)
    sql.append("""
        DO $$
        BEGIN
            IF EXISTS (SELECT department_id FROM public.groups
                       UNION SELECT department_id FROM public.courses
                       UNION SELECT department_id FROM public.department_specialties
                       EXCEPT SELECT id FROM public.departments) THEN
                RAISE EXCEPTION 'Есть department_id, которых нет в исходной оргструктуре';
            END IF;
        END;
        $$;
        SELECT jsonb_build_object(
            'universities', (SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM public.universities t),
            'institutes', (SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM public.institutes t),
            'departments', (SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM public.departments t));
    """)
    sql.append("COMMIT;" if commit else "ROLLBACK;")
    out = docker("postgres", "sh", "-eu", "-c", '''
        exec psql -XqAtw -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f -
    ''', sql='\n'.join(sql))
    actual = json.loads(out)
    if any((actual[table] or []) != sorted(data, key=lambda r: r["id"]) for table, data in rows.items()):
        raise ValueError("Справочники PostgreSQL не совпали с MongoDB")
    print(json.dumps({"committed": commit, "verified": True, "rows": {k: len(v) for k, v in rows.items()}}))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--apply", action="store_true", help="Зафиксировать перенос. Без флага всё откатывается.")
    try:
        bootstrap(cli.parse_args().apply)
    except (KeyError, TypeError, ValueError, OSError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"Перенос не проверен: {type(exc).__name__}")
