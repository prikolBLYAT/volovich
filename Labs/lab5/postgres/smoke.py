"""Проверка CDC оргструктуры на docker-vl. Пишет только тестовые строки PostgreSQL."""

import json
from time import monotonic, sleep
from uuid import uuid4

from bootstrap import docker


def pg(sql):
    return docker("postgres", "sh", "-eu", "-c", '''
        exec psql -XqAtw -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f -
    ''', sql=f"BEGIN; SET LOCAL lock_timeout = '3s'; {sql}\nCOMMIT;\n")


def mongo(university_id):
    return json.loads(docker("mongodb", "mongosh", "--nodb", "--quiet", "--norc", "--eval", f"""
        const e = process.env;
        const auth = encodeURIComponent(e.MONGO_INITDB_ROOT_USERNAME) + ':' + encodeURIComponent(e.MONGO_INITDB_ROOT_PASSWORD);
        const d = new Mongo('mongodb://' + auth + '@127.0.0.1:27017/?authSource=admin').getDB('db');
        print(JSON.stringify(d.university_hierarchy.find({{university_id: '{university_id}'}}).toArray()));
    """))


def main():
    university, first, second, dept = (str(uuid4()) for _ in range(4))
    mark = f"lab5-org-smoke-{university}"
    mongo_id = None
    print(json.dumps({"university": university, "institute": first, "second_institute": second, "department": dept}), flush=True)
    if mongo(university):
        raise ValueError("Тестовый UUID уже используется в MongoDB")

    def seen(phase, *institutes, version="", deleted=False):
        nonlocal mongo_id
        expected = [] if deleted else [{"university_id": university, "name": mark + version,
            "short_name": None, "address": None, "website": None,
            "institutes": sorted(({"institute_id": iid, "name": mark + label, "short_name": None, "dean": None,
                "departments": [{"department_id": dept, "name": mark + title, "short_name": None, "head": None}] if title else []}
                for iid, label, title in institutes), key=lambda i: i["institute_id"])}]
        deadline = monotonic() + 40
        while monotonic() < deadline:
            docs = mongo(university)
            identifier = None
            if len(docs) == 1:
                identifier = docs[0].pop("_id")
                docs[0]["institutes"].sort(key=lambda i: i["institute_id"])
            if docs == expected:
                if docs:
                    if mongo_id is not None and identifier != mongo_id:
                        raise ValueError("Изменился ObjectId документа")
                    mongo_id = identifier
                print(phase, flush=True)
                return
            sleep(0.5)
        raise TimeoutError(f"MongoDB не подтвердила этап {phase}")

    try:
        pg(f"INSERT INTO public.universities (id,name) VALUES ('{university}','{mark}');")
        seen("CREATE university")
        pg(f"INSERT INTO public.institutes (id,university_id,name) VALUES"
           f" ('{first}','{university}','{mark}-i1'), ('{second}','{university}','{mark}-i2');")
        seen("CREATE institutes", (first, "-i1", None), (second, "-i2", None))
        pg(f"INSERT INTO public.departments (id,university_id,institute_id,name) VALUES"
           f" ('{dept}','{university}','{first}','{mark}-d1');")
        seen("CREATE department", (first, "-i1", "-d1"), (second, "-i2", None))
        pg(f"UPDATE public.universities SET name='{mark}-u2' WHERE id='{university}' AND name='{mark}';"
           f"UPDATE public.institutes SET name='{mark}-i3' WHERE id='{first}' AND name='{mark}-i1';"
           f"UPDATE public.departments SET institute_id='{second}', name='{mark}-d2' WHERE id='{dept}' AND name='{mark}-d1';")
        seen("UPDATE and MOVE department", (first, "-i3", None), (second, "-i2", "-d2"), version="-u2")
        pg(f"DELETE FROM public.departments WHERE id='{dept}' AND name='{mark}-d2';")
        seen("DELETE department", (first, "-i3", None), (second, "-i2", None), version="-u2")
        pg(f"DELETE FROM public.institutes WHERE id='{first}' AND name='{mark}-i3';")
        seen("DELETE institute", (second, "-i2", None), version="-u2")
    finally:
        pg(f"DELETE FROM public.departments WHERE id='{dept}' AND name IN ('{mark}-d1','{mark}-d2');"
           f"DELETE FROM public.institutes WHERE id IN ('{first}','{second}') AND name IN ('{mark}-i1','{mark}-i2','{mark}-i3');"
           f"DELETE FROM public.universities WHERE id='{university}' AND name IN ('{mark}','{mark}-u2');")
    seen("DELETE university", deleted=True)
    if pg(f"SELECT EXISTS (SELECT FROM public.universities WHERE id='{university}') OR "
          f"EXISTS (SELECT FROM public.institutes WHERE id IN ('{first}','{second}')) OR "
          f"EXISTS (SELECT FROM public.departments WHERE id='{dept}');") != "f":
        raise ValueError("В PostgreSQL остались тестовые строки")


if __name__ == "__main__":
    main()
