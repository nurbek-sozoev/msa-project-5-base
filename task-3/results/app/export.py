"""Выгрузка перевозок за день из PostgreSQL в CSV."""
import os
from datetime import date

import psycopg
from psycopg import sql

EXPORT_DIR = os.environ.get("EXPORT_DIR", "/data/exports")
EXPORT_DATE = os.environ.get("EXPORT_DATE") or date.today().isoformat()


def main():
    os.makedirs(EXPORT_DIR, exist_ok=True)
    path = f"{EXPORT_DIR}/shipments_{EXPORT_DATE}.csv"
    print(f"Выгрузка перевозок за {EXPORT_DATE} в {path}", flush=True)

    query = sql.SQL(
        "COPY (SELECT * FROM shipments WHERE created_at::date = {} ORDER BY id) "
        "TO STDOUT WITH CSV HEADER"
    ).format(sql.Literal(EXPORT_DATE))

    with psycopg.connect(
        host=os.environ["DB_HOST"],
        port=os.environ.get("DB_PORT", "5432"),
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    ) as conn, conn.cursor() as cur, open(path + ".tmp", "wb") as f:
        with cur.copy(query) as copy:
            for chunk in copy:
                f.write(chunk)

    # Файл появляется под итоговым именем только после полной записи
    os.replace(path + ".tmp", path)

    with open(path) as f:
        rows = sum(1 for _ in f) - 1
    print(f"Готово: выгружено строк {rows}", flush=True)


if __name__ == "__main__":
    main()
