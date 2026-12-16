"""Выполняем SQL-запросы PostgreSQL из файла или строки внутри контейнера tools."""
import argparse
from pathlib import Path
import os
import psycopg2


def connect():
    return psycopg2.connect(host=os.environ['POSTGRES_HOST'],
        user=os.environ['POSTGRES_USER'], password=os.environ['POSTGRES_PASSWORD'],
        dbname=os.environ['POSTGRES_DB'])


p = argparse.ArgumentParser()
g = p.add_mutually_exclusive_group(required=True)
g.add_argument('--file')
g.add_argument('--sql')
a = p.parse_args()
query = Path(a.file).read_text() if a.file else a.sql
conn = connect()
try:
    with conn, conn.cursor() as cur:
        cur.execute(query)
        if cur.description:
            print(' | '.join(v.name for v in cur.description))
            rows = cur.fetchall()
            for row in rows[:100]:
                print(' | '.join(str(v) for v in row))
            print('Строк:', len(rows))
        else:
            print('SQL выполнен успешно')
finally:
    conn.close()
