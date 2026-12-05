"""Compose entry points for publishing the score snapshot and serving the BI view."""

from datetime import date
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import subprocess
import sys

import psycopg
import pyarrow.parquet as pq


SCORES = ("subscriber_key", "as_of", "probability", "priority_rank",
          "flagged", "in_top_group", "horizon_end_exclusive", "model_version")


def publish(path, snapshot):
    source = pq.ParquetFile(path)
    if not source.metadata.num_rows:
        raise ValueError("Cannot publish an empty score snapshot")
    with psycopg.connect("") as connection, connection.cursor() as cursor:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS churn_scores (
                subscriber_key text NOT NULL, as_of date NOT NULL,
                probability double precision NOT NULL CHECK (probability BETWEEN 0 AND 1),
                priority_rank integer NOT NULL, flagged boolean NOT NULL,
                in_top_group boolean NOT NULL, horizon_end_exclusive date NOT NULL,
                model_version text NOT NULL, PRIMARY KEY (as_of, subscriber_key)
            )
        """)
        cursor.execute("LOCK TABLE churn_scores IN SHARE ROW EXCLUSIVE MODE")
        cursor.execute("DELETE FROM churn_scores WHERE as_of = %s", (snapshot,))
        with cursor.copy(f"COPY churn_scores ({', '.join(SCORES)}) FROM STDIN") as copy:
            for batch in source.iter_batches(columns=SCORES):
                for row in batch.to_pylist():
                    if date.fromisoformat(row["as_of"]) != snapshot:
                        raise ValueError("Score file contains an unexpected snapshot date")
                    copy.write_row(tuple(row[column] for column in SCORES))
    print(f"Published {source.metadata.num_rows} scores for {snapshot}")


def run_pipeline():
    snapshot = date.fromisoformat(os.environ["SCORE_DATE"])
    output = Path("artifacts/compose")
    base = [sys.executable, "main.py", "--output", str(output)]
    subprocess.run([*base, "train"], check=True)
    subprocess.run([*base, "score", "--as-of", snapshot.isoformat()], check=True)
    publish(output / "scores" / f"score-{snapshot}.parquet", snapshot)


def dashboard():
    with psycopg.connect("") as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT as_of, count(*), count(*) FILTER (WHERE in_top_group),
                   count(*) FILTER (WHERE flagged), avg(probability)
            FROM churn_scores WHERE as_of = (SELECT max(as_of) FROM churn_scores)
            GROUP BY as_of
        """)
        snapshot, total, top, flagged, mean = cursor.fetchone()
        cursor.execute("""
            SELECT priority_rank, subscriber_key, probability
            FROM churn_scores WHERE as_of = %s ORDER BY priority_rank LIMIT 20
        """, (snapshot,))
        rows = "".join(
            f"<tr><td>{rank}</td><td>{escape(key)}</td><td>{risk:.2%}</td></tr>"
            for rank, key, risk in cursor
        )
    return f"""<!doctype html><html lang="ru"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Риск оттока абонентов</title><style>
body{{font:17px system-ui;color:#171527;max-width:840px;margin:48px auto;padding:0 20px}}
h1{{font-size:2.3rem;letter-spacing:-.03em;margin-bottom:.3em}}
dl{{display:flex;flex-wrap:wrap;gap:24px 36px;margin:28px 0 36px}}
dt{{color:#565269}}dd{{margin:3px 0;font-size:1.45em;font-weight:650;color:#5923a7}}
table{{border-collapse:collapse;width:100%;text-align:left}}
th,td{{padding:9px 10px;border-bottom:1px solid #e7e3ee}}
</style><main><h1>Риск оттока на 30 дней</h1><p>Срез на {snapshot}</p>
<dl><div><dt>Абоненты</dt><dd>{total:,}</dd></div>
<div><dt>Верхние 10% по риску</dt><dd>{top:,}</dd></div>
<div><dt>Выше порога модели</dt><dd>{flagged:,}</dd></div>
<div><dt>Средний риск</dt><dd>{mean:.2%}</dd></div></dl>
<h2>Первые 20 по риску</h2><table>
<thead><tr><th>Ранг</th><th>Абонент</th><th>Вероятность</th></tr></thead>
<tbody>{rows}</tbody></table></main></html>"""


class DashboardHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/":
            self.send_error(404)
            return
        body = dashboard().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    if sys.argv[1:] == ["pipeline"]:
        run_pipeline()
    elif sys.argv[1:] == ["bi"]:
        with ThreadingHTTPServer(("0.0.0.0", 8080), DashboardHandler) as server:
            server.serve_forever()
    else:
        raise SystemExit("Use pipeline or bi")
