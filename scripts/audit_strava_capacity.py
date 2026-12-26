"""Print every reviewed SELECT before optionally executing a read-only audit.

Default: preview only, no connection. No application startup, migrations or Strava
API calls. Execute only after the user has reviewed these SELECT statements.
"""
import argparse
import json
import os
import sys

from app.strava_capacity_queries import QUERIES, aggregate_audit


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", choices=tuple(QUERIES) + ("all",), default="all")
    parser.add_argument("--execute-read-only", action="store_true", help="Run the displayed SELECTs after separate review.")
    args = parser.parse_args(argv)
    selected = QUERIES if args.query == "all" else {args.query: QUERIES[args.query]}
    for name, sql in selected.items():
        print(f"-- {name}\n{sql};\n", flush=True)
    if not args.execute_read_only:
        return 0
    dsn = os.environ.get("DATABASE_URL", "")
    if not dsn.startswith(("postgresql://", "postgres://", "postgresql+psycopg2://")):
        print("Read-only production audit requires an explicit PostgreSQL DATABASE_URL; no fallback is used.", file=sys.stderr)
        return 2
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
        connection = psycopg2.connect(dsn.replace("postgresql+psycopg2://", "postgresql://", 1), connect_timeout=10)
        try:
            connection.set_session(readonly=True, isolation_level="REPEATABLE READ")
            results = {}
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("SET LOCAL statement_timeout = '15s'")
                for name, sql in selected.items():
                    cursor.execute(sql)
                    results[name] = [dict(row) for row in cursor.fetchall()]
            connection.rollback()
            print(json.dumps({"aggregate_audit": aggregate_audit(results)} if args.query == "all" else results,
                             default=str, ensure_ascii=False))
        finally:
            connection.close()
    except Exception:
        print("Read-only audit failed; connection details and identifiers withheld.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
