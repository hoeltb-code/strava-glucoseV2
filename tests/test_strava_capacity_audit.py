"""Read-only queries, exclusive populations, dated reconciliation and privacy."""
import io
import json
import unittest
from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime
from unittest.mock import MagicMock, patch

from sqlalchemy import text

from app import models
from app.strava_capacity import build_report, export_csv, initialize_history
from app.strava_capacity_queries import ACCOUNT_POPULATION, CANDIDATE_CAUSES, QUERIES, aggregate_audit, validate_audit
from tests.test_strava_capacity import CapacityFixture, NOW, request


class CapacityAuditTests(CapacityFixture):
    def setUp(self):
        super().setUp()
        self.inventory(1)

    def test_465_accounts_are_partitioned_without_double_counting(self):
        with self.factory.begin() as db:
            db.add_all([models.User(id=i, email=f"private-{i}@example.test", password_hash="unused") for i in range(3,468)])
            db.add(models.StravaConnectionState(user_id=3, athlete_id=10001, connection_status="reauth_required"))
            db.add_all([
                models.StravaConnectionEvent(user_id=i, event_type="oauth_failed", reason_code="capacity_reached",
                                             source="oauth", deduplication_key=f"failure:{i}") for i in (3,4)
            ])
            db.add(models.Activity(user_id=5, athlete_id=10002, strava_activity_id=50001, start_date=datetime(2026,1,1)))
        with self.factory() as db:
            counts = dict(db.execute(text(ACCOUNT_POPULATION)).mappings().one())
        self.assertEqual(counts, {"registered_without_strava":465, "previous_connection_evidence":2,
                                 "failure_without_connection_evidence":1, "no_connection_or_failure_evidence":462})

    def test_overlapping_cause_evidence_is_assigned_once_and_union_is_independent(self):
        from app.strava_capacity import add_event
        with self.factory.begin() as db:
            db.add(models.User(id=2, email="two@example.test", password_hash="unused"))
            for index, (athlete, user) in enumerate(((501,1),(501,1),(502,1),(503,1),(504,2),(506,4))):
                db.add(models.Activity(user_id=user, athlete_id=athlete, strava_activity_id=60001+index,
                                       start_date=datetime(2026,1,1)))
            db.add(models.StravaConnectionState(user_id=2, athlete_id=504, connection_status="data_deleted"))
            add_event(db, event_type="local_authorization_lost", source="api", user_id=1, athlete_id=501,
                      reason_code="unauthorized")
            add_event(db, event_type="disconnected", source="user", user_id=1, athlete_id=503)
            add_event(db, event_type="connected", source="oauth", user_id=3, athlete_id=505)
            add_event(db, event_type="revocation_skipped", source="revocation", user_id=3, reason_code="no_local_token")
        with self.factory() as db:
            rows = {r.cause:r.athlete_count for r in db.execute(text(CANDIDATE_CAUSES))}
        self.assertEqual(rows["candidate_union"], 5)
        for key in ("missing_token_at_deletion","local_401_evidence","replacement_evidence","cleanup_evidence","other_historical_trace"):
            self.assertEqual(rows[key], 1)

    def test_all_selects_return_only_aggregate_columns(self):
        from pathlib import Path
        reviewed=Path("docs/strava-capacity-audit.sql").read_text()
        for sql in QUERIES.values():
            self.assertIn(sql,reviewed)
        with self.factory() as db:
            results = {}
            for name, sql in QUERIES.items():
                rows = [dict(row) for row in db.execute(text(sql)).mappings()]
                results[name] = rows
                for row in rows:
                    self.assertFalse(set(row) & {"athlete_id","user_id","email","access_token","refresh_token"})
            at, payload = validate_audit(aggregate_audit(results))
        self.assertEqual(payload["local_connected"], 1)
        self.assertIsInstance(at, datetime)

    def test_paired_994_731_snapshot_keeps_263_separate_from_candidate_counts(self):
        with self.factory.begin() as db:
            initialize_history(db, now=NOW)
            db.add(models.StravaCapacityCheckpoint(observed_at=NOW, metric="connected_athletes", source="manual",
                quality="declared", precision="day", count=994, local_count=731,
                without_credentials_count=465, deduplication_key="paired"))
            db.add(models.StravaCapacityAudit(observed_at=NOW, aggregate_counts={
                "local_connected":731, "registered_without_strava":465, "previous_connection_evidence":100,
                "failure_without_connection_evidence":32, "no_connection_or_failure_evidence":333,
                "candidate_union":20, "cause_counts":{"missing_token_at_deletion":3,"local_401_evidence":10,
                    "replacement_evidence":4,"cleanup_evidence":2,"other_historical_trace":1}}))
        with self.factory() as db:
            report=build_report(db, days=90, now=NOW)
        self.assertEqual(report["totals"]["dashboard_inventory_gap"],263)
        self.assertEqual(report["totals"]["current_connected"],1)
        self.assertIn("net discrepancy +263", report["summary_text"])
        self.assertIn("20 distinct candidates",report["summary_text"])
        self.assertIn("no candidate count is subtracted",report["summary_text"])
        self.assertIn("deployment timestamp",report["summary_text"])
        self.assertNotIn("243",report["summary_text"])

    def test_admin_import_rejects_identifiers_and_unknown_fields(self):
        from app import main
        from fastapi import HTTPException
        with self.factory() as db:
            payload=aggregate_audit({name:[dict(row) for row in db.execute(text(sql)).mappings()] for name,sql in QUERIES.items()})
        session={"user_id":1,"strava_capacity_csrf":"csrf"}
        with patch.object(main,"SessionLocal",self.factory):
            for value in (payload,{"aggregate_audit":payload}):
                response=main.admin_strava_capacity_import_audit(request(session),csrf_token="csrf",audit_json=json.dumps(value))
                self.assertEqual(response.status_code,303)
            with self.assertRaises(HTTPException):
                main.admin_strava_capacity_import_audit(request(session),csrf_token="csrf",
                                                       audit_json=json.dumps({**payload,"athlete_id":123456789}))
            with self.assertRaises(HTTPException):
                main.admin_strava_capacity_import_audit(request(session),csrf_token="bad",audit_json=json.dumps(payload))
            self.assertEqual(main.admin_strava_capacity_queries(request({"user_id":2})).status_code,302)
            queries=main.admin_strava_capacity_queries(request(session))
            self.assertIn(b"SELECT",queries.body)
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaCapacityAudit).count(),1)

    def test_exports_do_not_trust_invalid_stored_audit_json(self):
        with self.factory.begin() as db:
            db.add(models.StravaCapacityAudit(observed_at=NOW, aggregate_counts={"athlete_id":123456789,"access_token":"private-token"}))
        with self.factory() as db:
            report=build_report(db, days=30, now=NOW)
        self.assertIsNone(report["reconciliation_audit"])
        self.assertNotIn("123456789",json.dumps(report)+export_csv(report))
        self.assertNotIn("private-token",json.dumps(report)+export_csv(report))


class AuditCommandTests(unittest.TestCase):
    def test_default_is_preview_only_and_prints_every_select(self):
        from scripts.audit_strava_capacity import main
        with patch("psycopg2.connect") as connect, redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main([]),0)
        connect.assert_not_called()
        for sql in QUERIES.values():
            self.assertIn(sql,output.getvalue())

    def test_execution_is_read_only_and_select_is_displayed_before_execution(self):
        from scripts.audit_strava_capacity import main
        output=io.StringIO()
        connection=MagicMock()
        cursor=connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value=[{"observed_at":"2026-12-26 12:00:00","local_connected":731}]
        def verify(sql):
            if sql.startswith("SELECT"):
                self.assertIn(sql,output.getvalue())
        cursor.execute.side_effect=verify
        with patch.dict("os.environ",{"DATABASE_URL":"postgresql://unused"}), patch("psycopg2.connect",return_value=connection), redirect_stdout(output):
            self.assertEqual(main(["--query","inventory","--execute-read-only"]),0)
        connection.set_session.assert_called_once_with(readonly=True,isolation_level="REPEATABLE READ")
        connection.rollback.assert_called_once()
        connection.close.assert_called_once()

    def test_no_sqlite_fallback_or_connection_details_are_printed(self):
        from scripts.audit_strava_capacity import main
        with patch.dict("os.environ",{"DATABASE_URL":"sqlite:///private"}), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as errors, patch("psycopg2.connect") as connect:
            self.assertEqual(main(["--execute-read-only"]),2)
        connect.assert_not_called()
        self.assertNotIn("sqlite:///private",errors.getvalue())


if __name__ == "__main__":
    unittest.main()
