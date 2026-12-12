import datetime as dt
import unittest

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main, models
from app.auth_security import record_password_reset_attempt
from app.database import Base


class AccountErasureTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")

        @event.listens_for(self.engine, "connect")
        def enable_foreign_keys(connection, _record):
            connection.execute("PRAGMA foreign_keys=ON")

        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)

    def tearDown(self):
        self.engine.dispose()

    def test_account_erasure_detaches_account_and_preserves_only_payment_evidence(self):
        with self.factory() as db:
            user = models.User(id=17, email="runner@example.test", password_hash="unused")
            db.add(user)
            db.flush()
            plan = models.CoursePlan(
                id="plan-for-erasure",
                user_id=user.id,
                course_name="Sensitive custom plan",
                settings_payload={"private": "plan data"},
            )
            db.add(plan)
            db.flush()
            payment = models.PlanPaymentAttempt(
                user_id=user.id,
                user_email=user.email,
                course_name="Sensitive custom plan",
                plan_payload='{"private":"plan data"}',
                amount_cents=1490,
                currency="eur",
                status="delivered",
                stripe_payment_intent_id="pi_example",
                course_plan_id=plan.id,
            )
            db.add(payment)
            db.flush()
            plan.payment_attempt_id = payment.id
            db.add(models.StravaCleanupRun(user_id=user.id, mode="dry_run"))
            activity = models.Activity(
                user_id=user.id,
                athlete_id=1700,
                strava_activity_id=17000,
                start_date=dt.datetime(2026, 1, 1),
            )
            db.add(activity)
            db.flush()
            db.add(models.ActivityStreamPoint(activity_id=activity.id, idx=0, lat=45.0, lon=6.0))
            db.commit()
            request = Request({
                "type": "http",
                "method": "POST",
                "path": "/ui/forgot-password",
                "headers": [],
                "client": ("127.0.0.1", 12345),
            })
            record_password_reset_attempt(
                db,
                request,
                user.email,
                now=dt.datetime(2026, 1, 1),
            )

            main._delete_user_account_data(db, user)
            db.commit()

            self.assertIsNone(db.get(models.User, user.id))
            self.assertEqual(db.query(models.CoursePlan).count(), 0)
            self.assertEqual(db.query(models.PlanPaymentAttempt).count(), 0)
            self.assertEqual(db.query(models.ActivityStreamPoint).count(), 0)
            retained_payment = db.query(models.AnonymizedPaymentRecord).one()
            self.assertEqual(retained_payment.amount_cents, 1490)
            self.assertEqual(retained_payment.course_name, "Plan de course")
            self.assertEqual(retained_payment.stripe_payment_intent_id, "pi_example")
            self.assertFalse(hasattr(retained_payment, "user_email"))
            self.assertFalse(hasattr(retained_payment, "plan_payload"))
            cleanup_run = db.query(models.StravaCleanupRun).one()
            self.assertIsNone(cleanup_run.user_id)
            self.assertEqual(db.query(models.AuthRateLimitBucket).count(), 1)


if __name__ == "__main__":
    unittest.main()
