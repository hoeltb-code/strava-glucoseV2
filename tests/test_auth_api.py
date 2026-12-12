import unittest

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import tests.test_env  # noqa: F401

from app.auth import router
from app.database import Base, get_db


class AuthApiTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine(
            "sqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        app = FastAPI()
        app.include_router(router)

        def override_get_db():
            with self.factory() as db:
                yield db

        app.dependency_overrides[get_db] = override_get_db
        self.client = TestClient(app)

    def tearDown(self):
        self.client.close()
        self.engine.dispose()

    def test_auth_credentials_are_submitted_in_json_body(self):
        signup = self.client.post(
            "/auth/signup",
            json={"email": "runner@example.test", "password": "secure-test-password"},
        )
        self.assertEqual(signup.status_code, 200)

        login = self.client.post(
            "/auth/login",
            json={"email": "runner@example.test", "password": "secure-test-password"},
        )
        self.assertEqual(login.status_code, 200)

        query_only = self.client.post(
            "/auth/login?email=runner%40example.test&password=secure-test-password"
        )
        self.assertEqual(query_only.status_code, 422)

    def test_login_rate_limit_returns_429_after_repeated_failures(self):
        self.client.post(
            "/auth/signup",
            json={"email": "limited@example.test", "password": "secure-test-password"},
        )

        for attempt in range(8):
            response = self.client.post(
                "/auth/login",
                json={"email": "limited@example.test", "password": "incorrect-password"},
            )
            self.assertEqual(response.status_code, 429 if attempt == 7 else 400)

        blocked_valid_login = self.client.post(
            "/auth/login",
            json={"email": "limited@example.test", "password": "secure-test-password"},
        )
        self.assertEqual(blocked_valid_login.status_code, 429)
        self.assertIn("Retry-After", blocked_valid_login.headers)


if __name__ == "__main__":
    unittest.main()
