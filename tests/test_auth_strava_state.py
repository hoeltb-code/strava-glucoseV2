import unittest

from fastapi import HTTPException

import tests.test_env  # noqa: F401

from app.routers.auth_strava import _decode_state, _encode_state


class StravaOAuthStateTests(unittest.TestCase):
    def test_signed_state_is_bound_to_the_session_nonce(self):
        state = _encode_state(42, "/ui/user/42/profile", "session-nonce")
        self.assertEqual(
            _decode_state(state, "session-nonce"),
            (42, "/ui/user/42/profile"),
        )

        with self.assertRaises(HTTPException) as error:
            _decode_state(state, "different-session")
        self.assertEqual(error.exception.status_code, 400)

    def test_external_redirect_is_removed_from_signed_state(self):
        state = _encode_state(42, "//example.com/steal", "session-nonce")
        self.assertEqual(_decode_state(state, "session-nonce"), (42, None))


if __name__ == "__main__":
    unittest.main()
