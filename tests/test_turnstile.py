"""Verify the CAPTCHA boundary without contacting Cloudflare."""
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from app import turnstile


class TurnstileConfigurationTests(unittest.TestCase):
    def config(self, base=None, hosts=None):
        return SimpleNamespace(APP_BASE_URL=base, TURNSTILE_HOSTNAMES=hosts,
                               TURNSTILE_SITE_KEY='site', TURNSTILE_SECRET_KEY='secret')

    def test_requires_trusted_configuration_without_request_host_fallback(self):
        self.assertFalse(turnstile.configured(self.config()))
        self.assertEqual(turnstile.expected_hostnames(self.config('https://www.runningdataplan.com/path')),
                         frozenset({'www.runningdataplan.com'}))
        self.assertEqual(turnstile.expected_hostnames(self.config(hosts=' localhost,127.0.0.1 ')),
                         frozenset({'localhost', '127.0.0.1'}))

    def test_refuses_loopback_in_production_and_malformed_hosts(self):
        for base, hosts in [
            ('https://www.runningdataplan.com', 'localhost'),
            (None, 'www.runningdataplan.com,127.0.0.1'),
            (None, 'www.runningdataplan.com,::1'),
            (None, 'https://www.runningdataplan.com'),
            (None, 'www.runningdataplan.com/path'),
            (None, 'www.runningdataplan.com:443'),
            (None, 'user@www.runningdataplan.com'),
            (None, 'invalid host'),
            ('https://[invalid', None),
        ]:
            with self.subTest(base=base, hosts=hosts):
                self.assertFalse(turnstile.configured(self.config(base, hosts)))


class TurnstileVerificationTests(unittest.IsolatedAsyncioTestCase):
    async def check(self, token='token', hostnames=frozenset({'www.runningdataplan.com'})):
        return await turnstile.verify_token(token, secret='test-secret',
                                           action='organizer_quote', hostnames=hostnames)

    async def test_empty_oversized_or_unconfigured_requests_never_call_siteverify(self):
        with patch.object(httpx.AsyncClient, 'post', new=AsyncMock()) as post:
            for token in ['', ' ', None, 'x' * 2049]:
                self.assertFalse(await self.check(token))
            self.assertFalse(await self.check(hostnames=frozenset()))
            post.assert_not_awaited()

    async def test_only_exact_success_action_and_approved_hostname_are_accepted(self):
        valid={'success': True, 'action': 'organizer_quote', 'hostname': 'www.runningdataplan.com'}
        variants=[(valid, True), ({**valid, 'success': 1}, False),
                  ({**valid, 'action': 'login'}, False), ({**valid, 'hostname': 'localhost'}, False),
                  ({**valid, 'hostname': 'attacker.example'}, False),
                  ({**valid, 'hostname': ['www.runningdataplan.com']}, False),
                  ({'success': False, 'error-codes': ['timeout-or-duplicate']}, False)]
        with patch.object(httpx.AsyncClient, 'post', new=AsyncMock()) as post:
            for body, expected in variants:
                with self.subTest(body=body):
                    post.return_value=httpx.Response(200, json=body, request=httpx.Request('POST', turnstile.SITEVERIFY_URL))
                    self.assertEqual(await self.check(), expected)
                    self.assertEqual(post.call_args.args, (turnstile.SITEVERIFY_URL,))
                    self.assertEqual(post.call_args.kwargs['data'], {'secret': 'test-secret', 'response': 'token'})

    async def test_upstream_failures_never_allow_submission(self):
        request=httpx.Request('POST', turnstile.SITEVERIFY_URL)
        responses=[httpx.Response(503, request=request), httpx.Response(200, text='invalid', request=request),
                   httpx.Response(200, json=[], request=request)]
        with patch.object(httpx.AsyncClient, 'post', new=AsyncMock()) as post:
            for response in responses:
                post.return_value=response
                with self.assertRaises(turnstile.TurnstileUnavailable):
                    await self.check()
            post.side_effect=httpx.ReadTimeout('unavailable')
            with self.assertRaises(turnstile.TurnstileUnavailable):
                await self.check()
