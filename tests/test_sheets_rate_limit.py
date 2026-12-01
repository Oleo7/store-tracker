"""Shared limiter regression tests: no production credentials or network."""
from concurrent.futures import ThreadPoolExecutor
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import fakeredis

import crm_write_coordination as c


URL = 'https://sheets.googleapis.com/v4/spreadsheets/example/values/A1'


class SharedSheetsRateLimitTests(unittest.TestCase):
    def setUp(self):
        self.server = fakeredis.FakeServer()
        self.redis = fakeredis.FakeRedis(server=self.server)
        self.env = {
            'CRM_SHEETS_RATE_LIMIT_MODE': 'enforce',
            'CRM_SHEETS_RATE_LIMIT_URL': 'redis://fake',
            'CRM_SHEETS_RATE_LIMIT_NAMESPACE': 'test-project',
            'CRM_SHEETS_RATE_LIMIT_READS_PER_MINUTE': '5',
            'CRM_SHEETS_RATE_LIMIT_WRITES_PER_MINUTE': '5',
            'CRM_SHEETS_RATE_LIMIT_INTERACTIVE_RESERVE': '2',
        }
        self.env_patch = patch.dict(os.environ, self.env, clear=False)
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        self.client_patch = patch.object(c, 'redis_client', return_value=self.redis)
        self.client_factory = self.client_patch.start()
        self.addCleanup(self.client_patch.stop)

    def test_reads_and_writes_have_separate_budgets(self):
        for _ in range(5):
            c.admit_sheets_request('read')
        with self.assertRaises(c.SheetsRateLimitExceeded):
            c.admit_sheets_request('read')
        for _ in range(5):
            c.admit_sheets_request('write')
        with self.assertRaises(c.SheetsRateLimitExceeded):
            c.admit_sheets_request('write')

    def test_background_cannot_consume_reserved_interactive_capacity(self):
        for _ in range(3):
            c.admit_sheets_request('read', background=True)
        with self.assertRaises(c.SheetsRateLimitExceeded):
            c.admit_sheets_request('read', background=True)
        for _ in range(2):
            c.admit_sheets_request('read')
        with self.assertRaises(c.SheetsRateLimitExceeded):
            c.admit_sheets_request('read')

    def test_atomic_shared_budget_across_independent_clients(self):
        other = fakeredis.FakeRedis(server=self.server)
        clients = [self.redis, other]

        def run(index):
            _, key, limit, _ = c._rate_settings('read', os.environ)
            retry, _ = clients[index % 2].eval(
                c._SHEETS_WINDOW, 1, key, limit, f'request-{index}', 'enforce'
            )
            return int(retry) == 0

        with ThreadPoolExecutor(max_workers=10) as pool:
            self.assertEqual(sum(pool.map(run, range(25))), 5)

    def test_expired_entries_free_capacity_and_rejections_do_not_count(self):
        for _ in range(5):
            c.admit_sheets_request('read')
        _, key, _, _ = c._rate_settings('read', os.environ)
        with self.assertRaises(c.SheetsRateLimitExceeded) as error:
            c.admit_sheets_request('read')
        self.assertTrue(1 <= error.exception.retry_after <= 60)
        self.assertEqual(self.redis.zcard(key), 5)
        sec, usec = self.redis.time()
        old = sec * 1000 + usec // 1000 - 61000
        self.redis.zadd(key, {member: old for member in self.redis.zrange(key, 0, -1)})
        c.admit_sheets_request('read')
        self.assertEqual(self.redis.zcard(key), 1)

    def test_observe_counts_but_does_not_reject(self):
        with patch.dict(os.environ, {'CRM_SHEETS_RATE_LIMIT_MODE': 'observe'}):
            for _ in range(7):
                c.admit_sheets_request('read')
        _, key, _, _ = c._rate_settings('read', os.environ)
        self.assertEqual(self.redis.zcard(key), 7)

    def test_off_does_not_access_redis(self):
        with patch.dict(os.environ, {'CRM_SHEETS_RATE_LIMIT_MODE': 'off'}):
            c.admit_sheets_request('read')
        self.client_factory.assert_not_called()

    def test_enforce_fails_closed_if_redis_unavailable(self):
        with patch.object(c, 'redis_client', side_effect=ConnectionError('private')):
            with self.assertRaises(c.SheetsRateLimitExceeded) as error:
                c.admit_sheets_request('read')
            self.assertNotIn('private', str(error.exception))
            with patch.dict(os.environ, {'CRM_SHEETS_RATE_LIMIT_MODE': 'observe'}):
                c.admit_sheets_request('read')

    def test_missing_namespace_cannot_silently_create_independent_bucket(self):
        with patch.dict(os.environ, {'CRM_SHEETS_RATE_LIMIT_NAMESPACE': ''}):
            with self.assertRaises(c.SheetsRateLimitExceeded):
                c.admit_sheets_request('read')

    def test_transport_rejection_never_sends_request_or_retries_mutation(self):
        send = Mock(return_value='response')
        http = SimpleNamespace(request=send)
        client = SimpleNamespace(http_client=http)
        c.rate_limit_client(client)
        c.rate_limit_client(client)  # idempotent install
        for _ in range(5):
            self.assertEqual(http.request('post', URL, json={'values': []}), 'response')
        with self.assertRaises(c.SheetsRateLimitExceeded):
            http.request('post', URL)
        self.assertEqual(send.call_count, 5)

    def test_only_sheets_quota_and_read_only_post_classified(self):
        self.assertEqual(c.sheets_request_kind('get', URL), 'read')
        self.assertEqual(c.sheets_request_kind('post', URL), 'write')
        self.assertEqual(c.sheets_request_kind('post', 'https://sheets.googleapis.com/v4/spreadsheets/example/values:batchGetByDataFilter'), 'read')
        self.assertIsNone(c.sheets_request_kind('get', 'https://www.googleapis.com/drive/v3/files'))
        self.assertIsNone(c.sheets_request_kind('get', 'https://sheets.googleapis.com.example.invalid/path'))


if __name__ == '__main__':
    unittest.main()
