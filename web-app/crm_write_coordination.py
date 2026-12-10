"""Cooperative CRM writer lease. Sheets users can bypass it; this is not a CAS.

All automated writers share one key per spreadsheet. No schema writes, Redis
credentials, customer data or tokens are logged by this module.
"""
from contextlib import contextmanager
from functools import wraps
import hashlib
import logging
import os
import secrets
import threading
import time
from urllib.parse import urlsplit


class CoordinationError(RuntimeError):
    pass


_local = threading.local()
_process_lock = threading.RLock()
_clients = {}
_clients_lock = threading.Lock()
RENEW = """if redis.call('get',KEYS[1]) == ARGV[1] then
return redis.call('pexpire',KEYS[1],ARGV[2]) else return 0 end"""
RELEASE = """if redis.call('get',KEYS[1]) == ARGV[1] then
return redis.call('del',KEYS[1]) else return 0 end"""


def lock_url(environment=None):
    env = os.environ if environment is None else environment
    return (env.get('CRM_WRITE_LOCK_URL') or env.get('PLANNING_DISTRIBUTED_LOCK_URL') or '').strip()


def lock_key(sheet_id=None, environment=None):
    env = os.environ if environment is None else environment
    configured_id = env.get('CRM_LOCK_SHEET_KEY')
    if sheet_id and configured_id and sheet_id != configured_id:
        raise CoordinationError('CRM-låsets kalkylarksidentitet matchar inte skrivmålet.')
    sheet_id = sheet_id or configured_id
    if not sheet_id:
        mode = env.get('APP_ENV', '').lower()
        sheet_id = env.get('STAGING_SHEET_KEY') if mode == 'staging' else (
            env.get('PRODUCTION_SHEET_KEY') if mode == 'production' else env.get('SHEET_KEY'))
    if not sheet_id:
        raise CoordinationError('CRM-låset saknar kalkylarksidentitet.')
    return 'polarbar:crm-write:' + hashlib.sha256(sheet_id.encode()).hexdigest()


def redis_client(url):
    with _clients_lock:
        cache_key = (os.getpid(), url)
        if cache_key not in _clients:
            from redis import Redis
            _clients[cache_key] = Redis.from_url(url, socket_timeout=3, socket_connect_timeout=3,
                                                retry_on_timeout=False, max_connections=8)
        return _clients[cache_key]


class Lease:
    def __init__(self, client, key, *, ttl=180, wait=30):
        if ttl < 90:
            raise CoordinationError('CRM lease must outlive the bounded Sheets request.')
        self.client, self.key, self.ttl, self.wait = client, key, ttl, wait
        self.token = secrets.token_hex(32)
        self.stopped, self.lost = threading.Event(), threading.Event()
        self.valid_until = 0
        self.thread = None

    def acquire(self):
        deadline = time.monotonic() + self.wait
        while True:
            started = time.monotonic()
            try:
                acquired = self.client.set(self.key, self.token, nx=True, px=int(self.ttl * 1000))
            except Exception as exc:
                raise CoordinationError('CRM-låstjänsten kunde inte nås. Ingen ny skrivning påbörjas.') from exc
            if acquired:
                self.valid_until = started + self.ttl
                try:
                    self.check()
                    self.thread = threading.Thread(target=self._renew, daemon=True, name='crm-lease-renew')
                    self.thread.start()
                    return self
                except BaseException:
                    self.close()
                    raise
            if time.monotonic() >= deadline:
                raise CoordinationError('CRM uppdateras av en annan process. Försök igen med samma request-ID.')
            time.sleep(.1)

    def check(self):
        # Leave at least twice the 30-second HTTP read timeout before expiry.
        if self.lost.is_set() or time.monotonic() >= self.valid_until - 60:
            self.lost.set()
            raise CoordinationError('CRM-låset har förlorats eller kan inte verifieras. Försök igen med samma request-ID.')
        try:
            owned = self.client.get(self.key)
            if isinstance(owned, bytes):
                owned = owned.decode()
            if owned != self.token:
                raise CoordinationError('CRM-låsets ägare har ändrats.')
        except Exception as exc:
            self.lost.set()
            raise CoordinationError('CRM-låsets ägarskap kunde inte verifieras.') from exc
        if time.monotonic() >= self.valid_until - 60:
            self.lost.set()
            raise CoordinationError('CRM-låsets giltighetstid räcker inte för en skrivning.')

    def renew(self):
        started = time.monotonic()
        # Never revive an expired local lease, even if Redis still has its token.
        if self.lost.is_set() or started >= self.valid_until:
            self.lost.set()
            return False
        try:
            if not self.client.eval(RENEW, 1, self.key, self.token, int(self.ttl * 1000)):
                self.lost.set()
                return False
            self.valid_until = started + self.ttl
            return True
        except Exception:
            self.lost.set()
            return False

    def _renew(self):
        while not self.stopped.wait(self.ttl / 6):
            if not self.renew():
                return

    def close(self):
        self.stopped.set()
        if self.thread:
            self.thread.join(timeout=4)
        try:
            self.client.eval(RELEASE, 1, self.key, self.token)
        except Exception:
            # Expiry releases the key; never mask an interrupted operation.
            pass


def assert_write_owned():
    lease = getattr(_local, 'lease', None)
    if lock_url() and lease is None:
        raise CoordinationError('CRM-skrivning saknar gemensamt lås.')
    if lease:
        lease.check()


@contextmanager
def crm_write_lock(sheet_id=None):
    if not _process_lock.acquire(timeout=30):
        raise CoordinationError('CRM uppdateras redan. Försök igen med samma request-ID.')
    try:
        lease = getattr(_local, 'lease', None)
        if lease is not None:
            if sheet_id and lease.key != lock_key(sheet_id):
                raise CoordinationError('Nested CRM operation targets a different spreadsheet.')
            lease.check()
            yield lease
            return
        url = lock_url()
        if not url:
            if os.environ.get('CRM_AUTOMATED_WRITERS_COORDINATED', '').lower() == 'true':
                raise CoordinationError('Samordnad CRM-skrivning kräver CRM_WRITE_LOCK_URL.')
            yield None
            return
        lease = Lease(redis_client(url), lock_key(sheet_id)).acquire()
        _local.lease = lease
        try:
            yield lease
            lease.check()
        finally:
            _local.lease = None
            lease.close()
    finally:
        _process_lock.release()


def coordinated_write(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        source = kwargs.get('spreadsheet')
        if source is None and args:
            source = args[0]
        sheet_id = getattr(source, 'sheet_key', None) or getattr(source, 'id', None)
        with crm_write_lock(sheet_id):
            return function(*args, **kwargs)
    return wrapped



# A rolling window uses the Redis server clock and one atomic operation. Keep
# the budget separate from the per-spreadsheet writer lease: quotas are shared
# across spreadsheets and processes, even when their writer locks differ.
_SHEETS_WINDOW = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 60000)
local count = redis.call('ZCARD', KEYS[1])
local cap = tonumber(ARGV[1])
local retry = 0
if count >= cap then
    local oldest = redis.call('ZRANGE', KEYS[1], count - cap, count - cap, 'WITHSCORES')
    retry = math.max(1, math.ceil((tonumber(oldest[2]) + 60000 - now) / 1000))
end
if retry == 0 or ARGV[3] == 'observe' then
    redis.call('ZADD', KEYS[1], now, ARGV[2])
    redis.call('PEXPIRE', KEYS[1], 61000)
end
return {retry, count}
"""
_rate_log = logging.getLogger(__name__)


class SheetsRateLimitExceeded(CoordinationError):
    """No additional API request was admitted. Earlier writes may have landed."""

    def __init__(self, retry_after=5):
        self.retry_after = max(1, int(retry_after))
        super().__init__('Google Sheets är tillfälligt belastat. Kontrollera status och försök igen med samma request-ID.')


def sheets_request_kind(method, endpoint):
    """Count Sheets API operations, not Drive or other Google API traffic."""
    if not isinstance(endpoint, str):
        return None
    url = urlsplit(endpoint)
    if url.hostname != 'sheets.googleapis.com':
        return None
    if method.lower() in {'get', 'head', 'options'} or (
        method.lower() == 'post' and url.path.endswith((':batchGetByDataFilter', ':getByDataFilter'))
    ):
        return 'read'
    return 'write'


def _rate_mode(env):
    return env.get('CRM_SHEETS_RATE_LIMIT_MODE', 'off').strip().lower()


def _rate_settings(kind, env):
    url = (env.get('CRM_SHEETS_RATE_LIMIT_URL') or lock_url(env)).strip()
    namespace = env.get('CRM_SHEETS_RATE_LIMIT_NAMESPACE', '').strip()
    limit = int(env.get(f'CRM_SHEETS_RATE_LIMIT_{kind.upper()}S_PER_MINUTE', '50'))
    reserve = int(env.get('CRM_SHEETS_RATE_LIMIT_INTERACTIVE_RESERVE', '15'))
    if not url or not namespace or not 1 <= limit or not 0 <= reserve < limit:
        raise ValueError('Shared Sheets limiter configuration invalid')
    key = 'polarbar:sheets-rate:v1:' + hashlib.sha256(namespace.encode()).hexdigest() + ':' + kind
    return url, key, limit, reserve


def admit_sheets_request(kind, *, background=False, environment=None):
    """Reserve one actual API call; never sleep or retry inside the web worker.

    All enabled processes must use the same Redis and namespace, with matching
    limits, for all credentials that share the Google quota. The reserve protects
    interactive traffic from scheduled jobs, not one interactive seller from
    another. Rejected calls do not consume a token. Observe mode records all calls
    but does not prevent them, allowing a safe staged rollout.
    """
    env = os.environ if environment is None else environment
    mode = _rate_mode(env)
    if mode == 'off':
        return
    if mode not in {'observe', 'enforce'}:
        _rate_log.error('Sheets rate limiter has an invalid mode')
        raise SheetsRateLimitExceeded()
    try:
        url, key, limit, reserve = _rate_settings(kind, env)
        cap = limit - reserve if background else limit
        retry, count = redis_client(url).eval(
            _SHEETS_WINDOW, 1, key, cap, secrets.token_hex(16), mode
        )
        retry, count = int(retry), int(count)
    except Exception:
        # Never log connection strings, credentials, or raw Redis errors.
        _rate_log.warning('Sheets rate limiter unavailable (mode=%s)', mode)
        if mode == 'enforce':
            raise SheetsRateLimitExceeded() from None
        return
    if retry:
        _rate_log.warning(
            'Sheets rate budget reached: mode=%s kind=%s lane=%s count=%d cap=%d retry_after=%d',
            mode, kind, 'background' if background else 'interactive', count, cap, retry,
        )
        if mode == 'enforce':
            raise SheetsRateLimitExceeded(retry)


def rate_limit_client(client, *, background=False):
    """Apply the shared limiter once to gspread's actual HTTP transport."""
    http = client.http_client
    if getattr(http, '_crm_sheets_rate_limited', False) is True:
        return client
    original = http.request

    def limited(method, endpoint, *args, **kwargs):
        kind = sheets_request_kind(method, endpoint)
        if kind is not None:
            admit_sheets_request(kind, background=background)
        return original(method, endpoint, *args, **kwargs)

    http.request = limited
    http._crm_sheets_rate_limited = True
    return client


def guard_client(client, *, background=False):
    """Bound transport and check ownership at every actual Sheets mutation.

    A timeout can mean 'committed, response lost'. Callers must read back by
    stable ID; the guard never retries a mutation automatically.
    """
    rate_limit_client(client, background=background)
    http = client.http_client
    http.set_timeout((5, 30))
    original = http.request
    def guarded(method, *args, **kwargs):
        mutation = method.lower() not in {'get', 'head', 'options'}
        if mutation:
            assert_write_owned()
        response = original(method, *args, **kwargs)
        if mutation:
            assert_write_owned()
        return response
    http.request = guarded
    return client
