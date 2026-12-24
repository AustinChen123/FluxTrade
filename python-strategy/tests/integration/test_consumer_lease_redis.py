import os
import uuid
from typing import cast

import pytest
import redis

from src.core.consumer import RENEW_OWNERSHIP_LEASE

REDIS_URL = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not REDIS_URL, reason="FLUXTRADE_REDIS_INTEGRATION_URL is not configured"
    ),
]


def test_lease_renewal_script_takes_a_missing_key_and_never_a_rivals():
    client = redis.from_url(REDIS_URL, decode_responses=True)
    key = f"test:lease:{uuid.uuid4().hex}"

    def pttl():
        return cast(int, client.pttl(key))

    def renew(token):
        return client.eval(RENEW_OWNERSHIP_LEASE, 1, key, token, 10_000)

    try:
        assert renew("ours") == 1
        assert client.get(key) == "ours"
        assert 9_000 < pttl() <= 10_000
        client.pexpire(key, 500)
        assert renew("ours") == 1
        assert pttl() > 9_000
        assert renew("rival") == 0
        assert client.get(key) == "ours"
    finally:
        client.delete(key)
        client.close()
