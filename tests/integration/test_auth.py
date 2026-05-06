import httpx
import pytest
import respx

from coder_scaletest.coder.auth import mint_tokens, revoke_tokens
from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import User


def _user(name): return User(id=name + "-id", username=name, is_admin=False)


async def test_mint_tokens_populates_dict():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid1-tok-alice"})
        )
        mock.post("/api/v2/users/bob/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid2-tok-bob"})
        )
        async with CoderClient(base, "admin") as client:
            tokens = {}
            await mint_tokens(client, [_user("alice"), _user("bob")], tokens)
    assert tokens == {"alice": "kid1-tok-alice", "bob": "kid2-tok-bob"}


async def test_mint_tokens_partial_failure_keeps_what_succeeded():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid-a"})
        )
        mock.post("/api/v2/users/bob/keys").mock(
            return_value=httpx.Response(403, json={"message": "forbidden"})
        )
        async with CoderClient(base, "admin") as client:
            tokens = {}
            with pytest.raises(httpx.HTTPStatusError):
                await mint_tokens(client, [_user("alice"), _user("bob")], tokens)
    assert tokens == {"alice": "kid-a"}


async def test_revoke_tokens_calls_delete_for_each():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        a = mock.delete("/api/v2/users/alice/keys/kid-a").mock(
            return_value=httpx.Response(204)
        )
        b = mock.delete("/api/v2/users/bob/keys/kid-b").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base, "admin") as client:
            await revoke_tokens(client, {"alice": "kid-a-tok", "bob": "kid-b-tok"})
    assert a.called and b.called


async def test_revoke_tolerates_revoke_failures():
    base = "https://coder.test"
    with respx.mock(base_url=base) as mock:
        mock.delete("/api/v2/users/alice/keys/kid-a").mock(
            return_value=httpx.Response(500, json={"message": "boom"})
        )
        b = mock.delete("/api/v2/users/bob/keys/kid-b").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base, "admin") as client:
            await revoke_tokens(client, {"alice": "kid-a", "bob": "kid-b"})
    assert b.called
