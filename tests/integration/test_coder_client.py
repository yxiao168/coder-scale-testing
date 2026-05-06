import httpx
import pytest
import respx

from coder_scaletest.coder.client import CoderClient


@pytest.fixture
def base_url():
    return "https://coder.test"


async def test_list_users_single_page(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/users").mock(
            return_value=httpx.Response(200, json={
                "users": [
                    {"id": "u1", "username": "alice", "roles": []},
                    {"id": "u2", "username": "bob", "roles": [{"name": "owner"}]},
                ],
                "count": 2,
            })
        )
        async with CoderClient(base_url, "admin-tk") as c:
            users = await c.list_users()
    assert len(users) == 2
    assert users[0].username == "alice"
    assert users[1].is_admin is True


async def test_list_users_paginates(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/users", params={"limit": "100", "offset": "0"}).mock(
            return_value=httpx.Response(200, json={
                "users": [{"id": f"u{i}", "username": f"user{i}", "roles": []} for i in range(100)],
                "count": 150,
            })
        )
        mock.get("/api/v2/users", params={"limit": "100", "offset": "100"}).mock(
            return_value=httpx.Response(200, json={
                "users": [{"id": f"u{i}", "username": f"user{i}", "roles": []}
                          for i in range(100, 150)],
                "count": 150,
            })
        )
        async with CoderClient(base_url, "admin-tk") as c:
            users = await c.list_users()
    assert len(users) == 150


async def test_sends_session_token_header(base_url):
    with respx.mock(base_url=base_url) as mock:
        route = mock.get("/api/v2/users").mock(
            return_value=httpx.Response(200, json={"users": [], "count": 0})
        )
        async with CoderClient(base_url, "secret-tk") as c:
            await c.list_users()
    assert route.calls[0].request.headers["coder-session-token"] == "secret-tk"


async def test_list_templates_returns_all(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[
                {"id": "t1", "name": "ubuntu-dev"},
                {"id": "t2", "name": "windows-dev"},
            ])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            templates = await c.list_templates()
    assert {t.name for t in templates} == {"ubuntu-dev", "windows-dev"}


async def test_find_template_by_name_returns_match(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[
                {"id": "t1", "name": "ubuntu-dev"},
                {"id": "t2", "name": "windows-dev"},
            ])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            t = await c.find_template_by_name("windows-dev")
    assert t.id == "t2"


async def test_find_template_by_name_returns_none_when_missing(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/templates").mock(
            return_value=httpx.Response(200, json=[{"id": "t1", "name": "ubuntu-dev"}])
        )
        async with CoderClient(base_url, "admin-tk") as c:
            t = await c.find_template_by_name("nonexistent")
    assert t is None


async def test_create_workspace(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.post("/api/v2/users/alice/workspaces").mock(
            return_value=httpx.Response(201, json={
                "id": "w1", "name": "scaletest-alice-0", "owner_name": "alice",
                "latest_build": {"status": "pending"},
            })
        )
        async with CoderClient(base_url, "tk") as c:
            ws = await c.create_workspace(
                username="alice", template_id="t1",
                name="scaletest-alice-0", parameters={"region": "us-west-1"},
            )
    assert ws.id == "w1"
    assert ws.name == "scaletest-alice-0"


async def test_get_workspace(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.get("/api/v2/workspaces/w1").mock(
            return_value=httpx.Response(200, json={
                "id": "w1", "name": "x", "owner_name": "alice",
                "latest_build": {
                    "status": "running",
                    "resources": [{"agents": [{"id": "a1", "status": "connected"}]}],
                },
            })
        )
        async with CoderClient(base_url, "tk") as c:
            ws = await c.get_workspace("w1")
    assert ws.build_status == "running"
    assert ws.agents[0].id == "a1"


async def test_delete_workspace_initiates_delete_build(base_url):
    with respx.mock(base_url=base_url) as mock:
        route = mock.post("/api/v2/workspaces/w1/builds").mock(
            return_value=httpx.Response(201, json={"id": "b1", "status": "pending"})
        )
        async with CoderClient(base_url, "tk") as c:
            await c.delete_workspace("w1")
    body = route.calls[0].request.read()
    assert b'"transition":"delete"' in body or b'"transition": "delete"' in body


async def test_cancel_build(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.patch("/api/v2/workspacebuilds/b1/cancel").mock(
            return_value=httpx.Response(200, json={})
        )
        async with CoderClient(base_url, "tk") as c:
            await c.cancel_build("b1")


async def test_mint_user_key(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.post("/api/v2/users/alice/keys").mock(
            return_value=httpx.Response(201, json={"key": "kid-tokenvalue"})
        )
        async with CoderClient(base_url, "admin-tk") as c:
            key = await c.mint_user_key("alice")
    assert key == "kid-tokenvalue"


async def test_revoke_user_key(base_url):
    with respx.mock(base_url=base_url) as mock:
        mock.delete("/api/v2/users/alice/keys/kid").mock(
            return_value=httpx.Response(204)
        )
        async with CoderClient(base_url, "admin-tk") as c:
            await c.revoke_user_key("alice", "kid")
