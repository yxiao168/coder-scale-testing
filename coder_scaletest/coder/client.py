import logging
from typing import Any

import httpx

from coder_scaletest.coder.models import Template, User, Workspace

log = logging.getLogger(__name__)

PAGE_SIZE = 100


class CoderClient:
    """Async REST client for the Coder API. Owns one httpx.AsyncClient."""

    def __init__(self, base_url: str, session_token: str, *, verify: bool = True,
                 max_connections: int = 100, timeout: float = 30.0):
        self._base = base_url.rstrip("/")
        self._token = session_token
        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_connections,
        )
        self._client = httpx.AsyncClient(
            base_url=self._base,
            headers={"Coder-Session-Token": session_token},
            verify=verify,
            limits=limits,
            timeout=timeout,
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self._client.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _get(self, path: str, **kwargs) -> Any:
        resp = await self._client.get(path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    async def list_users(self) -> list[User]:
        offset = 0
        out: list[User] = []
        while True:
            data = await self._get(
                "/api/v2/users",
                params={"limit": PAGE_SIZE, "offset": offset},
            )
            users = data.get("users", [])
            if not users:
                break
            out.extend(User.from_api(u) for u in users)
            if len(users) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        return out

    async def list_templates(self) -> list[Template]:
        data = await self._get("/api/v2/templates")
        return [Template.from_api(t) for t in data]

    async def find_template_by_name(self, name: str) -> Template | None:
        for t in await self.list_templates():
            if t.name == name:
                return t
        return None

    async def create_workspace(
        self,
        *,
        username: str,
        template_id: str,
        name: str,
        parameters: dict | None = None,
    ) -> Workspace:
        body = {
            "template_id": template_id,
            "name": name,
            "rich_parameter_values": [
                {"name": k, "value": str(v)} for k, v in (parameters or {}).items()
            ],
        }
        resp = await self._client.post(
            f"/api/v2/users/{username}/workspaces", json=body,
        )
        resp.raise_for_status()
        return Workspace.from_api(resp.json())

    async def get_workspace(self, workspace_id: str) -> Workspace:
        return Workspace.from_api(await self._get(f"/api/v2/workspaces/{workspace_id}"))

    async def delete_workspace(self, workspace_id: str) -> None:
        """Initiate a delete build. Caller is responsible for polling completion."""
        resp = await self._client.post(
            f"/api/v2/workspaces/{workspace_id}/builds",
            json={"transition": "delete"},
        )
        resp.raise_for_status()

    async def cancel_build(self, build_id: str) -> None:
        resp = await self._client.patch(f"/api/v2/workspacebuilds/{build_id}/cancel")
        resp.raise_for_status()

    async def mint_user_key(self, username: str) -> str:
        """Mint a session token for `username`. Returns the token string."""
        resp = await self._client.post(f"/api/v2/users/{username}/keys", json={})
        resp.raise_for_status()
        body = resp.json()
        return body["key"]

    async def revoke_user_key(self, username: str, key_id: str) -> None:
        resp = await self._client.delete(f"/api/v2/users/{username}/keys/{key_id}")
        if resp.status_code not in (200, 204, 404):
            resp.raise_for_status()
