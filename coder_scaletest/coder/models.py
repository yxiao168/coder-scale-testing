from dataclasses import dataclass, field


@dataclass
class App:
    id: str
    slug: str

    @classmethod
    def from_api(cls, d: dict) -> "App":
        return cls(id=d["id"], slug=d["slug"])


@dataclass
class Agent:
    id: str
    status: str
    apps: list[App] = field(default_factory=list)

    @classmethod
    def from_api(cls, d: dict) -> "Agent":
        return cls(
            id=d["id"],
            status=d.get("status", "unknown"),
            apps=[App.from_api(a) for a in d.get("apps", [])],
        )


@dataclass
class Template:
    id: str
    name: str

    @classmethod
    def from_api(cls, d: dict) -> "Template":
        return cls(id=d["id"], name=d["name"])


@dataclass
class User:
    id: str
    username: str
    is_admin: bool

    @classmethod
    def from_api(cls, d: dict) -> "User":
        roles = {r.get("name") for r in d.get("roles", [])}
        return cls(
            id=d["id"],
            username=d["username"],
            is_admin=bool(roles & {"owner", "admin", "user-admin"}),
        )


@dataclass
class Workspace:
    id: str
    name: str
    owner: str
    build_status: str
    agents: list[Agent] = field(default_factory=list)

    @classmethod
    def from_api(cls, d: dict) -> "Workspace":
        build = d.get("latest_build", {})
        agents: list[Agent] = []
        for resource in build.get("resources", []):
            for a in resource.get("agents", []):
                agents.append(Agent.from_api(a))
        return cls(
            id=d["id"],
            name=d["name"],
            owner=d.get("owner_name", ""),
            build_status=build.get("status", "unknown"),
            agents=agents,
        )
