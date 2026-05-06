from coder_scaletest.coder.models import App, Agent, Template, User, Workspace


def test_user_from_dict():
    u = User.from_api({
        "id": "u1", "username": "alice", "roles": [{"name": "member"}],
    })
    assert u.id == "u1"
    assert u.username == "alice"
    assert u.is_admin is False


def test_user_with_admin_role():
    u = User.from_api({
        "id": "u2", "username": "root",
        "roles": [{"name": "owner"}],
    })
    assert u.is_admin is True


def test_template_from_dict():
    t = Template.from_api({"id": "t1", "name": "ubuntu-dev"})
    assert t.id == "t1"
    assert t.name == "ubuntu-dev"


def test_workspace_from_dict_with_agents():
    ws = Workspace.from_api({
        "id": "w1", "name": "ws-1", "owner_name": "alice",
        "latest_build": {
            "status": "running",
            "resources": [
                {"agents": [
                    {"id": "a1", "status": "connected",
                     "apps": [{"id": "ap1", "slug": "tcp-echo"}]},
                ]},
            ],
        },
    })
    assert ws.id == "w1"
    assert ws.name == "ws-1"
    assert ws.owner == "alice"
    assert ws.build_status == "running"
    assert len(ws.agents) == 1
    assert ws.agents[0].id == "a1"
    assert ws.agents[0].status == "connected"
    assert ws.agents[0].apps[0].slug == "tcp-echo"


def test_workspace_handles_no_resources():
    ws = Workspace.from_api({
        "id": "w2", "name": "x", "owner_name": "bob",
        "latest_build": {"status": "pending"},
    })
    assert ws.build_status == "pending"
    assert ws.agents == []
