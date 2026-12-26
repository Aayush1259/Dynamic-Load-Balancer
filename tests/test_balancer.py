import sys
from pathlib import Path

import pytest
import requests
import urllib3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import balancer


class FakeReply:
    data, status, headers = b"ok", 200, {}


@pytest.fixture(autouse=True)
def fresh_servers():
    for server in balancer.SERVERS:
        server.update(healthy=True, active_connections=0, total_handled=0, weight=1, strikes=0)


@pytest.fixture
def client():
    return balancer.app.test_client()


def test_picks_the_least_busy_healthy_server():
    first, second, third = balancer.SERVERS
    first["active_connections"], second["healthy"] = 5, False
    assert balancer.select_node() is third


def test_weight_counts_as_capacity():
    first, second, third = balancer.SERVERS
    first.update(active_connections=2, weight=4)
    second["active_connections"] = third["active_connections"] = 1
    assert balancer.select_node() is first


def test_retries_on_another_server_when_one_is_down(client, monkeypatch):
    dead = balancer.SERVERS[0]["url"]

    def send(_, url, **__):
        if url.startswith(dead):
            raise urllib3.exceptions.NewConnectionError(None, "refused")
        return FakeReply()

    monkeypatch.setattr(balancer.POOL, "request", send)
    assert client.get("/").status_code == 200
    assert balancer.SERVERS[0]["healthy"] is False
    assert all(server["active_connections"] == 0 for server in balancer.SERVERS)


def test_gives_up_when_every_server_is_down(client, monkeypatch):
    calls = []

    def send(_, url, **__):
        calls.append(url)
        raise urllib3.exceptions.NewConnectionError(None, "refused")

    monkeypatch.setattr(balancer.POOL, "request", send)
    assert client.get("/").status_code == 502
    assert len(calls) == len(balancer.SERVERS)


def test_servers_that_came_back_are_used_before_the_next_health_check(client, monkeypatch):
    for server in balancer.SERVERS:
        server["healthy"] = False
    monkeypatch.setattr(balancer.POOL, "request", lambda *_, **__: FakeReply())
    assert client.get("/").status_code == 200


def test_one_dropped_connection_does_not_take_a_server_out(client, monkeypatch):
    first = balancer.SERVERS[0]["url"]

    def send(_, url, **__):
        if url.startswith(first):
            raise urllib3.exceptions.ProtocolError("dropped")
        return FakeReply()

    monkeypatch.setattr(balancer.POOL, "request", send)
    assert client.get("/").status_code == 200
    assert balancer.SERVERS[0]["healthy"] is True


def test_a_request_is_tried_on_one_other_server_when_one_hangs(client, monkeypatch):
    slow = balancer.SERVERS[0]["url"]

    def send(_, url, **__):
        if url.startswith(slow):
            raise urllib3.exceptions.ReadTimeoutError(None, url, "slow")
        return FakeReply()

    monkeypatch.setattr(balancer.POOL, "request", send)
    assert client.get("/").status_code == 200
    assert balancer.SERVERS[0]["healthy"] is True  # one slow request does not take a server out
    client.get("/")
    client.get("/")
    assert balancer.SERVERS[0]["healthy"] is False


def test_a_request_that_is_slow_everywhere_stops_after_two_servers(client, monkeypatch):
    calls = []

    def send(_, url, **__):
        calls.append(url)
        raise urllib3.exceptions.ReadTimeoutError(None, url, "slow")

    monkeypatch.setattr(balancer.POOL, "request", send)
    assert client.get("/").status_code == 504
    assert len(calls) == 2
    assert all(server["healthy"] for server in balancer.SERVERS)


def test_the_health_monitor_survives_a_broken_reply(monkeypatch):
    checked = []

    def get(url, **_):
        checked.append(url)
        if len(checked) == len(balancer.SERVERS):
            balancer.shutdown_event.set()  # one round is enough
        raise requests.exceptions.ChunkedEncodingError

    monkeypatch.setattr(balancer.requests, "get", get)
    try:
        balancer.monitor_nodes()
    finally:
        balancer.shutdown_event.clear()
    assert len(checked) == len(balancer.SERVERS)
    assert not any(server["healthy"] for server in balancer.SERVERS)


def test_the_query_reaches_the_server_unchanged(client, monkeypatch):
    seen = []
    monkeypatch.setattr(balancer.POOL, "request", lambda _, url, **__: seen.append(url) or FakeReply())
    client.get("/a/b?tag=1&tag=2")
    assert seen[0].endswith("/a/b?tag=1&tag=2")


def test_round_robin_takes_turns_and_skips_a_server_that_is_down(monkeypatch):
    monkeypatch.setitem(balancer.CONFIG["load_balancer"], "algorithm", "round_robin")
    first, second, third = balancer.SERVERS
    names = {balancer.select_node()["name"] for _ in range(3)}
    assert names == {first["name"], second["name"], third["name"]}
    second["healthy"] = False
    assert {balancer.select_node()["name"] for _ in range(6)} == {first["name"], third["name"]}


def test_an_unknown_algorithm_is_refused(tmp_path):
    file = tmp_path / "config.yaml"
    file.write_text(Path("config.yaml").read_text().replace("least_connections", "random"))
    with pytest.raises(ValueError, match="algorithm"):
        balancer.load_config(str(file))
