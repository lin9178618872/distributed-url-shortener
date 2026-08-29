import time

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


def test_create_redirect_and_eventual_analytics(tmp_path) -> None:
    settings = Settings(
        database_dir=tmp_path,
        base_url="http://testserver",
        rate_limit_requests=100,
        analytics_queue_size=100,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/urls",
            json={"url": "https://example.com/interview", "custom_alias": "demo-link"},
        )
        assert response.status_code == 201
        assert response.json()["short_url"] == "http://testserver/demo-link"

        redirected = client.get("/demo-link", follow_redirects=False)
        assert redirected.status_code == 307
        assert redirected.headers["location"] == "https://example.com/interview"

        # The worker is asynchronous, so briefly poll for eventual analytics consistency.
        deadline = time.monotonic() + 1
        analytics = None
        while time.monotonic() < deadline:
            analytics = client.get("/api/v1/urls/demo-link/analytics")
            if analytics.json().get("clicks") == 1:
                break
            time.sleep(0.02)
        assert analytics is not None and analytics.status_code == 200
        assert analytics.json()["clicks"] == 1
        assert analytics.json()["unique_visitors"] == 1


def test_unknown_code_is_rejected_by_bloom_path(tmp_path) -> None:
    settings = Settings(database_dir=tmp_path, rate_limit_requests=100)
    app = create_app(settings)
    with TestClient(app) as client:
        response = client.get("/not-in-bloom")
        assert response.status_code == 404
        assert client.get("/api/v1/stats").json()["bloom_rejects"] == 1


def test_custom_alias_conflict_and_rate_limit(tmp_path) -> None:
    conflict_settings = Settings(database_dir=tmp_path / "conflict", rate_limit_requests=10)
    app = create_app(conflict_settings)
    with TestClient(app) as client:
        assert client.post("/api/v1/urls", json={"url": "https://example.org", "custom_alias": "same-alias"}).status_code == 201
        conflict = client.post("/api/v1/urls", json={"url": "https://example.net", "custom_alias": "same-alias"})
        assert conflict.status_code == 409

    limit_settings = Settings(database_dir=tmp_path / "limit", rate_limit_requests=2, rate_limit_window_seconds=60)
    limit_app = create_app(limit_settings)
    with TestClient(limit_app) as client:
        assert client.post("/api/v1/urls", json={"url": "https://example.com"}).status_code == 201
        assert client.post("/api/v1/urls", json={"url": "https://example.org"}).status_code == 201
        # The third request on this path is rate-limited instead of causing a traffic avalanche.
        blocked = client.post("/api/v1/urls", json={"url": "https://example.net"})
        assert blocked.status_code == 429


def test_persisted_code_is_loaded_into_bloom_on_restart(tmp_path) -> None:
    settings = Settings(database_dir=tmp_path / "restart", rate_limit_requests=100)
    first_app = create_app(settings)
    with TestClient(first_app) as client:
        response = client.post(
            "/api/v1/urls",
            json={"url": "https://example.com/persisted", "custom_alias": "persisted"},
        )
        assert response.status_code == 201

    second_app = create_app(settings)
    with TestClient(second_app) as client:
        response = client.get("/persisted", follow_redirects=False)
        assert response.status_code == 307
