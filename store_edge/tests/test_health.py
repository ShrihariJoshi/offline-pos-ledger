def test_liveness(client):
    assert client.get("/health/live").json() == {"status": "ok"}


def test_readiness_checks_the_database(client):
    response = client.get("/health/ready")
    assert response.status_code == 200
    assert response.json()["store_id"] == "STORE-001"
