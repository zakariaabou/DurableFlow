from durableflow.tasks import extract_skills


def test_extract_skills():
    assert extract_skills("postgresql, PYTHON / Python et FastAPI.") == [
        "Python", "FastAPI", "PostgreSQL"
    ]
    assert extract_skills("NoSQL et Dockerfile") == []
