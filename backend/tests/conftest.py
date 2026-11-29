import os
import socket

import pytest


os.environ.setdefault("COMPOSE_PROJECT_NAME", "xuzhe-test")
os.environ.setdefault("JWT_SECRET", "test-secret-test-secret-test-secret-0123456789")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:16379/1")
os.environ.setdefault("DEMO_PASSWORD", "Xuzhe-lab-2026")
os.environ.setdefault("SEED_DEMO", "false")
os.environ.setdefault("DB_DRIVER", "mysql+pymysql")
os.environ.setdefault("DB_USER", "scenario")
os.environ.setdefault("DB_PASSWORD", "local-scenario-2026")
os.environ.setdefault("DB_HOST", "127.0.0.1")
os.environ.setdefault("DB_NAME", "scenario_test")
os.environ.setdefault("DB_PORT", "13306")


def _service_available(host: str, port: int) -> bool:
    with socket.socket() as probe:
        probe.settimeout(1)
        return probe.connect_ex((host, port)) == 0


pytestmark = pytest.mark.skipif(
    not (_service_available("127.0.0.1", 13306) and _service_available("127.0.0.1", 16379)),
    reason="local MariaDB/Redis test services are not running",
)


@pytest.fixture()
def clean_db():
    from src.constants import Role
    from src.database import cache, engine
    from src.models import metadata, users
    from src.security.passwords import hash_password

    metadata.drop_all(engine)
    metadata.create_all(engine)
    cache.flushdb()
    with engine.begin() as connection:
        for role in Role:
            connection.execute(users.insert().values(
                email=f"{role}@demo.local", role=role, password_hash=hash_password("pw"),
            ))
    yield
    metadata.drop_all(engine)
    cache.flushdb()
