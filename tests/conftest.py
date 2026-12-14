import pytest

from core import db, user_db


def _reset_thread_local_conn(module):
    conn = getattr(module._local_db_state, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
        module._local_db_state.conn = None
        if hasattr(module._local_db_state, "db_path"):
            module._local_db_state.db_path = None


@pytest.fixture(autouse=True)
def isolated_test_db(tmp_path, monkeypatch):
    """Redirige core.db y core.user_db a una base de datos temporal para todos los tests."""
    test_db_path = tmp_path / "test_p2p.db"
    _reset_thread_local_conn(db)
    _reset_thread_local_conn(user_db)

    monkeypatch.setattr(db, "DB_PATH", test_db_path)
    monkeypatch.setattr(user_db, "DB_PATH", test_db_path)

    db._ensure_db()
    user_db.init_user_db()
    yield test_db_path

    _reset_thread_local_conn(db)
    _reset_thread_local_conn(user_db)
