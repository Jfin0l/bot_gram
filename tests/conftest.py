import pytest

from core import db


@pytest.fixture(autouse=True)
def isolated_test_db(tmp_path, monkeypatch):
    """Redirige core.db.DB_PATH a una base de datos temporal para todos los tests."""
    test_db_path = tmp_path / "test_p2p.db"
    monkeypatch.setattr(db, "DB_PATH", test_db_path)
    db._ensure_db()
    yield test_db_path
    conn = getattr(db._local_db_state, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
        db._local_db_state.conn = None
        db._local_db_state.db_path = None
