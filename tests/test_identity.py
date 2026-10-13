import pytest

from airline_lake import identity

SHA_OF_HELLO = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def test_sha256_matches_known_value(tmp_path):
    f = tmp_path / "a.csv"
    f.write_bytes(b"hello")
    assert identity.file_sha256(f) == SHA_OF_HELLO

@pytest.mark.xfail(reason="not implemented yet", strict=True)
def test_renamed_file_has_same_batch_id(tmp_path):
    (tmp_path / "jan.csv").write_bytes(b"same bytes")
    (tmp_path / "renamed.csv").write_bytes(b"same bytes")
    a = identity.make_batch_id("bts", identity.file_sha256(tmp_path / "jan.csv"))
    b = identity.make_batch_id("bts", identity.file_sha256(tmp_path / "renamed.csv"))
    assert a == b

@pytest.mark.xfail(reason="not implemented yet", strict=True)
def test_changed_content_has_different_batch_id(tmp_path):
    (tmp_path / "a.csv").write_bytes(b"version 1")
    (tmp_path / "b.csv").write_bytes(b"version 2")
    a = identity.make_batch_id("bts", identity.file_sha256(tmp_path / "a.csv"))
    b = identity.make_batch_id("bts", identity.file_sha256(tmp_path / "b.csv"))
    assert a != b

@pytest.mark.xfail(reason="not implemented yet", strict=True)
def test_run_ids_are_unique():
    assert identity.new_run_id() != identity.new_run_id()