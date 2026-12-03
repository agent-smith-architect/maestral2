from unittest.mock import Mock

import pytest

import maestral.main
from maestral.exceptions import NotLinkedError
from maestral.main import Maestral


def _mock_response(status_code: int = 200, payload: list[dict[str, str]] | None = None) -> Mock:
    resp = Mock()
    resp.status_code = status_code
    resp.json.return_value = payload if payload is not None else []
    resp.raise_for_status.return_value = None
    return resp


def test_check_for_updates(m: Maestral, monkeypatch: pytest.MonkeyPatch) -> None:
    releases_payload = [
        {"tag_name": "v2.1.0", "body": "New features"},
        {"tag_name": "v2.0.0", "body": "Initial maestral2 release"},
    ]
    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(200, releases_payload)),
    )

    # No update offered when already on latest release
    monkeypatch.setattr(maestral.main, "__version__", "2.1.0")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert not update_res.update_available
    assert update_res.release_notes == ""

    # Update offered from previous release
    monkeypatch.setattr(maestral.main, "__version__", "2.0.0")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert update_res.update_available
    assert "v2.1.0" in update_res.release_notes

    # Update offered when current version is older than all published releases
    monkeypatch.setattr(maestral.main, "__version__", "1.9.6")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert update_res.update_available
    assert "v2.0.0" in update_res.release_notes


def test_check_for_updates_empty_or_404(m: Maestral, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(maestral.main, "__version__", "2.0.0")

    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(200, [])),
    )
    update_res = m.check_for_updates()
    assert not update_res.update_available
    assert update_res.latest_release == "2.0.0"
    assert update_res.release_notes == ""

    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(404)),
    )
    update_res = m.check_for_updates()
    assert not update_res.update_available
    assert update_res.latest_release == "2.0.0"
    assert update_res.release_notes == ""


def test_not_linked_error(m: Maestral) -> None:
    with pytest.raises(NotLinkedError):
        m.get_metadata("/test")
