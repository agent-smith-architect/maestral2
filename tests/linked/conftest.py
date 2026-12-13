import logging
import os

import pytest

from maestral.client import DropboxClient
from maestral.config import remove_configuration
from maestral.exceptions import DropboxAuthError
from maestral.keyring import CredentialStorage

from .lock import DropboxTestLock

fsevents_logger = logging.getLogger("fsevents")
fsevents_logger.setLevel(logging.DEBUG)


LOCK_PATH = "/test.lock"
DESTRUCTIVE_OPT_IN_ENV = "MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE"
EXPECTED_ACCOUNT_ID_ENV = "MAESTRAL_LINKED_TEST_ACCOUNT_ID"


def require_verified_test_account(client: DropboxClient) -> str:
    """
    Requires explicit destructive-test opt-in and verifies the linked account matches
    ``MAESTRAL_LINKED_TEST_ACCOUNT_ID`` before any destructive test operations run.
    """
    if os.environ.get(DESTRUCTIVE_OPT_IN_ENV) != "1":
        raise RuntimeError(
            f"Refusing to run destructive linked tests without {DESTRUCTIVE_OPT_IN_ENV}=1."
        )

    expected_account_id = (os.environ.get(EXPECTED_ACCOUNT_ID_ENV) or "").strip()
    if not expected_account_id:
        raise RuntimeError(
            f"Refusing to run destructive linked tests without {EXPECTED_ACCOUNT_ID_ENV} "
            "set to the dedicated test account ID."
        )

    actual_account_id = client.get_account_info().account_id
    if actual_account_id != expected_account_id:
        raise RuntimeError(
            "Refusing to run destructive linked tests: authenticated account "
            f"{actual_account_id!r} does not match {EXPECTED_ACCOUNT_ID_ENV}={expected_account_id!r}."
        )

    return actual_account_id


@pytest.fixture(scope="session", autouse=True)
def test_lock():
    """
    Returns a Dropbox client instance linked to a verified dedicated test account.

    Acquires a lock on the account for the duration of the test session.
    """
    if os.environ.get(DESTRUCTIVE_OPT_IN_ENV) != "1":
        pytest.fail(
            f"Refusing to run destructive linked tests without {DESTRUCTIVE_OPT_IN_ENV}=1."
        )
    if not (os.environ.get(EXPECTED_ACCOUNT_ID_ENV) or "").strip():
        pytest.fail(
            f"Refusing to run destructive linked tests without {EXPECTED_ACCOUNT_ID_ENV}."
        )

    config_name = "test-lock-config"

    cred_storage = CredentialStorage(config_name)
    c = DropboxClient(config_name, cred_storage)

    access_token = os.environ.get("DROPBOX_ACCESS_TOKEN")
    refresh_token = os.environ.get("DROPBOX_REFRESH_TOKEN")
    res = c.link(refresh_token=refresh_token, access_token=access_token)

    if res == 1:
        raise DropboxAuthError("Invalid token")
    elif res == 2:
        raise ConnectionError("Could not connect to Dropbox")
    elif res > 0:
        raise RuntimeError(f"[error {res}] linking failed")

    try:
        require_verified_test_account(c)
    except Exception:
        remove_configuration(config_name)
        cred_storage.delete_creds()
        raise

    lock = DropboxTestLock(c, LOCK_PATH)
    if not lock.acquire():
        raise TimeoutError("Could not acquire test lock")

    yield lock

    remove_configuration(config_name)
    lock.release()
    cred_storage.delete_creds()
