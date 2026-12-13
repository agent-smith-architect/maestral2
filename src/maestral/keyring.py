"""
This module is responsible for authorization and token store in the system keyring.
"""

from __future__ import annotations

# system imports
import os
from threading import RLock

import keyring.backends
import keyring.backends.kwallet
import keyring.backends.macOS
import keyring.backends.SecretService
import keyrings.alt.file

# external imports
import requests
from keyring.backend import KeyringBackend
from keyring.core import load_keyring
from keyring.errors import InitError, KeyringLocked, PasswordDeleteError

from .cli import output

# local imports
from .config import MaestralConfig
from .exceptions import KeyringAccessError
from .logging import scoped_logger
from .utils import exc_info_tuple

__all__ = ["CredentialStorage"]


supported_keyring_backends = (
    keyring.backends.macOS.Keyring,
    keyring.backends.SecretService.Keyring,
    keyring.backends.kwallet.DBusKeyring,
    keyring.backends.kwallet.DBusKeyringKWallet4,
    keyrings.alt.file.PlaintextKeyring,
)

CONNECTION_ERRORS = (
    requests.exceptions.Timeout,
    requests.exceptions.RetryError,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ConnectionError,
    ConnectionError,
)


class CredentialStorage:
    """Provides a threadsafe interface to store credentials in a system keyring

    CredentialStorage provides token store in the preferred system keyring. Supported
    keyring backends are, in order of preference:

        * macOS Keychain
        * Any keyring implementing the SecretService Dbus specification
        * KWallet
        * Plain text storage

    .. note:: Once the token has been stored with a keyring backend, that backend will
        be saved in the config file and remembered until deleting the credentials.

    .. warning:: Unlike macOS Keychain, Gnome Keyring and KWallet do not support
        app-specific access to passwords. If the user unlocks those keyrings, we and any
        other application in the same user session get access to *all* saved passwords.

    :param config_name: Name of maestral config.
    """

    _lock = RLock()

    def __init__(self, config_name: str) -> None:
        self._config_name = config_name
        self._logger = scoped_logger(__name__, config_name)

        self._conf = MaestralConfig(config_name)

        # defer keyring access until token requested by user
        self._token: str | None = None
        self._loaded = False
        self._keyring = self._keyring_from_config()

    @property
    def keyring(self) -> KeyringBackend | None:
        """
        The keyring backend currently being used to store auth tokens. Will be None if
        we are not linked.
        """
        return self._keyring

    def set_keyring_backend(self, ring: KeyringBackend | None) -> None:
        """
        Enforce usage of a particular keyring backend. If not called, the best backend
        will be selected depending on the platform. Do not change backends after saving
        credentials.

        :param ring: Keyring backend to use.
        """
        if not ring:
            self._conf.set("auth", "keyring", "automatic")
        else:
            self._conf.set(
                "auth",
                "keyring",
                f"{ring.__class__.__module__}.{ring.__class__.__name__}",
            )

        self._keyring = ring

    def _keyring_from_config(self) -> KeyringBackend | None:
        """Initialise keyring specified in config."""
        keyring_class: str = self._conf.get("auth", "keyring").strip()

        if keyring_class == "automatic":
            return None

        try:
            return load_keyring(keyring_class)
        except Exception as exc:
            # Bomb out with an exception.

            title = f"Cannot load keyring {keyring_class}"
            message = "Please relink Maestral to get a new access token."
            new_exc = KeyringAccessError(title, message).with_traceback(
                exc.__traceback__
            )
            raise new_exc

    def _best_keyring_backend(self) -> KeyringBackend:
        """Find and initialise the most secure of the available and supported keyring
        backends.
        """
        import keyring.backends

        # Get preferred keyring backends for platform.
        available_rings = keyring.backend.get_all_keyring()
        supported_rings = [
            k for k in available_rings if isinstance(k, supported_keyring_backends)
        ]

        ring = max(supported_rings, key=lambda x: x.priority)

        return ring

    def _get_accessor(self, account_id: str) -> str:
        return f"config:{self._config_name}:{account_id}"

    @property
    def loaded(self) -> bool:
        """Whether we have already loaded the credentials. This will be true after
        calling :meth:`load_creds` or accessing the any of the auth credentials through
        instance properties."""
        return self._loaded

    @property
    def token(self) -> str | None:
        """The saved token (read only). This call will block until the keyring is
        unlocked."""
        with self._lock:
            if not self._loaded:
                self.load_creds()
            return self._token

    @property
    def account_id(self) -> str | None:
        """The saved account id (read only)."""
        with self._lock:
            return self._conf.get("auth", "account_id") or None

    def load_creds(self) -> None:
        """
        Loads auth token from system keyring. This will be called automatically when
        accessing the :attr:`token` property. This call will block until the keyring is
        unlocked or unlocking is declined by the user.

        :raises KeyringAccessError: if the system keyring is locked or otherwise cannot
            be accessed (for example if the app bundle signature has been invalidated).
        """
        if not (self.keyring and self.account_id):
            return

        self._logger.debug(f"Using keyring: {self.keyring}")

        accessor = self._get_accessor(self.account_id)

        try:
            token = self.keyring.get_password("Maestral", accessor)
        except (KeyringLocked, InitError):
            title = "Could not load auth token"
            msg = (
                f"{self.keyring.name} is locked. Please unlock the keyring "
                "and try again."
            )
            new_exc = KeyringAccessError(title, msg)
            self._logger.error(title, exc_info=exc_info_tuple(new_exc))
            raise new_exc
        except Exception as e:
            title = "Could not load auth token"
            new_exc = KeyringAccessError(title, e.args[0])
            self._logger.error(title, exc_info=exc_info_tuple(new_exc))
            raise new_exc

        if token:
            self._token = token
            self._loaded = True

    def save_creds(
        self,
        account_id: str,
        token: str,
        *,
        allow_plaintext_fallback: bool = False,
    ) -> None:
        """
        Saves the auth token to the configured or best available system keyring.

        Refuses to silently downgrade a locked or failing secure keyring to plain-text
        storage unless ``allow_plaintext_fallback=True`` or the
        ``MAESTRAL_ALLOW_PLAINTEXT_KEYRING=1`` environment opt-in is set. Existing
        profiles explicitly configured to use ``PlaintextKeyring`` continue to work.

        :param account_id: The account ID.
        :param token: The access token.
        :param allow_plaintext_fallback: Explicitly allow falling back to plain-text
            storage if the secure keyring cannot be accessed or none is available.
        :raises KeyringAccessError: if the keyring cannot be accessed and plain-text
            fallback was not explicitly enabled.
        """
        plaintext_opt_in = (
            allow_plaintext_fallback
            or os.environ.get("MAESTRAL_ALLOW_PLAINTEXT_KEYRING") == "1"
        )

        with self._lock:
            explicit_backend = self._keyring is not None
            if self._keyring:
                keyring = self._keyring
            else:
                keyring = self._best_keyring_backend()

            if (
                isinstance(keyring, keyrings.alt.file.PlaintextKeyring)
                and not explicit_backend
                and not plaintext_opt_in
            ):
                title = "No secure system keyring available"
                msg = (
                    "Refusing to store credentials in plain text without explicit "
                    "opt-in. Configure a system keyring, call "
                    "set_keyring_backend(PlaintextKeyring()), or set "
                    "MAESTRAL_ALLOW_PLAINTEXT_KEYRING=1."
                )
                exc = KeyringAccessError(title, msg)
                self._logger.error(title, exc_info=exc_info_tuple(exc))
                raise exc

            accessor = self._get_accessor(account_id)
            prev_keyring = self._keyring
            prev_keyring_conf = self._conf.get("auth", "keyring")
            prev_account_id = self._conf.get("auth", "account_id")

            def _snapshot_and_write(target_keyring: KeyringBackend) -> str | None:
                # Snapshot the exact previous credential before writing so we never
                # confuse an unreadable backend with an absent credential on rollback.
                prev_token = target_keyring.get_password("Maestral", accessor)
                target_keyring.set_password("Maestral", accessor, token)
                return prev_token

            def _save_to_plaintext_fallback() -> tuple[KeyringBackend, str | None]:
                fallback = keyrings.alt.file.PlaintextKeyring()
                try:
                    prev_token = _snapshot_and_write(fallback)
                except Exception as fallback_err:
                    title = "Could not save auth token"
                    detail = str(fallback_err) or type(fallback_err).__name__
                    new_exc = KeyringAccessError(title, detail)
                    self._logger.error(title, exc_info=exc_info_tuple(new_exc))
                    raise new_exc from fallback_err
                return fallback, prev_token

            try:
                prev_stored_token = _snapshot_and_write(keyring)
            except (KeyringLocked, InitError) as err:
                if not plaintext_opt_in or isinstance(
                    keyring, keyrings.alt.file.PlaintextKeyring
                ):
                    title = "Could not save auth token"
                    msg = (
                        f"{keyring.name} is locked or unavailable. Please unlock the "
                        "keyring and try again, or explicitly opt into plain-text "
                        "storage."
                    )
                    new_exc = KeyringAccessError(title, msg)
                    self._logger.error(title, exc_info=exc_info_tuple(new_exc))
                    raise new_exc from err
                keyring, prev_stored_token = _save_to_plaintext_fallback()
            except Exception as err:
                is_unavailable_secret_service = (
                    err.__class__.__name__ == "SecretServiceNotAvailableException"
                )
                if (
                    is_unavailable_secret_service
                    and plaintext_opt_in
                    and not isinstance(keyring, keyrings.alt.file.PlaintextKeyring)
                ):
                    keyring, prev_stored_token = _save_to_plaintext_fallback()
                else:
                    title = "Could not save auth token"
                    detail = str(err) or type(err).__name__
                    new_exc = KeyringAccessError(title, detail)
                    self._logger.error(title, exc_info=exc_info_tuple(new_exc))
                    raise new_exc from err

            if isinstance(keyring, keyrings.alt.file.PlaintextKeyring):
                try:
                    os.chmod(keyring.file_path, 0o600)
                except OSError:
                    pass

            try:
                self._conf.set_many(
                    [
                        (
                            "auth",
                            "keyring",
                            f"{keyring.__class__.__module__}.{keyring.__class__.__name__}",
                        ),
                        ("auth", "account_id", account_id),
                    ]
                )
                self._keyring = keyring
            except Exception:
                # Compensate backend credential write so partial config-save failure
                # never strands a new token in the keyring.
                try:
                    if prev_stored_token is not None:
                        keyring.set_password("Maestral", accessor, prev_stored_token)
                    else:
                        keyring.delete_password("Maestral", accessor)
                except Exception:
                    pass
                self._keyring = prev_keyring
                try:
                    self._conf.set_many(
                        [
                            ("auth", "keyring", prev_keyring_conf),
                            ("auth", "account_id", prev_account_id),
                        ]
                    )
                except Exception:
                    pass
                raise

            self._token = token
            self._loaded = True

            if isinstance(keyring, keyrings.alt.file.PlaintextKeyring):
                output.warn("No keyring found, credentials stored in plain text")

            output.ok("Credentials written")

    def delete_creds(self) -> None:
        """
        Deletes auth token from system keyring.

        :raises KeyringAccessError: if the system keyring is locked or otherwise cannot
            be accessed (for example if the app bundle signature has been invalidated).
        """
        with self._lock:
            if self.keyring and self.account_id:
                accessor = self._get_accessor(self.account_id)

                try:
                    self.keyring.delete_password("Maestral", accessor)
                except (KeyringLocked, InitError):
                    title = "Could not delete auth token"
                    msg = (
                        f"{self.keyring.name} is locked. Please unlock the keyring "
                        "and try again."
                    )
                    exc = KeyringAccessError(title, msg)
                    self._logger.error(title, exc_info=exc_info_tuple(exc))
                    raise exc
                except PasswordDeleteError as exc:
                    # password does not exist in keyring
                    self._logger.info(exc.args[0])
                except Exception as e:
                    title = "Could not delete auth token"
                    new_exc = KeyringAccessError(title, e.args[0])
                    self._logger.error(title, exc_info=exc_info_tuple(new_exc))
                    raise new_exc
                else:
                    output.ok("Credentials removed")

            self.set_keyring_backend(None)

            self._conf.set("auth", "account_id", "")
            self._conf.set("auth", "token_access_type", "")
            self._token = None
            self._loaded = False

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}(config={self._config_name!r})>"
