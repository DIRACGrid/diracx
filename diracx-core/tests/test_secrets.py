from __future__ import annotations

import base64
import json

import pytest
from cryptography.fernet import Fernet
from joserfc.jwk import KeySet, OKPKey
from pydantic import TypeAdapter, ValidationError
from uuid_utils import uuid7

from diracx.core.settings import FernetKey, TokenSigningKeyStore


def test_token_signing_key(tmp_path):
    keyset = KeySet(
        keys=[
            OKPKey.generate_key(
                parameters={
                    "key_ops": ["sign", "verify"],
                    "alg": "Ed25519",
                    "kid": uuid7().hex,
                }
            )
        ]
    )

    jwks_file = tmp_path / "jwks.json"
    jwks_file.write_text(json.dumps(keyset.as_dict(private=True)))

    adapter = TypeAdapter(TokenSigningKeyStore)

    # Test that we can load a keystore from a file
    assert (
        adapter.validate_python(f"{jwks_file}").jwks.keys[0].kid == keyset.keys[0].kid
    )
    assert (
        adapter.validate_python(f"file://{jwks_file}").jwks.keys[0].kid
        == keyset.keys[0].kid
    )

    # Test with can load the keystore data directly from a JSON string
    assert (
        adapter.validate_python(json.dumps(keyset.as_dict(private=True)))
        .jwks.keys[0]
        .kid
        == keyset.keys[0].kid
    )


def test_fernet_key_valid():
    adapter = TypeAdapter(FernetKey)

    raw_bytes_key = Fernet.generate_key()
    for raw_value in (
        raw_bytes_key,
        raw_bytes_key.decode(),
        base64.urlsafe_b64encode(b"\xfb\xff" * 16).decode(),
    ):
        key = adapter.validate_python(raw_value)
        token = key.fernet.encrypt(b"oauth-state")
        assert key.fernet.decrypt(token) == b"oauth-state"


@pytest.mark.parametrize(
    "raw_bytes",
    [
        pytest.param(b"\xfb" + b"\x00" * 31, id="contains-plus"),
        pytest.param(b"\xff" + b"\x00" * 31, id="contains-slash"),
        pytest.param(b"\xfb\xff" * 16, id="contains-plus-and-slash"),
    ],
)
def test_fernet_key_rejects_standard_base64(raw_bytes: bytes):
    standard_b64_key = base64.b64encode(raw_bytes).decode()
    assert "+" in standard_b64_key or "/" in standard_b64_key

    with pytest.raises(ValueError, match="url-safe base64"):
        FernetKey(standard_b64_key)

    adapter = TypeAdapter(FernetKey)
    with pytest.raises(ValidationError):
        adapter.validate_python(standard_b64_key)


@pytest.mark.parametrize(
    "invalid_key",
    [
        "",
        "not-a-valid-key",
        base64.urlsafe_b64encode(b"too-short").decode(),
    ],
)
def test_fernet_key_rejects_invalid_key(invalid_key: str):
    with pytest.raises(ValueError):
        FernetKey(invalid_key)

    adapter = TypeAdapter(FernetKey)
    with pytest.raises(ValidationError):
        adapter.validate_python(invalid_key)
