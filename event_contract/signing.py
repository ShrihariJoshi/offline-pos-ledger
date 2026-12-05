"""Ed25519 signatures over canonical JSON: Central signs permits, each store edge signs what it consumed."""
import base64

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from event_contract.fingerprint import canonical_json


def private_key(seed: str) -> Ed25519PrivateKey:
    """`seed` is the base64 form of the key's 32 secret bytes."""
    return Ed25519PrivateKey.from_private_bytes(base64.b64decode(seed))


def public_key(raw: str) -> Ed25519PublicKey:
    return Ed25519PublicKey.from_public_bytes(base64.b64decode(raw))


def sign(key: Ed25519PrivateKey, claims: dict) -> str:
    return base64.b64encode(key.sign(canonical_json(claims).encode())).decode()


def verify(key: Ed25519PublicKey, claims: dict, signature: str) -> bool:
    try:
        key.verify(base64.b64decode(signature), canonical_json(claims).encode())
        return True
    except (InvalidSignature, ValueError):
        return False
