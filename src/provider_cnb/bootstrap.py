"""Signed, encrypted CNB bootstrap payload; no token in build variables or logs."""
from __future__ import annotations

import base64
import hmac
import json
import os
import re
from dataclasses import dataclass

from cryptography.exceptions import InvalidSignature, InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from runnermeld_provider_base.runner import parameters

DOMAIN = b"RunnerMeld CNB bootstrap v1\0"
ENVELOPE_LIMIT = 1024
TAG = re.compile(r"[a-zA-Z0-9_-]{1,200}")
OAEP = padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=DOMAIN)


@dataclass(frozen=True)
class Binding:
    repo: str
    revision: str
    build: str
    pipeline: str
    resource: str
    operation: str

    def context(self, target) -> bytes:
        if (not isinstance(self.repo, str)
                or not re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+", self.repo)
                or any(part in {".", ".."} for part in self.repo.split("/"))
                or not isinstance(self.revision, str) or not re.fullmatch(r"[0-9a-f]{40}", self.revision)
                or any(not isinstance(v, str) or not TAG.fullmatch(v) for v in (self.build, self.pipeline))
                or not isinstance(self.resource, str) or not re.fullmatch(r"cnb-[0-9a-f]{32}", self.resource)
                or not isinstance(self.operation, str) or not 0 < len(self.operation) <= 160):
            raise ValueError("Invalid CNB bootstrap binding")
        normal = parameters(target)
        if not normal["url"].startswith("https://"):
            raise ValueError("CNB requires a HTTPS Runner endpoint")
        fields = [self.repo, self.revision, self.build, self.pipeline, self.resource, self.operation, normal]
        return DOMAIN + json.dumps(fields, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode("ascii")

    def annotation(self, lane: str) -> str:
        if not re.fullmatch(r"cnb-[0-9a-f]{32}", self.resource) or lane not in {"bootstrap", "command", "fact"}:
            raise ValueError("Invalid CNB mailbox identity")
        return "rm-" + self.resource[4:] + "-" + lane


def controller_key(api_token: str, resource: str, operation: str) -> ed25519.Ed25519PrivateKey:
    if not api_token:
        raise ValueError("CNB controller is not configured")
    body = json.dumps([resource, operation], ensure_ascii=True, separators=(",", ":")).encode("ascii")
    return ed25519.Ed25519PrivateKey.from_private_bytes(hmac.digest(api_token.encode(), DOMAIN + body, "sha256"))


def session_key(api_token: str, binding: Binding, target) -> bytes:
    if not api_token:
        raise ValueError("CNB controller is not configured")
    return hmac.digest(api_token.encode(), b"RunnerMeld CNB session v1\0" + binding.context(target), "sha256")


def validate_token(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._~-]{1,256}", value):
        raise ValueError("Invalid CNB Runner registration credential")
    return value


def seal(public_der: bytes, signer, *, binding: Binding, target, token: str, control_key: bytes) -> str:
    """Encrypt to the exact pipeline key and authenticate both payload and binding."""
    context = binding.context(target)
    key = serialization.load_der_public_key(public_der)
    if not isinstance(key, rsa.RSAPublicKey) or key.key_size != 2048 or key.public_numbers().e != 65537:
        raise ValueError("Expected the CNB pipeline's RSA-2048 key")
    if not isinstance(control_key, bytes) or len(control_key) != 32:
        raise ValueError("Expected a 32-byte control key")
    secret = control_key + validate_token(token).encode("ascii")
    content_key, nonce = AESGCM.generate_key(bit_length=256), os.urandom(12)
    data = key.encrypt(content_key, OAEP) + nonce + AESGCM(content_key).encrypt(nonce, secret, context)
    wire = base64.b64encode(signer.sign(context + data) + data).decode("ascii")
    if len(wire) > ENVELOPE_LIMIT:
        raise ValueError("CNB bootstrap exceeds annotation size")
    return wire


def unseal(wire: str, private_pem: bytes, controller_public: bytes, *, binding: Binding, target) -> tuple[str, bytes]:
    context = binding.context(target)
    if not isinstance(wire, str) or not 0 < len(wire) <= ENVELOPE_LIMIT:
        raise ValueError("Invalid CNB bootstrap envelope")
    try:
        raw = base64.b64decode(wire, validate=True)
        if not 381 <= len(raw) <= 636:
            raise ValueError
        signature, data = raw[:64], raw[64:]
        # Verify authenticity before invoking private-key decryption.
        ed25519.Ed25519PublicKey.from_public_bytes(controller_public).verify(signature, context + data)
        key = serialization.load_pem_private_key(private_pem, password=None)
        if not isinstance(key, rsa.RSAPrivateKey) or key.key_size != 2048:
            raise ValueError
        clear = AESGCM(key.decrypt(data[:256], OAEP)).decrypt(data[256:268], data[268:], context)
        if not 33 <= len(clear) <= 288:
            raise ValueError
        return validate_token(clear[32:].decode("ascii")), clear[:32]
    except (ValueError, InvalidSignature, InvalidTag):
        raise ValueError("CNB bootstrap could not be verified") from None
