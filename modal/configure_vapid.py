"""Generate a Web Push VAPID pair and store only the private key in Modal."""
from __future__ import annotations

import base64
import os
import sys

import modal
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec


def b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


key = ec.generate_private_key(ec.SECP256R1())
private_der = key.private_bytes(
    encoding=serialization.Encoding.DER,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption(),
)
public = key.public_key().public_numbers()
public_bytes = b"\x04" + public.x.to_bytes(32, "big") + public.y.to_bytes(32, "big")
public_key = b64url(public_bytes)

try:
    secret = modal.Secret.from_name(
        "pinky-signals-monitor",
        environment_name=os.environ.get("MODAL_ENVIRONMENT", "main"),
    )
    secret.update({"VAPID_PRIVATE_KEY": b64url(private_der)})
except Exception:
    print("Modal Secret update failed. No key material was written to logs.", file=sys.stderr)
    raise SystemExit(1)

# GitHub Actions captures this public value for the following deployment step.
print(f"public_key={public_key}")
