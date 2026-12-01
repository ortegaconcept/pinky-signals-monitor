"""Generate Web Push VAPID keys for the admin public-key field and Modal Secret."""
import base64
import os
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

key = ec.generate_private_key(ec.SECP256R1())
private_der = key.private_bytes(
    encoding=serialization.Encoding.DER,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption(),
)
public = key.public_key().public_numbers()
public_bytes = b"\x04" + public.x.to_bytes(32, "big") + public.y.to_bytes(32, "big")
b64url = lambda value: base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")
private_pem = key.private_bytes(
    encoding=serialization.Encoding.PEM,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption(),
)
private_path = Path(__file__).with_name("vapid_private.pem")
private_path.write_bytes(private_pem)
os.chmod(private_path, 0o600)
print("Set this in the Pinky Signals admin settings (public key):")
print(b64url(public_bytes))
print("\nSet this in the Modal Secret named pinky-signals-monitor (private key):")
print(b64url(private_der))
print("\nPrivate PEM backup saved with owner-only permissions at:", private_path)
