import os
import secrets

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class SpotifyTokenVault:
    def __init__(self):
        dek_hex = os.getenv("CURRENT_DEK_HEX")
        if not dek_hex:
            raise ValueError("CURRENT_DEK_HEX environment variable is missing.")

        self.key = bytes.fromhex(dek_hex)
        self.aesgcm = AESGCM(self.key)
        self.key_version = int(os.getenv("CURRENT_DEK_VERSION", "1"))

    def encrypt(self, plaintext: str) -> dict:
        iv = secrets.token_bytes(12)
        data = plaintext.encode("utf-8")
        encrypted_payload = self.aesgcm.encrypt(iv, data, None)

        return {
            "ciphertext": encrypted_payload[:-16],
            "iv": iv,
            "auth_tag": encrypted_payload[-16:],
            "version": self.key_version,
        }

    def decrypt(self, ciphertext: bytes, iv: bytes, auth_tag: bytes) -> str:
        payload = ciphertext + auth_tag
        decrypted_data = self.aesgcm.decrypt(iv, payload, None)
        return decrypted_data.decode("utf-8")


token_vault = SpotifyTokenVault()
