import os
from hmac import compare_digest

from fastapi import HTTPException, Request


def secret(name: str) -> str:
    value = os.environ.get(name, "")
    if len(value) < 24 or any(not 33 <= ord(char) <= 126 for char in value):
        raise RuntimeError(f"{name} must contain at least 24 printable ASCII characters")
    return value


def authorize(request: Request, token: str) -> None:
    header = request.headers.get("authorization", "")
    if not compare_digest(header.encode(), f"Bearer {token}".encode()):
        raise HTTPException(401, "Требуется токен доступа", headers={"WWW-Authenticate": "Bearer"})
