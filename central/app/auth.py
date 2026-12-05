import hmac

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import OPERATOR_TOKEN, STORE_TOKENS

bearer = HTTPBearer()


def authenticated_store(credentials: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
    provided = credentials.credentials.encode()
    for token, store_id in STORE_TOKENS.items():
        if hmac.compare_digest(provided, token.encode()):
            return store_id
    raise HTTPException(401, "unknown store token")


def authenticated_operator(credentials: HTTPAuthorizationCredentials = Depends(bearer)) -> None:
    if not OPERATOR_TOKEN or not hmac.compare_digest(credentials.credentials.encode(), OPERATOR_TOKEN.encode()):
        raise HTTPException(401, "unknown operator token")
