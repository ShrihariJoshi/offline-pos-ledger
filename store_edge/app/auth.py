import hmac

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import TERMINAL_TOKENS

bearer = HTTPBearer()


def authenticated_terminal(credentials: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
    provided = credentials.credentials.encode()
    for token, terminal_id in TERMINAL_TOKENS.items():
        if hmac.compare_digest(provided, token.encode()):
            return terminal_id
    raise HTTPException(401, "unknown terminal token")
