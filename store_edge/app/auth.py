from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import TERMINAL_TOKENS

bearer = HTTPBearer()


def authenticated_terminal(credentials: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
    terminal_id = TERMINAL_TOKENS.get(credentials.credentials)
    if terminal_id is None:
        raise HTTPException(401, "unknown terminal token")
    return terminal_id
