"""API key authentication via X-API-Key header."""

import os
from fastapi import Header, HTTPException

API_KEY = os.environ.get('WEATHER_API_KEY', '')


def verify_api_key(x_api_key: str = Header(...)) -> str:
    if not API_KEY:
        raise HTTPException(status_code=500, detail='WEATHER_API_KEY not configured')
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail='Invalid API key')
    return x_api_key
