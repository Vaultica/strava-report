"""Weather Window Watch — read API."""

from datetime import datetime
from fastapi import FastAPI, Depends, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from auth import verify_api_key
from db import get_windows, get_route_windows, get_routes, get_alerts, get_ride_score, get_route_detail, get_score_trend
from summary import get_conditions_summary
from models import WeatherWindow, RouteSummary, Alert, RideScore, RouteDetail, ConditionsSummary, ScoreTrend

app = FastAPI(title='Weather Window Watch API', version='1.0.0')

app.add_middleware(
    CORSMiddleware,
    allow_origins=['*'],
    allow_methods=['*'],
    allow_headers=['*'],
)


@app.get('/health')
def health():
    return {'status': 'ok'}


@app.get('/windows', response_model=list[WeatherWindow])
def windows(
    days: int = Query(7, ge=1, le=7),
    min_score: float = Query(0, ge=0, le=10),
    start_hour: int = Query(None, ge=0, le=23),
    _: str = Depends(verify_api_key),
):
    return get_windows(days=days, min_score=min_score, start_hour=start_hour)


@app.get('/routes/{route_id}/windows', response_model=list[WeatherWindow])
def route_windows(
    route_id: str,
    day: str = Query(None, pattern=r'^\d{4}-\d{2}-\d{2}$'),
    _: str = Depends(verify_api_key),
):
    return get_route_windows(route_id=route_id, day=day)


@app.get('/routes', response_model=list[RouteSummary])
def routes(
    speed_multiplier: float = Query(1.0, ge=0.5, le=2.0),
    lat: float = Query(None),
    lon: float = Query(None),
    radius_km: float = Query(None, gt=0, le=100),
    _: str = Depends(verify_api_key),
):
    return get_routes(
        speed_multiplier=speed_multiplier,
        lat=lat,
        lon=lon,
        radius_km=radius_km,
    )


@app.get('/routes/{route_id}', response_model=RouteDetail)
def route_detail(
    route_id: str,
    _: str = Depends(verify_api_key),
):
    return get_route_detail(route_id=route_id)


@app.get('/routes/{route_id}/ride_score', response_model=RideScore)
def ride_score(
    route_id: str,
    start_time: datetime = Query(...),
    speed_multiplier: float = Query(1.0, ge=0.5, le=2.0),
    _: str = Depends(verify_api_key),
):
    return get_ride_score(
        route_id=route_id,
        start_time=start_time,
        speed_multiplier=speed_multiplier,
    )


@app.get('/routes/{route_id}/score-trend', response_model=ScoreTrend)
def score_trend(
    route_id: str,
    start_time: datetime = Query(...),
    speed_multiplier: float = Query(1.0, ge=0.5, le=2.0),
    days: int = Query(7, ge=1, le=7),
    _: str = Depends(verify_api_key),
):
    result = get_score_trend(
        route_id=route_id,
        start_time=start_time,
        speed_multiplier=speed_multiplier,
        days=days,
    )
    if 'error' in result:
        raise HTTPException(status_code=404, detail=result['error'])
    return result


@app.get('/routes/{route_id}/conditions_summary', response_model=ConditionsSummary)
def conditions_summary(
    route_id: str,
    start_time: datetime = Query(...),
    speed_multiplier: float = Query(1.0, ge=0.5, le=2.0),
    _: str = Depends(verify_api_key),
):
    return get_conditions_summary(
        route_id=route_id,
        start_time=start_time,
        speed_multiplier=speed_multiplier,
    )


@app.get('/alerts', response_model=list[Alert])
def alerts(_: str = Depends(verify_api_key)):
    return get_alerts()
# WIF weather test
# WIF weather test 2
