"""Pydantic response models for the weather API."""

from datetime import datetime
from typing import Optional
from pydantic import BaseModel


class WeatherWindow(BaseModel):
    route_id: str
    route_name: Optional[str] = None
    day: str
    slot_start: datetime
    slot_end: datetime
    score: float
    precip_prob: Optional[int] = None
    precip_mm: Optional[float] = None
    wind_kmh: Optional[float] = None
    gust_kmh: Optional[float] = None
    temp_c: Optional[float] = None
    weather_code: Optional[int] = None  # WMO code, slot severity-pick (#95)
    is_day: Optional[int] = None  # 0 if any hour in slot is dark (#95)
    flags: list[str] = []


class RouteSummary(BaseModel):
    route_id: str
    route_name: Optional[str] = None
    source: str
    external_url: Optional[str] = None
    distance_km: Optional[float] = None
    elevation_gain: Optional[float] = None
    start_lat: Optional[float] = None
    start_lng: Optional[float] = None
    type_label: str
    surface_class: str
    predicted_speed_kmh: Optional[float] = None
    speed_confidence: Optional[str] = None
    best_window: Optional[WeatherWindow] = None
    # Simplified route polyline as [[lat, lon], ...] for list-card mini maps (#79).
    geometry: Optional[list[list[float]]] = None


class Alert(BaseModel):
    alert_id: str
    route_id: str
    rule_id: str
    slot_start: datetime
    score: float
    created_at: datetime
    notified_at: Optional[datetime] = None


class SegmentScore(BaseModel):
    segment_index: int
    arrival_time: str
    forecast_time: str
    score: float
    temp_c: Optional[float] = None
    precip_prob: Optional[int] = None
    precip_mm: Optional[float] = None
    wind_kmh: Optional[float] = None
    wind_direction: Optional[float] = None
    travel_bearing: Optional[float] = None
    relative_wind_angle: Optional[float] = None
    relative_wind: Optional[str] = None
    gust_kmh: Optional[float] = None
    weather_code: Optional[int] = None
    is_day: Optional[int] = None


class RideScore(BaseModel):
    route_id: str
    start_time: str
    total_duration_hours: float
    predicted_speed_kmh: float
    speed_confidence: Optional[str] = None
    overall_score: float
    segments: list[SegmentScore]


class ConditionsSummary(BaseModel):
    summary: Optional[str] = None


class ScoreTrendPoint(BaseModel):
    ingested_at: datetime
    overall_score: float
    segment_count: int


class ScoreTrendExclusion(BaseModel):
    ingested_at: datetime
    reason: str


class ScoreTrend(BaseModel):
    route_id: str
    start_time: datetime
    as_of: datetime
    speed_multiplier: float
    coverage_status: str
    points: list[ScoreTrendPoint]
    exclusions: list[ScoreTrendExclusion]


class RoutePoint(BaseModel):
    lat: float
    lon: float
    elevation: Optional[float] = None


class RouteDetail(BaseModel):
    route_id: str
    name: str
    description: Optional[str] = None
    points: list[RoutePoint]
