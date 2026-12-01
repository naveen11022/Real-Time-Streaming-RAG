from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_monitoring_service, verify_api_key
from app.database.session import get_db_session
from app.schemas.temporal import TemporalCurrentResponse, TemporalTimelineResponse
from app.services.monitoring_service import MonitoringAndTemporalService

router = APIRouter(
    prefix="/temporal",
    tags=["Temporal"],
    dependencies=[Depends(verify_api_key)],
)


@router.get("/history/{document_id}", response_model=TemporalTimelineResponse)
async def get_temporal_history(
    document_id: str,
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> TemporalTimelineResponse:
    return await service.get_temporal_history(session=session, identifier=document_id)


@router.get("/current/{document_id}", response_model=TemporalCurrentResponse)
async def get_temporal_current(
    document_id: str,
    at: datetime | None = Query(default=None),
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> TemporalCurrentResponse:
    return await service.get_temporal_current(
        session=session, identifier=document_id, at_time=at
    )
