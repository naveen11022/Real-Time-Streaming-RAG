from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_monitoring_service, verify_api_key
from app.database.session import get_db_session
from app.schemas.events import (
    IngestionEventListResponse,
    IngestionMetricsResponse,
    ProcessingJobResponse,
)
from app.services.monitoring_service import MonitoringAndTemporalService

router = APIRouter(
    prefix="/ingestion",
    tags=["Ingestion"],
    dependencies=[Depends(verify_api_key)],
)


@router.get("/jobs/{job_id}", response_model=ProcessingJobResponse)
async def get_ingestion_job(
    job_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> ProcessingJobResponse:
    return await service.get_job(session=session, job_id=job_id)


@router.get("/events", response_model=IngestionEventListResponse)
async def list_ingestion_events(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=30, ge=1, le=200),
    status: str | None = Query(default=None),
    document_id: str | None = Query(default=None),
    event_type: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> IngestionEventListResponse:
    return await service.list_events(
        session=session,
        page=page,
        page_size=page_size,
        status=status,
        document_id=document_id,
        event_type=event_type,
    )


@router.get("/metrics", response_model=IngestionMetricsResponse)
async def get_ingestion_metrics(
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> IngestionMetricsResponse:
    return await service.get_metrics(session=session)
