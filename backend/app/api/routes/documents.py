from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, File, Form, Query, UploadFile, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_document_service, verify_api_key
from app.database.session import get_db_session
from app.schemas.documents import (
    DocumentDeleteResponse,
    DocumentListResponse,
    DocumentResponse,
    DocumentUploadResponse,
    DocumentVersionResponse,
)
from app.services.document_service import DocumentService

router = APIRouter(
    prefix="/documents",
    tags=["Documents"],
    dependencies=[Depends(verify_api_key)],
)


@router.post(
    "/upload",
    response_model=DocumentUploadResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def upload_document(
    file: UploadFile = File(...),
    document_id: str | None = Form(default=None),
    title: str | None = Form(default=None),
    valid_from: datetime | None = Form(default=None),
    valid_until: datetime | None = Form(default=None),
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> DocumentUploadResponse:
    content = await file.read()
    return await service.upload_document(
        session=session,
        filename=file.filename or "document.pdf",
        file_bytes=content,
        external_id=document_id,
        title=title,
        valid_from=valid_from,
        valid_until=valid_until,
    )


@router.get("", response_model=DocumentListResponse)
async def list_documents(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    include_deleted: bool = Query(default=False),
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> DocumentListResponse:
    return await service.list_documents(
        session=session,
        page=page,
        page_size=page_size,
        include_deleted=include_deleted,
    )


@router.get("/{document_id}", response_model=DocumentResponse)
async def get_document(
    document_id: str,
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    return await service.get_document(session=session, identifier=document_id)


@router.get("/{document_id}/versions", response_model=list[DocumentVersionResponse])
async def get_document_versions(
    document_id: str,
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> list[DocumentVersionResponse]:
    return await service.list_versions(session=session, identifier=document_id)


@router.post(
    "/{document_id}/reprocess",
    response_model=DocumentUploadResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def reprocess_document(
    document_id: str,
    version: int | None = Query(default=None, ge=1),
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> DocumentUploadResponse:
    return await service.reprocess_document(
        session=session, identifier=document_id, version_number=version
    )


@router.delete("/{document_id}", response_model=DocumentDeleteResponse)
async def delete_document(
    document_id: str,
    session: AsyncSession = Depends(get_db_session),
    service: DocumentService = Depends(get_document_service),
) -> DocumentDeleteResponse:
    return await service.delete_document(session=session, identifier=document_id)
