from __future__ import annotations

from fastapi import APIRouter, Depends
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_retrieval_engine, verify_api_key
from app.database.session import get_db_session
from app.retrieval.engine import RAGRetrievalEngine
from app.schemas.query import QueryRequest, QueryResponse

router = APIRouter(
    tags=["Query"],
    dependencies=[Depends(verify_api_key)],
)


@router.post("/query", response_model=QueryResponse)
async def query_knowledge_base(
    body: QueryRequest,
    session: AsyncSession = Depends(get_db_session),
    engine: RAGRetrievalEngine = Depends(get_retrieval_engine),
) -> QueryResponse:
    return await engine.query(session=session, req=body)


@router.post("/query/stream")
async def stream_query_knowledge_base(
    body: QueryRequest,
    session: AsyncSession = Depends(get_db_session),
    engine: RAGRetrievalEngine = Depends(get_retrieval_engine),
) -> StreamingResponse:
    return StreamingResponse(
        engine.stream_query(session=session, req=body),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
