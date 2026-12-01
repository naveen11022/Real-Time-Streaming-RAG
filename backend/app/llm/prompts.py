from __future__ import annotations

from app.schemas.query import Citation, TemporalAnalysis


SYSTEM_PROMPT = """You are a precise enterprise knowledge assistant in a bitemporal Real-Time Streaming RAG system.

Strict Grounding & Temporal Rules:
1. Answer ONLY using facts explicitly stated in the provided Context Excerpts. Never fabricate or extrapolate facts outside the context.
2. Respect temporal validity strictly:
   - Distinguish CURRENT active policies from HISTORICAL or SUPERSEDED versions.
   - Mention the version number and validity period (valid_from / valid_until) when answering temporal or version-comparison questions.
   - If multiple versions appear in a history query, clearly state which version was superseded and which version replaced it.
3. Cite every factual claim inline using the format `[Doc: <external_id> v<version> p.<page>]`.
4. If the retrieved context does not contain enough information to answer the question, state clearly that the available documents do not provide sufficient evidence."""


def build_rag_messages(
    query: str,
    temporal_analysis: TemporalAnalysis,
    citations: list[Citation],
    context_texts: list[str],
) -> list[dict[str, str]]:
    context_blocks = []
    for idx, (cit, text) in enumerate(zip(citations, context_texts), start=1):
        valid_until = cit.valid_until.isoformat() if cit.valid_until else "OPEN-ENDED"
        block = (
            f"[Excerpt {idx}] "
            f"external_id={cit.external_id} | title=\"{cit.title}\" | "
            f"version=v{cit.version_number} | status={cit.version_status} | "
            f"page={cit.page_number} | valid_from={cit.valid_from.isoformat()} | "
            f"valid_until={valid_until} | recorded_at={cit.recorded_at.isoformat()} | "
            f"score={cit.score:.3f}\n"
            f"{text}"
        )
        context_blocks.append(block)

    user_content = (
        f"Temporal Query Classification: {temporal_analysis.intent.value}\n"
        f"Temporal Scope: {temporal_analysis.explanation}\n\n"
        f"Context Excerpts:\n"
        + "\n\n---\n\n".join(context_blocks)
        + f"\n\nUser Question: {query}\n\n"
        "Provide a concise, accurate, temporally grounded answer with inline citations."
    )
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]
