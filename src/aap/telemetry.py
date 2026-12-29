"""OpenTelemetry tracing; spans are exported only when OTEL_EXPORTER_OTLP_ENDPOINT is set.

One trace per BagWorkflow run. The trace id is derived from (workflow_id, run_id), so every activity of
the run (graph nodes, evaluation, commit) shares it without carrying context through workflow history,
and model calls continue it at the LiteLLM proxy through the W3C `traceparent` header. The root span is
virtual (never exported); the result record stores `trace_id` so a ledger row leads to its trace.
"""

from __future__ import annotations

import hashlib
import os

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags
from temporalio import activity
from temporalio.worker import ActivityInboundInterceptor, ExecuteActivityInput, Interceptor

_configured = False


def setup_tracing(service_name: str) -> None:
    global _configured
    if _configured or not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    _configured = True


def shutdown() -> None:
    """Flush spans still buffered in the batch processor."""
    provider = trace.get_tracer_provider()
    if hasattr(provider, "shutdown"):
        provider.shutdown()


def tracer(name: str) -> trace.Tracer:
    return trace.get_tracer(name)


def _digest(workflow_id: str, run_id: str) -> bytes:
    return hashlib.sha256(f"{workflow_id}/{run_id}".encode()).digest()


def trace_id(workflow_id: str, run_id: str) -> str:
    """Trace id (32 hex chars) of a workflow run; pure, so workflow code may call it."""
    return _digest(workflow_id, run_id)[:16].hex()


def run_context(workflow_id: str, run_id: str) -> Context:
    """Context whose current span is the run's virtual root span."""
    d = _digest(workflow_id, run_id)
    root = SpanContext(trace_id=int.from_bytes(d[:16], "big"), span_id=int.from_bytes(d[16:24], "big") or 1,
                       is_remote=True, trace_flags=TraceFlags(TraceFlags.SAMPLED))
    return trace.set_span_in_context(NonRecordingSpan(root))


class _ActivityInbound(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput):
        info = activity.info()
        parent = run_context(info.workflow_id, info.workflow_run_id) if info.workflow_id else None
        attrs = {"temporal.workflow_id": info.workflow_id or "", "temporal.run_id": info.workflow_run_id or "",
                 "temporal.activity_type": info.activity_type, "temporal.attempt": info.attempt}
        with tracer("aap.worker").start_as_current_span(f"activity:{info.activity_type}", context=parent,
                                                        attributes=attrs):
            return await super().execute_activity(input)


class ActivityTracing(Interceptor):
    """Worker interceptor: one span per activity attempt, parented to the workflow run's trace."""

    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _ActivityInbound(next)
