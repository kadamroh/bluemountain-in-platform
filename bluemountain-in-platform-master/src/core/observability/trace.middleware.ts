import { logger } from "@core/logger";
import { context, propagation, SpanStatusCode, trace } from "@opentelemetry/api";

export const tracingMiddleware: any = (req: any, res: any, next: any) => {
    const tracer = trace.getTracer("platform-sdk");

    const extractedCtx = propagation.extract(context.active(), req.headers);

    const span = tracer.startSpan(
        `${req.method} ${req.originalUrl || req.url}`,
        {
            attributes: {
                "http.method": req.method,
                "http.route": req.path,
                "http.user_agent": req.headers["user-agent"] || "",
            },
        },
        extractedCtx
    );

    logger.info(`Incoming request, ${JSON.stringify({
        traceId: span.spanContext().traceId,
        "http.method": req.method,
        "http.route": req.path,
        "http.user_agent": req.headers["user-agent"] || "",
        "http.headers": req.headers,
        "http.body": req.body || ''
    })}`);

    const ctxWithSpan = trace.setSpan(extractedCtx, span);

    // inject trace header
    const carrier: Record<string, string> = {};
    propagation.inject(ctxWithSpan, carrier);

    if (carrier.traceparent) {
        res.setHeader("traceparent", carrier.traceparent);
    }

    // attach trace info to request
    (req as any).traceInfo = {
        traceId: span.spanContext().traceId,
        spanId: span.spanContext().spanId,
        traceparent: carrier.traceparent,
    };

    const endSpan = () => {
        span.setAttribute("http.status_code", res.statusCode);

        if (res.statusCode >= 500) {
            span.setStatus({ code: SpanStatusCode.ERROR });
        }
        logger.info(`Requested completed, ${JSON.stringify({
            traceId: span.spanContext().traceId,
            message: "request completed"
        })}`)
        span.end();
    };

    res.on("finish", endSpan);
    res.on("close", endSpan); // important fallback

    context.with(ctxWithSpan, () => next());
};