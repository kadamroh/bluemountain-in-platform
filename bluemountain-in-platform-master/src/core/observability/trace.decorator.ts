import { context, trace, SpanStatusCode, propagation, Span } from '@opentelemetry/api';

export function Traceable(operationName?: string) {
    return function (
        target: any,
        propertyKey: string,
        descriptor: PropertyDescriptor,
    ) {
        const originalMethod = descriptor.value;

        descriptor.value = async function (...args: any[]) {
            const tracer = trace.getTracer('platform-sdk-decorator');

            // 1. Extract context from either HTTP or ASB
            const carrier = extractCarrier(args);
            const activeContext = carrier
                ? propagation.extract(context.active(), carrier)
                : context.active();

            const spanName = operationName || `${target.constructor.name}.${propertyKey}`;

            return tracer.startActiveSpan(spanName, {}, activeContext, async (span: Span) => {
                try {
                    // Set standard OTel attributes
                    span.setAttribute('code.function', propertyKey);
                    span.setAttribute('code.namespace', target.constructor.name);

                    const result = await originalMethod.apply(this, args);

                    // Optional: return trace metadata to the caller
                    if (result && typeof result === 'object' && !Array.isArray(result)) {
                        result._telemetry = {
                            traceId: span.spanContext().traceId,
                            spanId: span.spanContext().spanId
                        };
                    }

                    return result;
                } catch (error: any) {
                    span.recordException(error);
                    span.setStatus({
                        code: SpanStatusCode.ERROR,
                        message: error.message || 'Internal Error',
                    });
                    throw error; // Re-throw so ServiceBus.abandonMessage can catch it
                } finally {
                    span.end();
                }
            });
        };

        return descriptor;
    };
}

/**
 * Utility to find trace metadata in different transport objects
 */
function extractCarrier(args: any[]): Record<string, string> | null {
    for (const arg of args) {
        if (!arg) continue;

        // Pattern 1: HTTP Request (Express/NestJS)
        if (arg.headers && typeof arg.headers === 'object') {
            return arg.headers;
        }

        // Pattern 2: Azure Service Bus Message
        if (arg.applicationProperties) {
            const properties = arg.applicationProperties;
            const carrier: Record<string, string> = {};
            // Convert all properties to strings for OTel extraction
            for (const key in properties) {
                if (properties[key] != null) {
                    carrier[key] = String(properties[key]);
                }
            }
            return carrier;
        }
    }
    return null;
}