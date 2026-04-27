import { NodeSDK, tracing } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME } from '@opentelemetry/semantic-conventions';
import { getNodeAutoInstrumentations } from '@opentelemetry/auto-instrumentations-node';

const otlpEndpoint =
    process.env.OTEL_EXPORTER_OTLP_ENDPOINT ||
    'http://tempo.platform.svc.cluster.local:4318/v1/traces';

class Telemetry {
    private sdk: NodeSDK;
    constructor(
        private serviceName: string,
    ) {
        this.sdk = new NodeSDK({
            resource: resourceFromAttributes({
                [ATTR_SERVICE_NAME]: this.serviceName,
                'service.version': process.env.SERVICE_VERSION || '1.0.0',
                'deployment.environment': process.env.NODE_ENV || 'dev'
            }),
            traceExporter: new OTLPTraceExporter({
                url: otlpEndpoint,
            }),
            //traceExporter: new tracing.ConsoleSpanExporter(),
            instrumentations: [getNodeAutoInstrumentations()],
        });
    }

    async init() {
        await this.sdk.start();
    }

    async shutdown() {
        try {
            await this.sdk.shutdown();
            console.log('Telemetry shutdown completed');
        } catch (err) {
            console.error('Error shutting down telemetry', err);
        }
    }
}

export default Telemetry
