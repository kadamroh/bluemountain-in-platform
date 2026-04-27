import pino from "pino";
import { getTraceContext } from "@core/observability/context";
type LogLevel = 'info' | 'error' | 'warn' | 'debug';

const lokiHost =
    process.env.LOKI_HOST ||
    process.env.LOKI_URL ||
    "http://loki.platform.svc.cluster.local:3100";

export const pinoLogger = pino({
    timestamp: pino.stdTimeFunctions.isoTime,
    level: process.env.LOG_LEVEL || 'info',
    transport: {
        target: "pino-loki",
        options: {
            host: lokiHost,
            labels: { service: "platform-sdk" },
            colorize: process.env.NODE_ENV !== 'production',
        },
    }
});


function log(level: LogLevel, message: string, ...meta: any[]) {
    const traceContext = getTraceContext();

    const mergedMeta = meta.reduce((acc, item) => {
        if (item instanceof Error) {
            return {
                ...acc,
                error: {
                    message: item.message,
                    stack: item.stack,
                    name: item.name
                }
            };
        }
        if (Array.isArray(item)) return acc;
        if (typeof item === "object" && item !== null) {
            for (const key in item) {
                if (acc[key]) {
                    acc[`meta_${key}`] = item[key];
                } else {
                    acc[key] = item[key];
                }
            }
        }
        return acc;
    }, {});

    const logEntry = {
        ...traceContext,
        module: process.env.SERVICE_NAME || process.env.SERVICENAME || 'unknown',
        ...mergedMeta,
    };

    pinoLogger[level](logEntry, message);
}

export const logger = {
    info: (msg: string, meta?: any) => log('info', msg, meta),
    error: (msg: string, meta?: any) => log('error', msg, meta),
    warn: (msg: string, meta?: any) => log('warn', msg, meta),
    debug: (msg: string, meta?: any) => log('debug', msg, meta),
};
