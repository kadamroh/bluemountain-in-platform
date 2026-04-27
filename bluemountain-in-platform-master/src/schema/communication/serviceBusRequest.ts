import { Span } from "@opentelemetry/api";

export type SBRequest<R> = {
    resolve: (value: R) => void;
    reject: (reason?: any) => void;
    span: Span;
    timerId: NodeJS.Timeout; // Store it here
};

