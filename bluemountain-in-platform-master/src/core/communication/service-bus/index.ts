import {
    ServiceBusAdministrationClient,
    ServiceBusClient,
    ServiceBusReceivedMessage,
    ServiceBusReceiver,
    ServiceBusSender,
    ServiceBusSessionReceiver,

} from '@azure/service-bus'
import { ServiceBusConfig, SBRequest, ForwardCallMessage, ForwardCallResponseMessage } from '@schema/index';
import { Route } from '@schema/route'
import { v4 as V4 } from 'uuid'
import { propagation, context, trace, Span } from '@opentelemetry/api';
import { logger } from "@core/logger";

export class ServiceBus<TReq, TRes> {
    private routes: Route[]
    private config: ServiceBusConfig;
    private sbClient: ServiceBusClient;
    private responseMap: Map<string, SBRequest<TRes>>
    private sessionId: string
    private isShuttingDown: boolean
    private sessionReceiver?: ServiceBusSessionReceiver
    private requestReceiver?: ServiceBusReceiver
    private serviceName: string
    private senders: Map<string, ServiceBusSender> = new Map();
    private serviceBusAdminClient: ServiceBusAdministrationClient
    private recoveryTimer?: NodeJS.Timeout; // Add this
    constructor(
        serviceName: string
    ) {
        this.serviceName = serviceName
        this.config = {
            requestTopic: '',
            responseTopic: '',
            responseSubscription: '',
            requestSubscription: ''
        }
        this.sessionId = process.env.HOSTNAME || V4();
        this.sbClient = new ServiceBusClient(process.env.ASB_CONNECTION_STRING || '')
        this.serviceBusAdminClient = new ServiceBusAdministrationClient(process.env.ASB_CONNECTION_STRING || '')
        this.routes = []
        this.responseMap = new Map()
        this.isShuttingDown = false
    }

    async init(
        config: ServiceBusConfig,
        routes: Route[]
    ): Promise<void> {
        this.config = config
        this.routes = routes

        const {
            requestSubscription,
            requestTopic,
            responseSubscription,
            responseTopic
        } = config

        if (requestTopic && requestSubscription) await this.subscribeToRequests()
        if (responseTopic && responseSubscription) await this.subscribeToResponses()
    }

    async shutdown() {
        if (this.isShuttingDown) return;
        this.isShuttingDown = true;
        console.info("Graceful shutdown initiated: Closing Azure Service Bus connections...");
        // Clear any existing timer to prevent duplicates
        if (this.recoveryTimer) {
            clearTimeout(this.recoveryTimer);
            this.recoveryTimer = undefined;
            console.info("Pending session recovery timer cleared.");
        }
        try {
            if (this.sessionReceiver) {
                await this.sessionReceiver.close();
                console.info("Session receiver closed. Lock released.");
            }
            if (this.requestReceiver) await this.requestReceiver.close();
            await this.sbClient.close();
            console.info("Service Bus client closed.");
            for (const sender of this.senders.values()) {
                await sender.close();
            }
            // Clear all pending request timers so the process exits immediately
            for (const [correlationId, entry] of this.responseMap.entries()) {
                clearTimeout(entry.timerId);
                entry.reject(new Error("Service is shutting down"));
                entry.span.setStatus({ code: 2, message: "Shutdown" });
                entry.span.end();
            }
            this.responseMap.clear();
        } catch (err) {
            console.error("Error during graceful shutdown:", err);
        }
    }

    async sendRequest(message: ForwardCallMessage<TReq>, timeoutMs = 30000): Promise<TRes> {
        logger.info(`Initiating request to service: ${message.target}, operation: ${message.operation}, correlationId: ${message.correlationId}`);
        const tracer = trace.getTracer('platform-asb');

        return tracer.startActiveSpan('asb_request', async (span) => {
            const { correlationId } = message;
            const applicationProperties = {};
            propagation.inject(context.active(), applicationProperties);

            span.setAttributes({
                'message.topic': `${message.target}.requests`,
                'message.correlationId': correlationId,
                'message.operation': message.operation,
                'message.target': message.target,
                'timeout.ms': timeoutMs,
                'timeout.source': this.serviceName,
                'message.sessionId': this.sessionId
            });

            const localCleanupTimer = setTimeout(() => {
                if (this.responseMap.has(correlationId)) {
                    const entry = this.responseMap.get(correlationId);
                    logger.warn(`Local Cleanup Triggered for ${correlationId}. Entry removed from memory.`);

                    this.responseMap.delete(correlationId);

                    if (entry) {
                        entry.span.setStatus({ code: 2, message: "Local timeout cleanup" });
                        entry.span.end();
                        entry.reject(new Error(`Local timeout: Request timed out after ${timeoutMs + 5000}ms`));
                    }
                }
            }, timeoutMs + 5000);

            try {
                await this.safeSend(message.requestTopic, {
                    body: message,
                    correlationId,
                    replyToSessionId: this.sessionId,
                    applicationProperties: {
                        ...applicationProperties,
                        serviceSource: this.serviceName,
                        timestamp: Date.now()
                    }
                });

                const scheduledTime = new Date(Date.now() + timeoutMs);
                const timeoutMessage: ForwardCallResponseMessage<any> = {
                    correlationId,
                    reqInitTimeStamp: message.reqInitTimeStamp,
                    reqCompletionTimeStamp: Date.now() + timeoutMs,
                    error: { message: `Request timed out after ${timeoutMs} ms` },
                    isTimeout: true,
                    data: null
                };

                // Background ASB timeout scheduling
                this.scheduleSend(this.config.responseTopic, {
                    body: timeoutMessage,
                    sessionId: this.sessionId,
                    correlationId: correlationId,
                    messageId: `timeout-${correlationId}`
                }, scheduledTime).catch(err => logger.error("Background timeout schedule failed", err));

            } catch (err: any) {
                clearTimeout(localCleanupTimer); // Cancel timer if send fails
                logger.error(`Error sending request message: ${err}`);
                span.recordException(err);
                span.setStatus({ code: 2 });
                span.end();
                this.responseMap.delete(correlationId);
                throw err;
            }

            return await new Promise<TRes>((resolve, reject) => {
                this.responseMap.set(correlationId, {
                    resolve: (data: TRes) => {
                        clearTimeout(localCleanupTimer);
                        resolve(data);
                    },
                    reject: (err: any) => {
                        clearTimeout(localCleanupTimer);
                        reject(err);
                    },
                    span,
                    timerId: localCleanupTimer
                });
            });
        });
    }

    async forward<TReq, TRes>(
        message: ForwardCallMessage<TReq>
    ): Promise<TRes> {
        const tracer = trace.getTracer('platform-asb');
        return tracer.startActiveSpan('asb_notification_publish', async (span) => {
            const {
                target,
                payload,
                operation,
                correlationId
            } = message
            const applicationProperties = {};
            propagation.inject(context.active(), applicationProperties);
            const response = await this.safeSend(message.requestTopic, {
                body: payload,
                correlationId,
                applicationProperties: {
                    ...applicationProperties,
                    serviceSource: this.serviceName,
                    timestamp: Date.now()
                }
            })
            span.setAttributes({
                'message.topic': `${target}.requests`,
                'message.correlationId': correlationId,
                'message.operation': operation,
                'message.target': target,
                'message.response': JSON.stringify(response)
            });
            span.end();
            return { "success": true } as TRes
        })

    }

    private getSender(topic: string): ServiceBusSender {
        if (!this.senders.has(topic)) {
            this.senders.set(topic, this.sbClient.createSender(topic));
        }
        return this.senders.get(topic)!;
    }

    private async subscribeToRequests() {
        const {
            requestSubscription,
            requestTopic
        } = this.config
        console.log(`Subscribing to requests on topic: ${requestTopic}, subscription: ${requestSubscription}`);
        await this.ensureSubscription(requestTopic, requestSubscription, false);
        this.requestReceiver = this.sbClient.createReceiver(requestTopic, requestSubscription);
        this.requestReceiver.subscribe({
            processMessage: async (message: ServiceBusReceivedMessage) => {
                try {
                    await this.handleIncomingRequest(message);
                    await this.requestReceiver?.completeMessage(message);
                } catch (err) {
                    await this.requestReceiver?.abandonMessage(message);
                }
            },
            processError: async (err) => logger.error(`Error in request subscription: ${err}`)
        });
    }

    private async subscribeToResponses() {
        const {
            responseSubscription,
            responseTopic
        } = this.config
        console.log(`Subscribing to responses on topic: ${responseTopic}, subscription: ${responseSubscription}, sessionId: ${this.sessionId}`);
        await this.ensureSubscription(responseTopic, responseSubscription, true);
        this.sessionReceiver = await this.sbClient.acceptSession(responseTopic, responseSubscription, this.sessionId,
            {
                // Buffers messages in memory. Essential for high-throughput stress testing.
                // This reduces the "per-message" network round-trip time.
                prefetchCount: 100,
                // Automatically keeps the session lock alive in the background.
                // If your stress test causes CPU spikes, this ensures the lock doesn't drop.
                maxAutoLockRenewalDurationInMs: 10 * 60 * 1000, // 10 minutes
            } as any
        );
        this.sessionReceiver.subscribe({
            processMessage: async (message) => {
                try {
                    await this.handleResponse(message)
                    await this.sessionReceiver?.completeMessage(message);
                } catch (err) {
                    await this.sessionReceiver?.abandonMessage(message);
                }
            },
            processError: async (args) => {
                logger.error(`Error Source [${args.errorSource}]: ${args.error}`);

                const fatalErrors = [
                    'SessionLockLostError',
                    'ServiceCommunicationError',
                    'MessagingEntityDisabledError'
                ];

                if (fatalErrors.includes(args.error.name) || this.sessionReceiver?.isClosed) {
                    await this.handleSessionRecovery();
                }
            }
        }, {
            maxConcurrentCalls: 50,

            // Prevents the receiver from stopping if a single message fails.
            autoCompleteMessages: false
        });
    }

    private async handleIncomingRequest(message: ServiceBusReceivedMessage) {
        const tracer = trace.getTracer('platform-asb');
        const ctx = propagation.extract(context.active(), message.applicationProperties || {});
        return tracer.startActiveSpan(
            'asb_process_request',
            { attributes: { 'message.sessionId': message.sessionId, } },
            ctx,
            async (span: Span) => {
                logger.info(`Raw message body: ${JSON.stringify(message.body)}`);
                const replyToSessionId = message.replyToSessionId
                const {
                    correlationId,
                    operation,
                    reqInitTimeStamp,
                    replyTo,
                    payload
                } = message.body;

                span.setAttributes({
                    'message.correlationId': correlationId,
                    'message.operation': operation,
                    'message.replyTo': replyTo,
                    'message.replyToSession': replyToSessionId,
                    'message.request.timestamp': reqInitTimeStamp,
                });

                const response: ForwardCallResponseMessage<any> = {
                    correlationId,
                    reqInitTimeStamp,
                    data: {},
                    reqCompletionTimeStamp: 0
                };

                if (!operation) {
                    response.error = { message: `Please provide valid operation.` };
                    span.setAttribute('message.error', JSON.stringify(response.error));
                    if (replyToSessionId && replyTo)
                        await this.sendResponse(replyTo, replyToSessionId, correlationId, response);
                    span.setStatus({ code: 2 });
                    span.end();
                    return;
                }

                const route = this.routes.find((item) => item.operation === operation)
                if (!route) {
                    response.error = { message: `Requested operation ${operation},not defined.` };
                    span.setAttribute('message.error', JSON.stringify(response.error));
                    if (replyToSessionId && replyTo)
                        await this.sendResponse(replyTo, replyToSessionId, correlationId, response);
                    span.setStatus({ code: 2 }); // ERROR
                    span.end();
                    return;
                }
                try {
                    await context.with(context.active(), async () => {
                        const routeResponse = await route.handle(payload);
                        response.data = routeResponse;
                        if (replyToSessionId && replyTo)
                            await this.sendResponse(replyTo, replyToSessionId, correlationId, response);
                    });
                } catch (err: any) {
                    response.error = err?.message || 'Internal error';
                    span.recordException(err);
                    span.setAttribute('message.error', JSON.stringify(response.error) || 'none');
                    if (replyToSessionId && replyTo)
                        await this.sendResponse(replyTo, replyToSessionId, correlationId, response);
                } finally {
                    span.setAttribute('message.response.error', JSON.stringify(response.error) || 'none');
                    span.end();
                }
            },
        );
    }

    private async handleResponse(message: ServiceBusReceivedMessage) {
        if (!message?.body) {
            logger.warn("Received message with empty body");
            return;
        }
        const response: ForwardCallResponseMessage<TRes> = message.body;
        const entry = this.responseMap.get(response.correlationId);
        if (!entry) return;
        const span = entry.span;
        try {
            span.setAttribute('messaging.correlation_id', response.correlationId);
            clearTimeout(entry.timerId);
            if (response.isTimeout) {
                const err = new Error(response.error?.message ?? 'Timeout');
                span.setAttribute('message.type', 'timeout');
                span.recordException(err);
                span.setStatus({ code: 2, message: err.message });
                entry.reject(err);
            } else if (response.error) {
                const err = new Error(response.error?.message ?? 'Unknown error');
                span.setAttribute('message.type', 'error');
                span.recordException(err);
                span.setStatus({ code: 2, message: err.message });

                entry.reject(err);
            } else {
                span.setAttribute('message.type', 'success');
                span.setStatus({ code: 1 });
                entry.resolve(response.data as TRes);
            }
        } catch (err: any) {
            logger.error(
                `Error processing response for correlationId: ${response.correlationId}, error: ${err}`
            );

            span.recordException(err);
            span.setStatus({ code: 2, message: err?.message });

            if (this.responseMap.has(response.correlationId)) {
                entry.reject(err);
            }
        } finally {
            this.responseMap.delete(response.correlationId);
            span.end();
            logger.info(
                `Post processing everything.`
            );
        }
    }

    private async sendResponse(
        replyTo: string,
        replyToSessionId: string,
        correlationId: string,
        message: ForwardCallResponseMessage<any>
    ) {
        const tracer = trace.getTracer('platform-asb');
        return tracer.startActiveSpan('asb_sync_send_response', async (span) => {
            const applicationProperties = {};
            propagation.inject(context.active(), applicationProperties);
            message.reqCompletionTimeStamp = Date.now()
            const res = await this.safeSend(replyTo, {
                body: message,
                correlationId,
                sessionId: replyToSessionId,
                applicationProperties
            })
            logger.info(`Sent response on session: ${replyToSessionId}, correlationId: ${correlationId}, replyTo: ${replyTo}`);
            span.setAttributes({
                'message.sessionID': replyToSessionId,
                'message.correlationId': correlationId,
                'message.error': JSON.stringify(message.error) || 'none',
            });
            span.end();
        })

    }

    private async safeSend(topic: string, message: any, retries = 3) {
        const sender = this.getSender(topic);
        for (let i = 0; i < retries; i++) {
            try {
                return await sender.sendMessages(message);
            } catch (err: any) {
                if (err.isTransient && i < retries - 1) {
                    const delay = Math.pow(2, i) * 100;
                    await new Promise(res => setTimeout(res, delay));
                    continue;
                }
                throw err;
            }
        }
    }

    private async scheduleSend(topic: string, message: any, scheduledTime: Date) {
        const sender = this.getSender(topic);
        return await sender.scheduleMessages(message, scheduledTime);
    }

    private async ensureSubscription(topic: string, subscription: string, requiresSession: boolean) {
        try {
            const sub = await this.serviceBusAdminClient.getSubscription(topic, subscription);

            if (sub.requiresSession !== requiresSession) {
                throw new Error(
                    `Subscription ${subscription} session mismatch. Expected ${requiresSession}, got ${sub.requiresSession}`
                );
            }

            console.log(`Subscription ${subscription} already exists and is valid.`);
        } catch (err: any) {
            if (err.code === "MessagingEntityNotFoundError") {
                console.log(`Creating subscription ${subscription}`);

                await this.serviceBusAdminClient.createSubscription(topic, subscription, {
                    autoDeleteOnIdle: "PT1D",
                    defaultMessageTimeToLive: "PT1M",
                    requiresSession
                });
            } else {
                throw err;
            }
        }
    }

    private async handleSessionRecovery() {
        // 1. Exit immediately if shutdown is already in progress
        if (this.isShuttingDown) return;

        // 2. Clear any existing timer to prevent overlapping recovery attempts
        if (this.recoveryTimer) {
            clearTimeout(this.recoveryTimer);
            this.recoveryTimer = undefined;
        }

        console.warn(`Recovering session: ${this.sessionId}. Closing stale receiver...`);

        try {
            if (this.sessionReceiver) {
                // Use a race to ensure we don't hang if the network is completely gone
                const closePromise = this.sessionReceiver.close();
                const timeoutPromise = new Promise((_, reject) =>
                    setTimeout(() => reject(new Error("Close timeout")), 5000)
                );

                await Promise.race([closePromise, timeoutPromise]).catch((err) => {
                    console.warn(`Session receiver close warning: ${err.message}`);
                });

                this.sessionReceiver = undefined;
            }

            // 3. Brief pause to allow the Azure Service Bus server-side lock to clear
            await new Promise(resolve => setTimeout(resolve, 2000));

            // 4. Re-initialize the subscription logic
            console.info(`Re-establishing session lock for ID: ${this.sessionId}`);
            await this.subscribeToResponses();

            console.info(`Session recovery successful for: ${this.sessionId}`);
        } catch (err: any) {
            // 5. If recovery fails, schedule a retry unless we are shutting down
            if (this.isShuttingDown) return;

            console.error(`Session recovery failed: ${err.message}. Retrying in 10s...`);

            this.recoveryTimer = setTimeout(() => {
                this.handleSessionRecovery();
            }, 10000);
        }
    }
}