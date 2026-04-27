
import axios from "axios"
import { ForwardCallMessage } from "@schema/index"
import { ServiceConfiguration } from "@schema/etcd"
import { context, propagation, trace } from "@opentelemetry/api";
import { logger } from "@core/logger";
import { HttpError } from "@error/error";
export class HttpClient<TReq, TRes> {

    /**
     * Forwards an HTTP request to a target service based on the provided message configuration.
     * 
     * @template TReq - The type of the request payload.
     * @template TRes - The type of the response data.
     * 
     * @param {ForwardCallMessage<TReq>} message - The forward call message containing:
     *   - correlationId: Unique identifier for tracking the request
     *   - source: The originating service
     *   - target: The destination service name
     *   - operation: The operation/action to perform on the target service
     *   - payload: The request payload data
     *   - additionalInfo: Additional metadata including custom headers
     * 
     * @returns {Promise<TRes>} A promise that resolves with the response data from the target service.
     * 
     * @throws {Error} If no configuration is found for the target service.
     * @throws {Error} If no endpoint configuration is found for the specified operation.
     * @throws {Error} If an unsupported HTTP method is specified in the configuration.
     * 
     */
    async forward<TReq, TRes>(
        message: ForwardCallMessage<TReq>,
        serviceConfig: ServiceConfiguration
    ): Promise<TRes> {
        logger.info(`Forwarding HTTP request to service: ${message.target}, operation: ${message.operation}, correlationId: ${message.correlationId}`);
        const tracer = trace.getTracer('platform-http');
        const {
            correlationId,
            source,
            target,
            operation,
            payload,
            additionalInfo
        } = message

        const httpConfig = serviceConfig.operations[operation]
        if (!httpConfig) {
            throw new HttpError(
                `No endpoint configuration found for operation: ${operation} in service configuration for service: ${target}`,
                500
            )
        }

        return tracer.startActiveSpan('http_forward_call', async (span) => {
            try {
                const {
                    baseUrl,
                    method,
                    headers = {}
                } = httpConfig
                let _headers = {
                    ...headers
                }
                if (additionalInfo.headers) {
                    _headers = {
                        ..._headers,
                        ...additionalInfo.headers
                    }
                }
                _headers['x-correlation-id'] = correlationId;
                let response
                propagation.inject(context.active(), _headers);
                span.setAttributes({
                    'http.url': baseUrl,
                    'http.method': method,
                    'message.operation': operation,
                    'message.target': target,
                    'message.correlationId': correlationId,
                    'message.source': source
                });

                const req = {
                    ...payload,
                    requestId: correlationId
                }
                if (method.toUpperCase() === "GET") {
                    response = await axios.get(baseUrl, {
                        params: req,
                        headers: _headers,
                        timeout: httpConfig.timeout || 30000
                    })
                } else if (method.toUpperCase() === "POST") {
                    response = await axios.post(
                        baseUrl,
                        req,
                        {
                            headers: _headers,
                            timeout: httpConfig.timeout || 30000
                        },
                    )
                } else {
                    throw new HttpError(
                        `Unsupported HTTP method: ${method} in service configuration for service: ${target}, operation: ${operation}`,
                        500
                    )
                }
                span.setStatus({ code: 1 }); // OK
                span.setAttribute('http.status_code', response.status);
                logger.info(`Received response from service: ${message.target}, operation: ${message.operation}, correlationId: ${message.correlationId}, statusCode: ${response.status}`);
                if (response.status >= 400) {
                    throw new HttpError(
                        `HTTP Error ${response.status}`,
                        response.status,
                        response.data
                    );
                }
                return response.data
            } catch (err: any) {
                logger.error(`Error forwarding HTTP request to service: ${message.target}, operation: ${message.operation}, correlationId: ${message.correlationId}, error: ${err}`);
                span.recordException(err);
                span.setStatus({ code: 2 });
                const error = new HttpError(
                    err.response?.data?.message || err.message,
                    err.response?.status,
                    err.response?.data
                )
                error.stack = err.stack;
                throw error;
            } finally {
                span.end();
            }
        })

    }
}

