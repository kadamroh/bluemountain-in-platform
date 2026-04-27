
import { HttpClient } from "@core/communication/http";
import { ServiceBus } from "@core/communication/service-bus";
import EtcdConfigManager from "@core/etcd-config";
import { ForwardCallMessage, Message } from "@schema/index";
import { Route } from "@schema/route";
import { v4 } from "uuid";
import Telemetry from "./observability";
import { logger } from "./logger";
export class Platform {
    private serviceBusClient: ServiceBus<any, any>;
    private httpClient: HttpClient<any, any>;
    private serviceConfig: EtcdConfigManager;
    private serviceName: string;
    private replyTopic: string;
    private observability: Telemetry; // Placeholder for observability tools (e.g., OpenTelemetry)
    constructor(serviceName: string) {
        console.log('Init platform ', serviceName);
        this.serviceName = serviceName
        this.serviceBusClient = new ServiceBus(serviceName)
        this.httpClient = new HttpClient()
        this.serviceConfig = new EtcdConfigManager()
        this.observability = new Telemetry(serviceName)
        this.replyTopic = ''
    }

    async init(routes: Route[]) {
        try {
            console.log('Init platfrom, start telemetry ✨ ')
            await this.observability.init()
            console.log('Init platfrom, load ETCD config ✨ ')
            await this.serviceConfig.loadConfig()
            console.log('Init platfrom, start ETCD config listener ✨')
            await this.serviceConfig.startHttpConfigWatcher()
            console.log('Init platfrom, get service config details ✨ ', this.serviceName)
            const serviceConfigDetails = await this.serviceConfig.getServiceConfig(this.serviceName)
            if (!serviceConfigDetails) {
                throw new Error(`No config found for service: ${this.serviceName}`)
            }
            if (!serviceConfigDetails.serviceBusConfig) {
                throw new Error(`Message bus config not found for service: ${this.serviceName}`)
            }
            console.log('Init platfrom, Init Service Bus ✨ ', this.serviceName)
            this.replyTopic = serviceConfigDetails.serviceBusConfig.responseTopic
            await this.serviceBusClient.init(
                serviceConfigDetails.serviceBusConfig,
                routes
            )

            process.on('SIGTERM', async () => {
                console.warn('Received process exit event, initiating graceful shutdown.')
                await this.shutdown()
                console.warn('Graceful shutdown is completed.')
                process.exit(0)
            })
            console.log('Init platfrom, Completed ⚡️.')
        } catch (err) {
            console.error('Failed init platform ', err)
            throw err
        }
    }

    async shutdown() {
        await this.serviceBusClient.shutdown()
        await this.observability.shutdown()
    }

    async forward<TReq, TRes>(
        message: Message<TReq>
    ): Promise<TRes> {
        const correlationId = v4()
        logger.info('Forward request', {
            target: message.target,
            operation: message.operation,
            correlationId
        });
        const serviceConfig = await this.serviceConfig.getServiceConfig(
            message.target
        )
        if (!serviceConfig) {
            throw new Error(`No config found for service: ${message.target}`)
        }
        if (message.mode === 'SERVICEBUS' && (!serviceConfig.serviceBusConfig
            || !serviceConfig.serviceBusConfig.requestTopic
        )) {
            throw new Error(`Message bus config not found for service: ${message.target}`)
        }
        const forwardCallMessage: ForwardCallMessage<TReq> = {
            ...message,
            replyTo: '',
            reqInitTimeStamp: Date.now(),
            reqCompletionTimeStamp: 0,
            correlationId,
            requestTopic: serviceConfig.serviceBusConfig?.requestTopic || ''
        }
        switch (message.mode) {
            case 'HTTP': return this.httpClient.forward(
                forwardCallMessage,
                serviceConfig
            )
            case 'SERVICEBUS': return this.serviceBusClient.forward(
                forwardCallMessage
            )
            default:
                throw new Error(`Unsupported mode: ${message.mode}`);
        }
    }

    async serviceBusSync<TReq, TRes>(
        message: Message<TReq>
    ): Promise<TRes> {
        const correlationId = v4()
        logger.info('SYNC call over ASB', {
            target: message.target,
            operation: message.operation,
            correlationId
        });
        if (!this.replyTopic)
            throw new Error('Failed to load reply queue details.')
        const serviceConfig = await this.serviceConfig.getServiceConfig(
            message.target
        )
        if (!serviceConfig) {
            throw new Error(`No config found for service: ${message.target}`)
        }
        if (!serviceConfig.serviceBusConfig) {
            throw new Error(`Message bus config not found for service: ${message.target}`)
        }
        const forwardCallMessage: ForwardCallMessage<TReq> = {
            ...message,
            replyTo: this.replyTopic,
            reqInitTimeStamp: Date.now(),
            reqCompletionTimeStamp: 0,
            correlationId,
            requestTopic: serviceConfig.serviceBusConfig.requestTopic
        }
        return this.serviceBusClient.sendRequest(
            forwardCallMessage
        )
    }
}