
export type ServiceConfiguration = {
    serviceName: string
    operations: Record<string, HttpTargetConfig>,
    kafkaTopics?: {
        requestTopic: string,
        responseTopic: string
    },
    serviceBusConfig?: ServiceBusConfig
}

export type ServiceBusConfig = {
    requestTopic: string,
    responseTopic: string,
    requestSubscription: string,
    responseSubscription: string,
}

export type HttpTargetConfig = {
    method: "GET" | "POST"
    baseUrl: string
    headers?: Record<string, string>,
    timeout?: number
}