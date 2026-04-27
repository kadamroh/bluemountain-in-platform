import { Message } from "./message"

/**
 * Represents a forward call message that extends the base Message type with RPC-related properties.
 * 
 * @template T - The type of the message payload
 * 
 * @property {string} correlationId - Unique identifier to correlate related messages in a conversation
 * @property {string} replyTo - The address or channel where replies should be sent
 * @property {number} reqInitTimeStamp - The timestamp when the request was initiated
 * @property {number} reqCompletionTimeStamp - The timestamp when the request was completed
 * @property {boolean} [isRpc] - Optional flag indicating whether this is a Remote Procedure Call (RPC) message
 */
export type ForwardCallMessage<T> = Message<T> & {
    correlationId: string
    replyTo: string
    reqInitTimeStamp: number
    reqCompletionTimeStamp: number,
    isRpc?: boolean,
    requestTopic: string
}

export type ForwardCallResponseMessage<T> = {
    correlationId: string
    reqInitTimeStamp: number
    reqCompletionTimeStamp: number,
    error?: Record<string, any>,
    data: T,
    isTimeout?: boolean
}
