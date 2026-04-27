export type WorkflowContext<T> = {
    body: T
    headers?: Record<string, any>
    metadata?: {
        wfId?: string
        path?: string
    }
}