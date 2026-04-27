export type Message<T> = {
    source: string,
    target: string
    operation: string,
    payload: T,
    mode: "HTTP" | "SERVICEBUS",
    additionalInfo: Record<string, any>,
    user: Record<string, any>
}