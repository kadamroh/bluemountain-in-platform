export type WorkflowResult<Tout> = {
    response: Tout
    state: Record<string, any>
    status: "IN_PROGRESS" | "COMPLETED"
}
