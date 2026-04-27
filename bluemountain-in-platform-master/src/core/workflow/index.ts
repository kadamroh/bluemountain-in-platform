import { WorkflowResult } from "@schema/index";
import WorkFlowStore from "./wfStore"
import { trace } from '@opentelemetry/api';
import { logger } from "@core/logger";

type handlerFunc<Tin, Tout> = (
    payload: Tin & { wfId?: string }
) => Promise<WorkflowResult<Tout>>

export function WorkFlow<Tin extends Record<string, any>, Tout>() {
    return function (
        target: any,
        propertyKey: string,
        descriptor: PropertyDescriptor
    ) {
        const originalMethod = descriptor.value;
        const tracer = trace.getTracer('platform-workflow');

        descriptor.value = async function (req: any, res: any) {

            return tracer.startActiveSpan('workflow_execution', async (span) => {
                const store = new WorkFlowStore();
                let wf;

                const wfId = req.body?.wfId;
                const api = req.path;

                logger.info(`Workflow execution started`, {
                    api,
                    wfId: wfId || 'N/A'
                });

                try {
                    if (wfId) {
                        wf = await store.getWorkflow(wfId);
                        if (!wf || wf.status !== "IN_PROGRESS") {
                            span.setStatus({ code: 2 });
                            return res.status(400).json({
                                error: "Invalid or expired wfId",
                            });
                        }
                    } else {
                        wf = await store.createWorkflow(api);
                    }
                    const correlationId = req.headers['x-correlation-id'];
                    logger.info(`Workflow session state`, {
                        wfId: wf.wfId,
                        status: wf.status
                    });
                    span.setAttributes({
                        'workflow.id': wf.wfId,
                        'workflow.operation': api,
                        'workflow.status': wf.status,
                        'correlation.id': correlationId || 'N/A',
                        'app.workflow.id': wf.wfId // custom namespace
                    });
                    const workflowRequest = {
                        wfId: wf.wfId,
                        request: req.body,
                        state: {
                            ...wf.state,
                            wfId: wf.wfId,
                        },
                    };

                    let result: WorkflowResult<Tout>;

                    try {
                        result = await originalMethod.call(this, workflowRequest);
                    } catch (err: any) {
                        logger.error(`Handler error`, {
                            wfId: wf.wfId,
                            error: err.message
                        });

                        span.recordException(err);
                        span.setStatus({ code: 2 });

                        return res.status(500).json({
                            error: "Handler error",
                        });
                    }

                    wf.state = { ...result.state };
                    wf.status = result.status;

                    await store.saveWorkflow(wf);

                    span.setAttributes({
                        'workflow.status.final': wf.status
                    });

                    span.setStatus({ code: 1 });

                    return res.json({
                        ...result.response,
                        wfId: wf.wfId,
                        status: wf.status,
                    });

                } catch (err: any) {
                    span.recordException(err);
                    span.setStatus({ code: 2 });
                    throw err;

                } finally {
                    span.end();
                }
            });
        };

        return descriptor;
    };
}