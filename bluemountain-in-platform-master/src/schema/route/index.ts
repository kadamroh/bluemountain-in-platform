export type Route = {
    method: 'get' | 'post' | 'put' | 'delete';
    path: string;
    protected?: boolean;
    handle: (ctx: any) => Promise<any>;
    operation: string
};