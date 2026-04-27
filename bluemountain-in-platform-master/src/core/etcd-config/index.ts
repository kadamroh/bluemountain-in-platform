import { logger } from "@core/logger"
import { ServiceConfiguration } from "@schema/etcd"
import { Etcd3 } from "etcd3"

const etcdEndpoint =
    process.env.ETCD_ENDPOINT ||
    "http://etcd.platform.svc.cluster.local:2379"

export default class EtcdConfigManager {
    private etcd: Etcd3
    private cachedConfig = new Map<string, ServiceConfiguration>()
    private readonly BASE_KEY = "/platform/service-taragets"

    constructor() {
        logger.debug(`ETCD endpoint ${etcdEndpoint}`)
        this.etcd = new Etcd3({
            hosts: etcdEndpoint
        })
    }

    async loadConfig(): Promise<string[]> {
        const configData = await this.etcd.getAll().prefix(this.BASE_KEY).strings()
        if (!configData) {
            console.warn("No config details are present.")
        }
        const topics: string[] = []
        for (const key in configData) {
            try {
                const parsed = JSON.parse(configData[key]) as ServiceConfiguration
                if (parsed) {
                    topics.push(`platform.requests.${parsed.serviceName}`)
                }
                this.cachedConfig.set(key, parsed)
            } catch (err) {
                console.error("Failed to parse config. ", configData[key])
            }
        }
        return topics
    }

    async getServiceConfig(serviceName: string): Promise<ServiceConfiguration | undefined> {
        logger.info(`getServiceConfig ${serviceName}`)
        const cached = this.cachedConfig.get(serviceName)
        if (cached) return cached
        const value = await this.etcd
            .get(`${this.BASE_KEY}/${serviceName}`)
            .string()
        if (!value) {
            logger.error(`Service config is not found in ETCD, ${serviceName} `)
            return undefined
        }
        const parsed = JSON.parse(value) as ServiceConfiguration
        this.cachedConfig.set(serviceName, parsed)
        return parsed
    }

    async addConfig(config: Record<string, any>): Promise<void> {
        const { serviceName, details } = config
        this.cachedConfig.set(serviceName, details)
    }

    async startHttpConfigWatcher(
        on?: (operation: "PUT" | "DELETE", res: ServiceConfiguration) => void
    ): Promise<void> {
        const watcher = await this.etcd
            .watch()
            .prefix(this.BASE_KEY)
            .create()

        watcher.on("put", res => {
            const serviceName = res.key
                .toString()
                .replace(`${this.BASE_KEY}/`, "")
            const value = JSON.parse(res.value.toString()) as ServiceConfiguration
            this.cachedConfig.set(serviceName, value)
            console.log(`[etcd] HTTP config updated: ${serviceName}`)
            if (on) on('PUT', value)
        })

        watcher.on("delete", res => {
            const serviceName = res.key
                .toString()
                .replace(`${this.BASE_KEY}/`, "")
            this.cachedConfig.delete(serviceName)
            console.log(`[etcd] HTTP config deleted: ${serviceName}`)
            const value = JSON.parse(res.value.toString()) as ServiceConfiguration
            if (on) on('DELETE', value)
        })
    }
}
