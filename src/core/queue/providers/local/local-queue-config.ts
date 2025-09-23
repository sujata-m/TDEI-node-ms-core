import { IQueueConfig } from "../../../../models/abstracts/iqueueconfig";
import { Provider } from "../../../../types/provider";

// This is not used yet.
export class LocalQueueConfig implements IQueueConfig{

    provider: Provider = "Local";
    connectionString: string = process.env.QUEUECONNECTION || "";
    enableTopicLogging: boolean = LocalQueueConfig.readTopicLoggingFlag();

    static default() : LocalQueueConfig {
        return new LocalQueueConfig();
    }

    private static readTopicLoggingFlag(): boolean {
        const rawValue = process.env.ENABLE_TOPIC_LOGGING;
        if (rawValue === undefined) {
            return false;
        }
        return rawValue.toLowerCase() === "true";
    }
}
