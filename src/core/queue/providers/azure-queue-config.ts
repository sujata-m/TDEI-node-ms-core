import { IQueueConfig } from "../../../models/abstracts/iqueueconfig";
import { Provider } from "../../../types/provider";

export class AzureQueueConfig implements IQueueConfig{
    provider: Provider = "Azure";
    connectionString: string = process.env.QUEUECONNECTION || "";
    enableTopicLogging: boolean = AzureQueueConfig.readTopicLoggingFlag();

    static default() : AzureQueueConfig {
        return new AzureQueueConfig();
    }

    private static readTopicLoggingFlag(): boolean {
        const rawValue = process.env.ENABLE_TOPIC_LOGGING;
        if (rawValue === undefined) {
            return false;
        }
        return rawValue.toLowerCase() === "true";
    }
}
