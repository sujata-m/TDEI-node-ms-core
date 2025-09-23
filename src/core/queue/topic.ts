import { IQueueConfig } from "../../models/abstracts/iqueueconfig";
import { BadRequestResourceError } from "../../utils/resource-errors/bad-request-resource-error";
import { ILoggable } from "../logger/abstracts/ILoggable";
import { IMessageTopic, ITopicSubscription } from "./abstracts/IMessage-topic";
import { MessageTopic } from "./abstracts/message-topic";
import { QueueMessage } from "./models/queue-message";
import { AzureServiceBusTopic } from "./providers/azure-service-bus-topic";
import { LocalTopic } from "./providers/local/local-topic";

export class Topic extends MessageTopic implements IMessageTopic {


    private readonly topicName: string;
    private readonly provider: string;
    private readonly maxConcurrentMessages: number;
    private readonly loggingEnabled: boolean;
    private logger?: ILoggable;
    constructor(config: IQueueConfig, topicName: string, maxConcurrentMessages: number = 1, logger?: ILoggable) {
        super();
        this.topicName = topicName;
        this.provider = config.provider;
        this.maxConcurrentMessages = maxConcurrentMessages;
        this.loggingEnabled = Topic.isTopicLoggingEnabled(config);
        this.logger = this.loggingEnabled ? logger : undefined;
        this.logDebug('Initializing topic', {
            provider: this.provider,
            maxConcurrentMessages: this.maxConcurrentMessages,
        });
        this.initializeProvider(config, topicName, maxConcurrentMessages);
    }

    subscribe(subscription: string, handler: ITopicSubscription): Promise<void> {
        this.logDebug(`Subscribing to topic`, { subscription });
        if (this.client) {
            return this.client.subscribe(subscription, handler)
                .then((result) => {
                    this.logDebug(`Subscription established`, { subscription });
                    return result;
                })
                .catch((error) => {
                    this.logDebug(`Subscription failed`, {
                        subscription,
                        error: Topic.formatError(error),
                    });
                    throw error;
                });
        } else {
            const error = new BadRequestResourceError();
            this.logDebug(`Subscription attempted without initialized client`, {
                subscription,
                error: Topic.formatError(error),
            });
            return Promise.reject(error);
        }
    }


    publish(message: QueueMessage): Promise<void> {
        const messageContext = this.buildMessageContext(message);
        this.logDebug(`Publishing message`, messageContext);
        if (this.client) {
            return this.client.publish(message)
                .then((result) => {
                    this.logDebug(`Message published`, messageContext);
                    return result;
                })
                .catch((error) => {
                    this.logDebug(`Failed to publish message`, {
                        ...messageContext,
                        error: Topic.formatError(error),
                    });
                    throw error;
                });
        } else {
            const error = new BadRequestResourceError();
            this.logDebug(`Publish attempted without initialized client`, {
                ...messageContext,
                error: Topic.formatError(error),
            });
            return Promise.reject(error);
        }
    }

    protected initializeProvider(config: IQueueConfig, topicName: string, maxConcurrentMessages: number): void {
        if (config.provider === "Azure") {
            try {
                this.client = new AzureServiceBusTopic(config, topicName, maxConcurrentMessages, this.logger);
                this.logDebug('Azure topic provider initialized');

            } catch (e) {
                this.logDebug('Failed to initialize Azure topic provider', {
                    error: Topic.formatError(e),
                });
                console.log('Failed to initialize topic');
                // console.log(e);
            }
        } else if(config.provider === "Local") {
            try{
                this.client = new LocalTopic(topicName,config, this.logger);
                this.logDebug('Local topic provider initialized');
            } catch(e){
                this.logDebug('Failed to initialize Local topic provider', {
                    error: Topic.formatError(e),
                });
                console.log('Failed to initialize topic')
            }

        } else {
            this.logDebug('Unsupported topic provider', {
                provider: config.provider,
            });
        }
    }

    private buildMessageContext(message: QueueMessage): Record<string, unknown> {
        return {
            messageId: message.messageId,
            messageType: message.messageType,
            publishedDate: message.publishedDate,
        };
    }

    private logDebug(message: string, context?: Record<string, unknown>): void {
        if (!this.logger) {
            return;
        }
        const formattedMessage = `[Topic:${this.topicName}] ${message}`;
        if (context) {
            this.logger.debug(formattedMessage, context);
        } else {
            this.logger.debug(formattedMessage);
        }
    }

    public static isTopicLoggingEnabled(config?: Partial<IQueueConfig>): boolean {
        if (config && typeof config.enableTopicLogging === 'boolean') {
            return config.enableTopicLogging;
        }
        const rawValue = process.env.ENABLE_TOPIC_LOGGING;
        if (rawValue === undefined) {
            return false;
        }
        return rawValue.toLowerCase() === 'true';
    }

    private static formatError(error: unknown): string {
        if (error instanceof Error) {
            return `${error.name}: ${error.message}${error.stack ? ` | ${error.stack}` : ""}`;
        }
        if (typeof error === 'string') {
            return error;
        }
        try {
            return JSON.stringify(error);
        } catch (stringifyError) {
            return `Unable to stringify error: ${String(stringifyError)}`;
        }
    }

}