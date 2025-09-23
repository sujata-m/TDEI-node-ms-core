import { ServiceBusClient, ServiceBusReceiver, ServiceBusSender, ServiceBusReceivedMessage } from "@azure/service-bus";
import { IQueueConfig } from "../../../models/abstracts/iqueueconfig";
import { ILoggable } from "../../logger/abstracts/ILoggable";
import { IMessageTopic, ITopicSubscription } from "../abstracts/IMessage-topic";
import { QueueMessage } from "../models/queue-message";
import { AzureQueueConfig } from "./azure-queue-config";

export class AzureServiceBusTopic implements IMessageTopic {
    private sbClient: ServiceBusClient;
    private listener?: ServiceBusReceiver;
    private sender: ServiceBusSender;
    private topic: string;
    private maxConcurrentMessages: number;
    private lockRenewalTime: number;
    private logger?: ILoggable;

    constructor(config: IQueueConfig, topic: string, maxConcurrentMessages: number = 1, logger?: ILoggable) {
        let azureQueueConfig = AzureQueueConfig.default();
        if (config instanceof AzureQueueConfig) {
            azureQueueConfig = config;
        }

        this.sbClient = new ServiceBusClient(azureQueueConfig.connectionString);
        this.sender = this.sbClient.createSender(topic);
        this.topic = topic;
        this.maxConcurrentMessages = maxConcurrentMessages;
        this.lockRenewalTime = 25 * 1000; // 25 seconds
        this.logger = logger;
        this.logDebug('Azure Service Bus topic initialized', {
            maxConcurrentMessages: this.maxConcurrentMessages,
        });
    }

    /**
    * Subscribes to the given subscription using a polling loop.
    * If errors occur, the receiver is recreated if necessary, and polling continues.
    */
    subscribe(subscription: string, handler: ITopicSubscription): Promise<void> {
        this.logDebug('Starting subscription loop', { subscription });
        return new Promise((resolve, reject) => {
            try {
                // Initialize the receiver.
                this.listener = this.sbClient.createReceiver(this.topic, subscription);
                this.logDebug('Receiver created for subscription', { subscription });

                const receiveMessages = () => {
                    this.logDebug('Polling subscription for messages', {
                        subscription,
                        maxConcurrentMessages: this.maxConcurrentMessages,
                    });
                    // Use the current listener to receive messages
                    this.listener!
                        .receiveMessages(this.maxConcurrentMessages, { maxWaitTimeInMs: 5000 })
                        .then((messages) => {
                            if (messages.length === 0) {
                                this.logDebug('No messages received in poll, continuing', { subscription });
                                // No messages received; continue polling
                                return receiveMessages();
                            }

                            this.logDebug('Received messages from subscription', {
                                subscription,
                                count: messages.length,
                            });
                            const processingPromises = messages.map((message) =>
                                this.processMessageWithLockRenewal(message, handler, subscription)
                            );

                            Promise.allSettled(processingPromises).then((results) => {
                                const summary = results.reduce<Record<string, number>>((acc, result) => {
                                    acc[result.status] = (acc[result.status] || 0) + 1;
                                    return acc;
                                }, {});
                                this.logDebug('Finished processing message batch', {
                                    subscription,
                                    ...summary,
                                });
                                // Continue after processing the current batch
                                receiveMessages();
                            });
                        })
                        .catch((error: any) => {
                            console.error("Error in message processing:", error);
                            this.logDebug('Error in message processing', {
                                subscription,
                                error: this.formatError(error),
                            });

                            // Determine if the error requires recreating the receiver.
                            if (this.shouldRecreateReceiver(error)) {
                                console.log("Recreating receiver due to error:", error.message);
                                // Close the current receiver if it's not already closed
                                if (this.listener && !this.listener.isClosed) {
                                    this.listener.close().catch(console.error);
                                }
                                // Re-create the receiver to recover from connection errors.
                                this.listener = this.sbClient.createReceiver(this.topic, subscription);
                                this.logDebug('Receiver recreated after error', { subscription });
                            } else {
                                console.error("Non-fatal error encountered, continuing polling:", error);
                                this.logDebug('Non-fatal error encountered while polling', {
                                    subscription,
                                    error: this.formatError(error),
                                });
                            }
                            // Continue polling after a short delay.
                            setTimeout(receiveMessages, 1000);
                        });
                };

                receiveMessages();
                this.logDebug('Subscription loop started', { subscription });
                resolve();
            } catch (error) {
                console.error("Failed to subscribe:", error);
                this.logDebug('Failed to subscribe', {
                    subscription,
                    error: this.formatError(error),
                });
                reject(error);
            }
        });
    }

    private shouldRecreateReceiver(error: any): boolean {
        if (!error) return false;
        if (error.code === "GeneralError" || error.name === "ServiceCommunicationError") return true;
        if (error.message?.includes("Unknown error occurred") || error.retryable === true) return true;

        console.warn("Unexpected error occurred, considering recreation:", error);
        return true; // Fallback to recreating the receiver
    }

    /**
    * Processes a single message with manual lock renewal using a recursive setTimeout.
    */
    private async processMessageWithLockRenewal(
        message: ServiceBusReceivedMessage,
        handler: ITopicSubscription,
        subscription: string
    ): Promise<void> {
        let isProcessingComplete = false;
        const messageContext = this.buildServiceBusMessageContext(message, subscription);
        this.logDebug('Processing received message', messageContext);

        // Using setInterval for lock renewal.
        const renewLock = async () => {
            if (isProcessingComplete) return;
            try {
                await this.listener!.renewMessageLock(message);
                // Optionally, log successful renewal.
                // console.log("Message lock renewed");
                this.logDebug('Message lock renewed', messageContext);
            } catch (error: any) {
                // If the lock is lost, stop trying to renew it.
                if (error.code === "MessageLockLost") {
                    console.error("Message lock lost; stopping renewal.");
                    this.logDebug('Message lock lost; stopping renewal', {
                        ...messageContext,
                        error: this.formatError(error),
                    });
                    return;
                } else {
                    console.error("Error renewing message lock:", error);
                    this.logDebug('Error renewing message lock', {
                        ...messageContext,
                        error: this.formatError(error),
                    });
                }
            }
            // Schedule the next renewal after lockRenewalTime.
            setTimeout(renewLock, this.lockRenewalTime);
        }
        // Start lock renewal.
        renewLock();

        try {
            // Process the message using the provided handler.
            const queueMessage = QueueMessage.from(message.body);
            const queueMessageContext = this.buildQueueMessageContext(queueMessage, subscription);
            this.logDebug('Invoking onReceive handler', queueMessageContext);
            await handler.onReceive(queueMessage);
            await this.listener!.completeMessage(message);
            this.logDebug('Message processed successfully', queueMessageContext);
        } catch (error: any) {
            console.error("Error processing message:", error);
            await this.listener!.abandonMessage(message);
            // @ts-ignore: Assume handler.onError can accept any error.
            this.logDebug('Error during message processing, invoking onError handler', {
                ...messageContext,
                error: this.formatError(error),
            });
            await handler.onError(error);
        } finally {
            isProcessingComplete = true; // Stop further lock renewals.
            this.logDebug('Finished processing message', messageContext);
        }
    }

    /**
    * Publishes a new message to the topic.
    */
    publish(message: QueueMessage): Promise<void> {
        const messageContext = this.buildQueueMessageContext(message);
        this.logDebug('Publishing message to topic', messageContext);
        return this.sender.sendMessages({ body: message })
            .then((result) => {
                this.logDebug('Message published to topic', messageContext);
                return result;
            })
            .catch((error) => {
                this.logDebug('Failed to publish message to topic', {
                    ...messageContext,
                    error: this.formatError(error),
                });
                throw error;
            });
    }

    private logDebug(message: string, context?: Record<string, unknown>): void {
        if (!this.logger) {
            return;
        }
        const formattedMessage = `[AzureServiceBusTopic:${this.topic}] ${message}`;
        if (context) {
            this.logger.debug(formattedMessage, context);
        } else {
            this.logger.debug(formattedMessage);
        }
    }

    private formatError(error: unknown): string {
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

    private buildQueueMessageContext(message: QueueMessage, subscription?: string): Record<string, unknown> {
        return {
            subscription,
            messageId: message.messageId,
            messageType: message.messageType,
            publishedDate: message.publishedDate,
        };
    }

    private buildServiceBusMessageContext(message: ServiceBusReceivedMessage, subscription: string): Record<string, unknown> {
        return {
            subscription,
            messageId: message.messageId,
            deliveryCount: message.deliveryCount,
            enqueuedTimeUtc: message.enqueuedTimeUtc,
            lockedUntilUtc: message.lockedUntilUtc,
        };
    }
}
