import { IMessageTopic, ITopicSubscription } from "../../abstracts/IMessage-topic";
import { QueueMessage } from "../../models/queue-message";
import client, { Channel, Connection } from "amqplib";
import { LocalQueueConfig } from "./local-queue-config";
import { IQueueConfig } from "../../../../models/abstracts/iqueueconfig";
import { ILoggable } from "../../../logger/abstracts/ILoggable";

export class LocalTopic implements IMessageTopic {

    private connection?: Connection;
    private channel?: Channel;
    private exchangeName: string;
    private logger?: ILoggable;
    constructor(topic:string, config: IQueueConfig = LocalQueueConfig.default(), logger?: ILoggable) {
        let localConfig = LocalQueueConfig.default();
        if (config instanceof LocalQueueConfig) {
            localConfig = config;
        }
        this.exchangeName = topic;
        this.logger = logger;
        this.logDebug('Initializing local topic', { topic });
        client.connect(localConfig.connectionString).then((con)=>{
           this.connection = con;
           this.logDebug('Connection established');
           this.connection?.createChannel().then((chan)=>{
               this.channel = chan;
               this.logDebug('Channel created for exchange', { exchange: this.exchangeName });
               console.log('Channel created');

               const exchangePromise = this.channel?.assertExchange(topic,'fanout',{durable:false});
               exchangePromise?.then(()=>{
                    this.logDebug('Exchange asserted', { exchange: this.exchangeName });
               }).catch((e)=>{
                    this.logDebug('Failed to assert exchange', { error: this.formatError(e) });
               });
            //    this.channel?.checkExchange(topic).then((result)=>{
            //     console.log('exchange exists')
            //    }).catch((e)=>{
            //     console.log('error with exchange');
            //    });
           }).catch((e)=>{
                this.logDebug('Failed to create channel', { error: this.formatError(e) });
           })
        }).catch((e)=>{
            this.logDebug('Failed to connect to local topic', { error: this.formatError(e) });
        });
        // Check for the name of exchange
        // this.parent = parent;
        // this.queueName = queueName;
   }

    async subscribe(subscription: string, handler: ITopicSubscription): Promise<void> {
         this.logDebug('Subscribing to local topic', { subscription });
         // Check for exclusive queue for this
         await this.channel?.assertQueue(subscription,{exclusive:true});
         this.logDebug('Queue asserted for subscription', { subscription });
         await this.channel?.bindQueue(subscription,this.exchangeName,'');
         this.logDebug('Queue bound to exchange', { subscription, exchange: this.exchangeName });
        this.channel?.consume(subscription,(message:client.ConsumeMessage|null)=>{
            if(message == null){
                this.logDebug('Received null message for subscription', { subscription });
                return;
            }
            // Generate the message back
            const body = JSON.parse(message.content.toString());
            const queueMessage = QueueMessage.from(body); // TODO: Parse based on the message type
            this.logDebug('Received message from subscription', this.buildMessageContext(queueMessage, subscription));
            handler.onReceive(queueMessage);

        });
         return Promise.resolve();
    }

    publish(message: QueueMessage): Promise<void> {
        const messageContext = this.buildMessageContext(message);
        this.logDebug('Publishing message to local exchange', messageContext);
        this.channel?.publish(this.exchangeName,'',Buffer.from(JSON.stringify(message.toJSON())));
        this.logDebug('Published message to local exchange', messageContext);
        return Promise.resolve();
    }

    private logDebug(message: string, context?: Record<string, unknown>): void {
        if (!this.logger) {
            return;
        }
        const formattedMessage = `[LocalTopic:${this.exchangeName}] ${message}`;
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

    private buildMessageContext(message: QueueMessage, subscription?: string): Record<string, unknown> {
        return {
            subscription,
            messageId: message.messageId,
            messageType: message.messageType,
            publishedDate: message.publishedDate,
        };
    }
}