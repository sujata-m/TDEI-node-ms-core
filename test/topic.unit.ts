import { AzureQueueConfig } from "../src/core/queue/providers/azure-queue-config";
import { Core } from "../src/core";
import { AzureServiceBusTopic } from "../src/core/queue/providers/azure-service-bus-topic";
import { Topic } from "../src/core/queue/topic";
import { ILoggable } from "../src/core/logger/abstracts/ILoggable";
import { ITopicSubscription } from "../src/core/queue/abstracts/IMessage-topic";
import { QueueMessage } from "../src/core/queue";
import { BadRequestResourceError } from "../src/utils/resource-errors/bad-request-resource-error";
import { LocalQueueConfig } from "../src/core/queue/providers/local/local-queue-config";
import { LocalTopic } from "../src/core/queue/providers/local/local-topic";

const fakePublish = jest.fn();
const fakeSubscribe = jest.fn();

process.env.ENABLE_TOPIC_LOGGING = 'false';

beforeEach(() => {
    jest.clearAllMocks();
    process.env.ENABLE_TOPIC_LOGGING = 'false';
});

jest.mock('../src/core/queue/providers/azure-service-bus-topic', () => {
    return {
        AzureServiceBusTopic: jest.fn().mockImplementation(() => {

            return {
                subscribe: (subscription: string, handler: ITopicSubscription): Promise<void> => { fakeSubscribe(); return Promise.resolve() },
                publish: (message: QueueMessage): Promise<void> => { fakePublish(); return Promise.resolve(); }
            };
        })
    };
});

const fakeLocalPublish = jest.fn();
const fakeLocalSubscribe = jest.fn();

const createFakeLogger = () => {
    const recordMetric = jest.fn();
    const sendAll = jest.fn();
    const recordRequest = jest.fn();
    const info = jest.fn();
    const debug = jest.fn();
    const recordMessage = jest.fn();
    const getAuditor = jest.fn().mockReturnValue(null);
    const getAnalytic = jest.fn().mockReturnValue(null);

    const logger: ILoggable = {
        recordMetric,
        sendAll,
        recordRequest,
        info,
        debug,
        recordMessage,
        getAuditor,
        getAnalytic,
    };

    return { logger, recordMetric, sendAll, recordRequest, info, debug, recordMessage, getAuditor, getAnalytic };
};

jest.mock('../src/core/queue/providers/local/local-topic', () => {
    return {
        LocalTopic: jest.fn().mockImplementation(() => {

            return {
                subscribe: (subscription: string, handler: ITopicSubscription): Promise<void> => { fakeLocalSubscribe(); return Promise.resolve() },
                publish: (message: QueueMessage): Promise<void> => { fakeLocalPublish(); return Promise.resolve(); }
            };
        })
    }
})

describe('Azure service bus topic', () => {
    const configuration = AzureQueueConfig.default();
    const publishedDate = new Date(2022, 5, 18);
    const queuemessage = QueueMessage.from({
        message: 'Sample message',
        messageId: '123',
        messageType: 'sample-event',
        publishedDate: ('{publishedDate}')
    });

    it('Should have provider as azure', () => {
        expect(configuration.provider).toEqual("Azure");
    })

    it('Should get the service topic', () => {
        // Arrange and Act
        const topic = Core.getTopic('sampletopic', configuration);
        // Assert
        expect(topic).toBeInstanceOf(Topic);
        expect(AzureServiceBusTopic).toHaveBeenCalledTimes(1);
    })

    it('Should send message via ServiceBus when message is sent', async () => {
        // Arrange
        const topic = Core.getTopic('sampletopic', configuration);
        // Act
        await topic.publish(queuemessage);
        // Assert
        expect(fakePublish).toHaveBeenCalledTimes(1);

    })

    it('Should listen to the said subscription appropriately', async () => {
        // Arrange
        const topic = Core.getTopic('sampletopic', configuration);
        // Act
        await topic.subscribe('sample-subscription', {
            onReceive(message: QueueMessage) { },
            onError(error: Error) { }
        });
        // Assert
        expect(fakeSubscribe).toHaveBeenCalledTimes(1);
    })

    it('Should throw error when the client is not available', async () => {
        // Arrange
        const topic = Core.getTopic('sampletopic', configuration);
        // force assigning null for client
        topic.client = undefined;
        const result = topic.subscribe('sample-subscription', {
            onReceive(message: QueueMessage) { },
            onError(error: Error) { }
        })
        // Act
        const publishResult = topic.publish(queuemessage);
        // Assert
        await expect(result).rejects.toThrow(BadRequestResourceError);
        await expect(publishResult).rejects.toThrow(BadRequestResourceError);

    })

})

describe('Local topic', () => {
    const configuration = LocalQueueConfig.default();
    const publishedDate = new Date(2022, 5, 18);
    const queuemessage = QueueMessage.from({
        message: 'Sample message',
        messageId: '123',
        messageType: 'sample-event',
        publishedDate: ('{publishedDate}')
    });

    it('Should have provider as Local', () => {
        expect(configuration.provider).toEqual("Local");
    })
    it('Should get the service topic', () => {
        const topic = Core.getTopic('sampletopic', configuration);

        expect(topic).toBeInstanceOf(Topic);
        expect(LocalTopic).toHaveBeenCalledTimes(1);
    })

    it('Should send message via ServiceBus when message is sent', async () => {

        const topic = Core.getTopic('sampletopic', configuration);

        await topic.publish(queuemessage);
        expect(fakeLocalPublish).toHaveBeenCalledTimes(1);

    })

    it('Should listen to the said subscription appropriately', async () => {
        const topic = Core.getTopic('sampletopic', configuration);

        await topic.subscribe('sample-subscription', {
            onReceive(message: QueueMessage) { },
            onError(error: Error) { }
        });
        expect(fakeLocalSubscribe).toHaveBeenCalledTimes(1);
    })

    it('Should throw error when the client is not available', async () => {

        const topic = Core.getTopic('sampletopic', configuration);
        // force assigning null for client
        topic.client = undefined;
        const result = topic.subscribe('sample-subscription', {
            onReceive(message: QueueMessage) { },
            onError(error: Error) { }
        })
        const publishResult = topic.publish(queuemessage);
        await expect(result).rejects.toThrow(BadRequestResourceError);
        await expect(publishResult).rejects.toThrow(BadRequestResourceError);

    })

})

describe('Topic logging', () => {
    const queuemessage = QueueMessage.from({
        message: 'Sample message',
        messageId: '123',
        messageType: 'sample-event',
    });

    const createConfiguration = (loggingEnabled: boolean) => {
        const configuration = AzureQueueConfig.default();
        configuration.enableTopicLogging = loggingEnabled;
        return configuration;
    };

    beforeEach(() => {
        jest.clearAllMocks();
        process.env.ENABLE_TOPIC_LOGGING = 'false';
    });

    it('should log when publishing messages succeeds', async () => {
        const { logger, debug } = createFakeLogger();
        const configuration = createConfiguration(true);
        const topic = new Topic(configuration, 'sampletopic', 1, logger);

        await topic.publish(queuemessage);

        expect(debug).toHaveBeenCalledWith(
            expect.stringContaining('Publishing message'),
            expect.objectContaining({
                messageId: '123',
                messageType: 'sample-event',
            })
        );
        expect(debug).toHaveBeenCalledWith(
            expect.stringContaining('Message published'),
            expect.objectContaining({
                messageId: '123',
                messageType: 'sample-event',
            })
        );
    });

    it('should log when publish fails due to missing client', async () => {
        const { logger, debug } = createFakeLogger();
        const configuration = createConfiguration(true);
        const topic = new Topic(configuration, 'sampletopic', 1, logger);
        topic.client = undefined;

        await expect(topic.publish(queuemessage)).rejects.toThrow(BadRequestResourceError);

        const logCall = debug.mock.calls.find((call) => {
            const [message] = call;
            return typeof message === 'string' && message.includes('Publish attempted without initialized client');
        });

        expect(logCall).toBeTruthy();
    });

    it('should log when subscribe fails due to missing client', async () => {
        const { logger, debug } = createFakeLogger();
        const configuration = createConfiguration(true);
        const topic = new Topic(configuration, 'sampletopic', 1, logger);
        topic.client = undefined;

        await expect(topic.subscribe('sub', {
            onReceive(message: QueueMessage) { },
            onError(error: Error) { }
        })).rejects.toThrow(BadRequestResourceError);

        const logCall = debug.mock.calls.find((call) => {
            const [message] = call;
            return typeof message === 'string' && message.includes('Subscription attempted without initialized client');
        });

        expect(logCall).toBeTruthy();
    });

    it('should not log when topic logging is disabled', async () => {
        const { logger, debug } = createFakeLogger();
        const configuration = createConfiguration(false);
        const topic = new Topic(configuration, 'sampletopic', 1, logger);

        await topic.publish(queuemessage);

        expect(debug).not.toHaveBeenCalled();
    });
});
