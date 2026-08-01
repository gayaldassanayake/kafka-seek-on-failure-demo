import ballerina/log;
import ballerina/time;
import ballerinax/kafka;

configurable string kafkaBootstrapServers = "localhost:9092";
configurable string saslUsername = "trade_client";
configurable string saslPassword = "trade-client-secret";

const string TOPIC = "trade-events";
const string RETRY_TOPIC = "trade-events-retry-30s";
const string GROUP_ID = "trade-processor-group";

// How many times a failure is retried in place, via seek(), before this consumer
// gives up blocking the partition and hands the record off to the retry topic instead.
const int BLOCKING_RETRY_LIMIT = 2;
const int RETRY_DELAY_SECONDS = 30;

// tradeId -> number of processing attempts made so far, in this consumer only.
map<int> attemptCounts = {};

type TradeEvent record {|
    string tradeId;
    string symbol;
    int quantity;
    decimal price;
    string failureMode = "none";
|};

kafka:ConsumerConfiguration consumerConfigs = {
    groupId: GROUP_ID,
    topics: [TOPIC],
    pollingInterval: 1,
    autoCommit: false,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        username: saslUsername,
        password: saslPassword,
        mechanism: kafka:AUTH_SASL_PLAIN
    }
};

listener kafka:Listener tradeEventListener = new (kafkaBootstrapServers, consumerConfigs);

// Used only to hand a record off to the retry topic - a separate, non-blocking concern
// from the kafka:Listener above.
final kafka:Producer retryProducer = check new (kafkaBootstrapServers, {
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        username: saslUsername,
        password: saslPassword,
        mechanism: kafka:AUTH_SASL_PLAIN
    }
});

service on tradeEventListener {

    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        foreach kafka:BytesConsumerRecord kafkaRecord in records {
            kafka:PartitionOffset recordOffset = kafkaRecord.offset;
            string rawPayload = check string:fromBytes(kafkaRecord.value);

            TradeEvent|error tradeEvent = rawPayload.fromJsonStringWithType();
            if tradeEvent is error {
                log:printError("discarding unreadable trade event", offset = recordOffset.offset, 'error = tradeEvent);
                continue;
            }

            int attempt = (attemptCounts[tradeEvent.tradeId] ?: 0) + 1;
            attemptCounts[tradeEvent.tradeId] = attempt;

            boolean succeeds = tradeEvent.failureMode == "none"
                || (tradeEvent.failureMode == "transient" && attempt > BLOCKING_RETRY_LIMIT);

            if succeeds {
                log:printInfo("processed trade event", tradeId = tradeEvent.tradeId, symbol = tradeEvent.symbol,
                        offset = recordOffset.offset, attempt = attempt);
                continue;
            }

            if attempt <= BLOCKING_RETRY_LIMIT {
                log:printWarn("SIMULATED FAILURE - blocking retry via seek()",
                        tradeId = tradeEvent.tradeId, offset = recordOffset.offset, attempt = attempt);
                kafka:Error? seekResult = caller->seek(recordOffset);
                if seekResult is kafka:Error {
                    log:printError("failed to seek back for retry", 'error = seekResult);
                }
                return;
            }

            // Blocking-retry budget exhausted. Rather than keep blocking this partition,
            // hand the record to the (non-blocking) retry topic and move on.
            log:printWarn("blocking retries exhausted - escalating to retry topic",
                    tradeId = tradeEvent.tradeId, offset = recordOffset.offset, topic = RETRY_TOPIC);
            int dueAt = time:utcNow()[0] + RETRY_DELAY_SECONDS;
            check retryProducer->send({
                topic: RETRY_TOPIC,
                value: rawPayload.toBytes(),
                headers: {
                    "due-at": dueAt.toString(),
                    "orig-topic": recordOffset.partition.topic,
                    "orig-partition": recordOffset.partition.partition.toString(),
                    "orig-offset": recordOffset.offset.toString()
                }
            });
        }
        check caller->'commit();
        log:printInfo("batch committed");
    }
}
