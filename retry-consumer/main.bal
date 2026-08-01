import ballerina/lang.runtime;
import ballerina/log;
import ballerina/time;
import ballerinax/kafka;

configurable string kafkaBootstrapServers = "localhost:9092";
configurable string saslUsername = "trade_client";
configurable string saslPassword = "trade-client-secret";

const string RETRY_TOPIC = "trade-events-retry-30s";
const string DLT_TOPIC = "trade-events.DLT";
const string GROUP_ID = "trade-retry-30s-group";

type TradeEvent record {|
    string tradeId;
    string symbol;
    int quantity;
    decimal price;
    string failureMode = "none";
|};

function readHeaderString(kafka:BytesConsumerRecord rec, string key) returns string|error {
    byte[]|byte[][]? val = rec.headers[key];
    if val is byte[] {
        return check string:fromBytes(val);
    }
    return error(string `missing or malformed header: ${key}`);
}

public function main() returns error? {
    kafka:ConsumerConfiguration consumerConfigs = {
        groupId: GROUP_ID,
        topics: [RETRY_TOPIC],
        autoCommit: false,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            username: saslUsername,
            password: saslPassword,
            mechanism: kafka:AUTH_SASL_PLAIN
        }
    };
    kafka:Consumer retryConsumer = check new (kafkaBootstrapServers, consumerConfigs);

    kafka:Producer dltProducer = check new (kafkaBootstrapServers, {
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            username: saslUsername,
            password: saslPassword,
            mechanism: kafka:AUTH_SASL_PLAIN
        }
    });

    log:printInfo("retry-tier consumer started", topic = RETRY_TOPIC, group = GROUP_ID);

    while true {
        kafka:BytesConsumerRecord[] records = check retryConsumer->poll(1);

        foreach kafka:BytesConsumerRecord kafkaRecord in records {
            kafka:PartitionOffset recordOffset = kafkaRecord.offset;
            kafka:TopicPartition tp = recordOffset.partition;

            int dueAt = check int:fromString(check readHeaderString(kafkaRecord, "due-at"));
            int nowSeconds = time:utcNow()[0];

            if nowSeconds < dueAt {
                int remaining = dueAt - nowSeconds;
                log:printInfo("not due yet - seeking back and pausing this partition",
                        offset = recordOffset.offset, remainingSeconds = remaining);
                // Rewind to this exact offset so it is redelivered once resumed - pause()
                // alone does not do that, since poll() already advanced past it in memory.
                check retryConsumer->seek(recordOffset);
                check retryConsumer->pause([tp]);
                runtime:sleep(<decimal>remaining);
                check retryConsumer->resume([tp]);
                continue;
            }

            string rawPayload = check string:fromBytes(kafkaRecord.value);
            TradeEvent|error tradeEvent = rawPayload.fromJsonStringWithType();
            if tradeEvent is error {
                log:printError("discarding unreadable trade event on retry topic", offset = recordOffset.offset,
                        'error = tradeEvent);
                check retryConsumer->'commit();
                continue;
            }

            if tradeEvent.failureMode == "always" {
                log:printWarn("SIMULATED FAILURE on retry topic - attempts exhausted, routing to DLT",
                        tradeId = tradeEvent.tradeId, offset = recordOffset.offset);
                check dltProducer->send({
                    topic: DLT_TOPIC,
                    value: rawPayload.toBytes(),
                    headers: {
                        "dlt-orig-topic": check readHeaderString(kafkaRecord, "orig-topic"),
                        "dlt-orig-partition": check readHeaderString(kafkaRecord, "orig-partition"),
                        "dlt-orig-offset": check readHeaderString(kafkaRecord, "orig-offset"),
                        "dlt-reason": "retry topic attempts exhausted"
                    }
                });
            } else {
                log:printInfo("processed trade event via retry topic", tradeId = tradeEvent.tradeId,
                        symbol = tradeEvent.symbol, offset = recordOffset.offset);
            }
            check retryConsumer->'commit();
        }
    }
}
