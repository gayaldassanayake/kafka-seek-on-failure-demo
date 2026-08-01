import ballerina/log;
import ballerinax/kafka;

configurable string kafkaBootstrapServers = "localhost:9092";
configurable string saslUsername = "trade_client";
configurable string saslPassword = "trade-client-secret";

const string TOPIC = "trade-events";
const string GROUP_ID = "trade-processor-group";

// The tradeId this demo is rigged to fail processing for, on its first
// FAILURES_BEFORE_SUCCESS attempts, so the seek()-on-failure behaviour is observable.
const string FLAKY_TRADE_ID = "TRADE-003";
const int FAILURES_BEFORE_SUCCESS = 2;

// tradeId -> number of processing attempts made so far.
map<int> attemptCounts = {};

type TradeEvent record {|
    string tradeId;
    string symbol;
    int quantity;
    decimal price;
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

            if tradeEvent.tradeId == FLAKY_TRADE_ID && attempt <= FAILURES_BEFORE_SUCCESS {
                log:printWarn("SIMULATED FAILURE - seeking back to retry this offset",
                        tradeId = tradeEvent.tradeId, offset = recordOffset.offset, attempt = attempt);
                kafka:Error? seekResult = caller->seek(recordOffset);
                if seekResult is kafka:Error {
                    log:printError("failed to seek back for retry", 'error = seekResult);
                }
                return;
            }

            log:printInfo("processed trade event", tradeId = tradeEvent.tradeId, symbol = tradeEvent.symbol,
                    offset = recordOffset.offset, attempt = attempt);
        }
        check caller->'commit();
        log:printInfo("batch committed");
    }
}
