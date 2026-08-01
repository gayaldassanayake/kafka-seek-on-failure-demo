import ballerina/log;
import ballerinax/kafka;

configurable string kafkaBootstrapServers = "localhost:9092";
configurable string saslUsername = "trade_client";
configurable string saslPassword = "trade-client-secret";

const string TOPIC = "trade-events";

type TradeEvent record {|
    string tradeId;
    string symbol;
    int quantity;
    decimal price;
    // "none": always succeeds.
    // "transient": fails the consumer's blocking (seek()) retries, then succeeds.
    // "persistent": fails every blocking retry, clears once it reaches the retry topic.
    // "always": fails everywhere, including the retry topic, and lands in the DLT.
    string failureMode = "none";
|};

public function main() returns error? {
    kafka:ProducerConfiguration producerConfigs = {
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            username: saslUsername,
            password: saslPassword,
            mechanism: kafka:AUTH_SASL_PLAIN
        }
    };
    kafka:Producer producer = check new (kafkaBootstrapServers, producerConfigs);

    TradeEvent[] trades = [
        {tradeId: "TRADE-001", symbol: "IBM", quantity: 100, price: 145.20d},
        {tradeId: "TRADE-002", symbol: "MSFT", quantity: 50, price: 310.55d},
        {tradeId: "TRADE-003", symbol: "AAPL", quantity: 75, price: 189.10d, failureMode: "transient"},
        {tradeId: "TRADE-004", symbol: "GOOG", quantity: 20, price: 2750.00d, failureMode: "persistent"},
        {tradeId: "TRADE-005", symbol: "AMZN", quantity: 30, price: 3400.75d},
        {tradeId: "TRADE-006", symbol: "TSLA", quantity: 15, price: 812.40d, failureMode: "always"}
    ];

    foreach TradeEvent trade in trades {
        check producer->send({topic: TOPIC, value: trade.toJsonString().toBytes()});
        log:printInfo("published trade event", tradeId = trade.tradeId);
    }
    check producer->'flush();
    check producer->close();
    log:printInfo("all trade events published");
}
