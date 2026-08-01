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

    // TRADE-003 is the one the consumer is rigged to fail on its first two attempts,
    // so its offset can be watched being redelivered via seek().
    TradeEvent[] trades = [
        {tradeId: "TRADE-001", symbol: "IBM", quantity: 100, price: 145.20d},
        {tradeId: "TRADE-002", symbol: "MSFT", quantity: 50, price: 310.55d},
        {tradeId: "TRADE-003", symbol: "AAPL", quantity: 75, price: 189.10d},
        {tradeId: "TRADE-004", symbol: "GOOG", quantity: 20, price: 2750.00d},
        {tradeId: "TRADE-005", symbol: "AMZN", quantity: 30, price: 3400.75d}
    ];

    foreach TradeEvent trade in trades {
        check producer->send({topic: TOPIC, value: trade.toJsonString().toBytes()});
        log:printInfo("published trade event", tradeId = trade.tradeId);
    }
    check producer->'flush();
    check producer->close();
    log:printInfo("all trade events published");
}
