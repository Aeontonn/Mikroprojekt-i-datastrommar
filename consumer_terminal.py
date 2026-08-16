"""
Kafka consumer that reads crypto price messages from the topic
and prints a formatted, real-time view to the terminal.
"""
import json

from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "crypto_prices"


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="terminal-viewer",
    )
    print(f"Consumer started. Listening on topic '{TOPIC}'...\n")

    for record in consumer:
        data = record.value
        print(f"--- {data['timestamp']} ---")
        for coin, values in data["prices"].items():
            price = values.get("usd")
            change = values.get("usd_24h_change")
            arrow = "up" if change and change >= 0 else "down"
            print(f"  {coin:10s} ${price:>12,.2f}   24h: {change:+.2f}% ({arrow})")
        print()


if __name__ == "__main__":
    main()
