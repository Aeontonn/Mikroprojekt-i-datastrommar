"""
Kafka consumer that reads crypto price messages from the topic
and plots a live-updating chart of prices over time (matplotlib).
"""
import json
from collections import defaultdict, deque

import matplotlib.pyplot as plt
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "crypto_prices"
HISTORY_LENGTH = 30  # number of readings kept per coin


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="chart-viewer",
    )

    timestamps = deque(maxlen=HISTORY_LENGTH)
    history = defaultdict(lambda: deque(maxlen=HISTORY_LENGTH))

    plt.ion()
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.set_title("Realtids kryptopriser (CoinGecko -> Kafka)")
    fig.canvas.manager.set_window_title("Kryptopriser - live")
    plt.show(block=False)
    plt.pause(0.1)

    print(f"Chart consumer started. Listening on topic '{TOPIC}'...")

    for record in consumer:
        data = record.value
        timestamps.append(data["timestamp"][11:19])  # HH:MM:SS
        for coin, values in data["prices"].items():
            history[coin].append(values.get("usd"))

        ax.clear()
        for coin, values in history.items():
            ax.plot(list(timestamps)[-len(values):], list(values), marker="o", label=coin)

        ax.set_title("Realtids kryptopriser (CoinGecko -> Kafka)")
        ax.set_xlabel("Tid")
        ax.set_ylabel("Pris (USD)")
        ax.legend(loc="upper left")
        ax.tick_params(axis="x", rotation=45)
        fig.tight_layout()
        plt.pause(0.1)


if __name__ == "__main__":
    main()
