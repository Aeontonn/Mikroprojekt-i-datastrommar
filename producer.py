"""
Kafka producer that polls the CoinGecko API for cryptocurrency prices
and publishes each reading as a JSON message to a Kafka topic.
"""
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "crypto_prices"
POLL_INTERVAL_SECONDS = 30

COINGECKO_URL = "https://api.coingecko.com/api/v3/simple/price"
COINS = ["bitcoin", "ethereum", "solana", "dogecoin", "cardano"]
VS_CURRENCY = "usd"


def fetch_prices() -> dict:
    params = {
        "ids": ",".join(COINS),
        "vs_currencies": VS_CURRENCY,
        "include_24hr_change": "true",
    }
    response = requests.get(COINGECKO_URL, params=params, timeout=10)
    response.raise_for_status()
    return response.json()


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producer started. Polling CoinGecko every {POLL_INTERVAL_SECONDS}s -> topic '{TOPIC}'")

    while True:
        try:
            prices = fetch_prices()
            message = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "prices": prices,
            }
            producer.send(TOPIC, value=message)
            producer.flush()
            print(f"[sent] {message}")
        except requests.RequestException as exc:
            print(f"[error] Failed to fetch prices: {exc}")

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
