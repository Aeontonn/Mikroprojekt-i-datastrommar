# Mikroprojekt i dataströmmar

Skapa Kafka-system med Producer och Consumer. Får realtidsdataström i terminalen eller i grafisk format.

## Vald API

**CoinGecko API** — realtidspriser för kryptovalutor (Bitcoin, Ethereum, Solana, Dogecoin, Cardano).
Ingen API-nyckel krävs, men har rate limits (ca 5-15 anrop/minut på gratisnivån utan nyckel), därför
pollas API:et var 30:e sekund i producern. Om du ser `429 Too Many Requests` i producer-loggen har du
tillfälligt överskridit gränsen — vänta en minut, det löser sig automatiskt.

## Arkitektur

```
CoinGecko API --(HTTP poll var 10:e sek)--> producer.py --(Kafka topic "crypto_prices")--> consumer_terminal.py
                                                                                        \-> consumer_chart.py (live graf)
```

- `producer.py` hämtar priser från CoinGecko och skickar varje läsning som ett JSON-meddelande till
  Kafka-topicet `crypto_prices`.
- `consumer_terminal.py` läser meddelanden och skriver ut dem formaterat i terminalen i realtid.
- `consumer_chart.py` läser meddelanden och ritar en live-uppdaterande graf (matplotlib) över
  prisutvecklingen.

## Förutsättningar

- Docker (för att köra Kafka lokalt)
- Python 3.10+

## Så här kör du

### 1. Starta Kafka

```bash
docker compose up -d
```

Vänta ~10 sekunder tills brokern är helt uppe.

### 2. Installera Python-beroenden

```bash
pip install -r requirements.txt
```

### 3. Starta producern (terminal 1)

```bash
python producer.py
```

### 4. Starta en eller båda consumers

Terminalvy (terminal 2):

```bash
python consumer_terminal.py
```

Grafisk vy (terminal 3):

```bash
python consumer_chart.py
```

### 5. Skärmdumpar för inlämning

Ta skärmdumpar av:
- Producer-terminalen som visar `[sent] ...`-meddelanden
- Consumer-terminalen med formaterad realtidsdata
- Grafen från `consumer_chart.py` med flera datapunkter

## Städa upp

```bash
docker compose down
```
