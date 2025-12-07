# Air Quality ETL Lab - Kyiv Sensor Network

⚡ **[Quick Start for Team Members →](QUICKSTART.md)**

## 📊 Project Overview
Real-time air quality monitoring system for Kyiv with **30 sensors** distributed across the city. The system processes streaming data, validates sensor readings, triggers alerts for critical pollution levels, and provides comprehensive visualization dashboards.

## 🏗️ Architecture

### Components
1. **Producer (Go)**: Simulates 30 air quality sensors across Kyiv districts
2. **Kafka**: Message streaming platform for sensor data
3. **Processor (Go)**: ETL pipeline with validation, enrichment, and alerting
4. **PostgreSQL**: Time-series data storage
5. **Grafana**: Interactive visualization dashboards

### Data Flow
```
Sensors → Kafka → Processor → PostgreSQL → Grafana
                      ↓
                  Alerting
```

## 🎯 Features

### Data Generation
- **30 sensors** covering all major Kyiv districts:
  - Shevchenko, Podil, Pechersk
  - Obolon, Darnytsia, Desnyanskyi
  - Holosiiv, Solomyanka, Sviatoshyn
  - And more...
- Simulates realistic patterns: CO2, PM2.5, Temperature, Humidity
- Introduces anomalies (5% glitch rate) and pollution spikes (10% chance)

### Data Processing
- **Validation**: Filters impossible values
  - Temperature: -50°C to +60°C
  - Humidity: 0% to 100%
  - CO2 & PM2.5: non-negative
- **Enrichment**: Calculates status levels
  - **Good**: Normal air quality
  - **Warning**: Elevated pollution (CO2 > 800 or PM2.5 > 35)
  - **Critical**: Dangerous levels (CO2 > 1000 or PM2.5 > 50)
- **Alerting**: Real-time Telegram notifications
  - 🚨 Instant alerts when pollution becomes critical
  - 📊 Includes CO2, PM2.5, temperature, and humidity levels
  - ⏱️ Rate limiting: Max 1 alert per sensor every 5 minutes
  - 📍 Shows which sensor detected the problem

### Visualization Dashboards
1. **Real-Time Pollution Map**
   - 30 sensor locations across Kyiv
   - **Color-coded by pollution level**: 🟢 Green → 🟡 Yellow → 🟠 Orange → 🔴 Red
   
2. **Gauges**
   - Average CO2 (last 5 min)
   - Average PM2.5 (last 5 min)
   
3. **Critical Alerts Counter**
   - Shows number of critical events in the last hour
   
4. **Status Distribution** (Pie Chart)
   - Breakdown of Good/Warning/Critical readings
   
5. **Air Quality Trends** (Time Series)
   - CO2 and PM2.5 levels over time
   
6. **Temperature & Humidity Trends**
   - Climate conditions monitoring
   
7. **Recent Critical Alerts Table**
   - Detailed list of recent critical pollution events
   
8. **Top 15 Polluted Sensors** (Bar Chart)
   - Ranked by pollution index
   
9. **Temperature vs Pollution Correlation**
   - Scatter plot showing relationship

## 🚀 Quick Start

### Prerequisites
- Docker
- Docker Compose
- (Optional) Telegram account for alerts

### 🔐 Setup Environment Variables

**Important:** This project uses environment variables for secrets (Telegram tokens). Never commit `.env` to Git!

1. **Create your `.env` file:**
   ```bash
   cp ENV_TEMPLATE.md .env
   ```

2. **Get your Telegram credentials:**
   - Bot Token: Message `@BotFather` on Telegram
   - Chat ID: Run `./setup_telegram.sh` after messaging your bot

3. **Edit `.env` with your values:**
   ```bash
   TELEGRAM_TOKEN=your_token_here
   TELEGRAM_CHAT_ID=your_chat_id_here
   ```

📖 **[Full Environment Setup Guide](ENV_SETUP.md)**

### Setup Telegram Alerts (Optional but Recommended)

The system can send real-time alerts to your Telegram when pollution levels are critical.

📖 **[Full Telegram Setup Guide](TELEGRAM_SETUP.md)**

**Step 1: Start a chat with the bot**
1. Open Telegram
2. Search for: `@kyiv_air_quality_alert_bot`
3. Click "START" and send any message (e.g., "Hello")

**Step 2: Get your Chat ID**

Option A - Automatic (recommended):
```bash
make setup-telegram
```

Option B - Manual:
```bash
chmod +x setup_telegram.sh
./setup_telegram.sh
```

Option C - Direct API call:
```bash
curl https://api.telegram.org/bot${TELEGRAM_TOKEN}/getUpdates
```
Look for `"chat":{"id":XXXXXXXXX}` in the response and copy your Chat ID.

**Step 3: Set your Chat ID**
```bash
export TELEGRAM_CHAT_ID=YOUR_CHAT_ID
```

**Step 4: Test your setup (optional)**
```bash
make test-telegram
# You should receive a test message in Telegram
```

### Run the System

**Option A - Automated (Recommended):**
```bash
./start.sh
```
This script will guide you through the entire setup process.

**Option B - Manual:**
```bash
# Start all services
docker-compose up --build

# Wait 30-60 seconds for initialization

# Access Grafana
open http://localhost:3000
```

**Option C - Using Make:**
```bash
make build
```

**Note:** If you skip the Telegram setup, the system will still work but alerts will only appear in logs.

### Grafana Access
- **URL**: http://localhost:3000
- **Username**: `admin`
- **Password**: `admin`
- **Dashboard**: "Kyiv Air Quality Monitoring"

### Monitoring Logs
```bash
# View producer logs (sensor data generation)
docker-compose logs -f producer

# View processor logs (validation & alerts)
docker-compose logs -f processor

# View all logs
docker-compose logs -f
```

### Stopping the System
```bash
docker-compose down
```

## 📁 Project Structure
```
laba_ETL/
├── docker-compose.yml          # Infrastructure orchestration
├── producer/
│   ├── main.go                 # Sensor simulator (30 sensors)
│   ├── go.mod
│   └── Dockerfile
├── processor/
│   ├── main.go                 # ETL logic
│   ├── go.mod
│   └── Dockerfile
├── postgres/
│   └── init.sql                # Database schema
├── grafana/
│   └── provisioning/
│       ├── datasources/
│       │   └── datasource.yml  # PostgreSQL connection
│       └── dashboards/
│           ├── dashboard.yml   # Dashboard config
│           └── air_quality.json # Dashboard definition
└── README.md
```

## 🛠️ Tech Stack
- **Go 1.21**: High-performance data processing
- **Apache Kafka**: Distributed streaming
- **PostgreSQL 15**: Relational database with time-series optimization
- **Grafana**: Data visualization
- **Docker & Docker Compose**: Containerization

## 📊 Data Model

### Sensor Reading
```json
{
  "sensor_id": "sensor-01-shevchenko-center",
  "latitude": 50.4501,
  "longitude": 30.5234,
  "co2": 450.5,
  "pm25": 15.2,
  "temperature": 18.3,
  "humidity": 55.0,
  "timestamp": "2024-12-07T10:30:00Z"
}
```

### Database Schema
```sql
readings (
  id SERIAL PRIMARY KEY,
  sensor_id VARCHAR(50),
  latitude DOUBLE PRECISION,
  longitude DOUBLE PRECISION,
  co2_level DOUBLE PRECISION,
  pm25_level DOUBLE PRECISION,
  temperature DOUBLE PRECISION,
  humidity DOUBLE PRECISION,
  status VARCHAR(20),  -- Good/Warning/Critical
  recorded_at TIMESTAMP,
  created_at TIMESTAMP
)
```

## 🎓 Lab Requirements Checklist
- ✅ Stream data ingestion (Kafka)
- ✅ Data validation (anomaly filtering)
- ✅ Field processing (status enrichment)
- ✅ Conditional logic (alert triggering)
- ✅ Database storage (PostgreSQL)
- ✅ Analytics dashboard (Grafana)
- ✅ One-button deployment (Docker Compose)

## 🔧 Configuration

### Environment Variables
- `KAFKA_BROKER`: Kafka broker address
- `TOPIC`: Kafka topic name
- `DB_HOST`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`: Database connection
- `TELEGRAM_TOKEN`, `TELEGRAM_CHAT_ID`: Alert notifications (mock)

### Customization
- Adjust sensor count in `producer/main.go`
- Modify validation thresholds in `processor/main.go`
- Customize dashboards in Grafana UI (changes auto-save)

## 📈 Performance
- Processes 30 sensors × 0.5 Hz = **15 readings/second**
- Sub-second latency from sensor to dashboard
- Grafana auto-refresh every 5-30 seconds

## 🐛 Troubleshooting

### Telegram Alerts Not Working
```bash
# Check if Chat ID is set
echo $TELEGRAM_CHAT_ID

# Check processor logs
docker-compose logs processor | grep -i telegram

# Test if you've messaged the bot
curl https://api.telegram.org/${TELEGRAM_TOKEN}/getUpdates

# Restart processor with new Chat ID
docker-compose restart processor
```

**Example Telegram Alert:**
```
🚨 КРИТИЧНЕ ЗАБРУДНЕННЯ ПОВІТРЯ

📍 Датчик: sensor-01-shevchenko-center
📊 CO2: 1245.3 ppm
💨 PM2.5: 87.5 µg/m³
🌡 Температура: 18.5°C
💧 Вологість: 62%

⏰ Час: 14:23:15 07.12.2024

⚠️ Рекомендується уникати перебування на вулиці!

🔍 Ймовірна причина: Ілля знову забив підгорілий кальян 🪔💨
```

### Kafka Connection Issues
```bash
# Check Kafka is running
docker-compose logs kafka

# Restart services
docker-compose restart producer processor
```

### Database Connection Issues
```bash
# Check Postgres is running
docker-compose logs postgres

# Verify database exists
docker exec -it postgres psql -U user -d air_quality -c "\dt"
```

### No Data in Grafana
1. Wait 1-2 minutes for data accumulation
2. Adjust time range (top-right corner)
3. Check processor logs for errors

## 🔐 Security & Secrets

**⚠️ IMPORTANT:** This repository does NOT contain any secrets or tokens. 

All sensitive credentials are stored in `.env` file which is:
- ✅ In `.gitignore` (never committed)
- ✅ Created from `ENV_TEMPLATE.md`
- ✅ Loaded by Docker Compose automatically

**Before running, you must:**
1. Create `.env` file from template
2. Add your own Telegram bot token and Chat ID

See [ENV_SETUP.md](ENV_SETUP.md) and [SECRETS_REMOVED.md](SECRETS_REMOVED.md) for details.

## 📝 License
Educational project for university lab work.
