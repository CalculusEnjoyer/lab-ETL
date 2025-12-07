package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

type SensorData struct {
	SensorID    string    `json:"sensor_id"`
	Latitude    float64   `json:"latitude"`
	Longitude   float64   `json:"longitude"`
	CO2         float64   `json:"co2"`
	PM25        float64   `json:"pm25"`
	Temperature float64   `json:"temperature"`
	Humidity    float64   `json:"humidity"`
	Timestamp   time.Time `json:"timestamp"`
}

type ProcessedData struct {
	SensorData
	Status string
}

type TelegramBot struct {
	token      string
	chatID     string
	httpClient *http.Client
	lastAlert  map[string]time.Time
	mu         sync.Mutex
}

type TelegramMessage struct {
	ChatID    string `json:"chat_id"`
	Text      string `json:"text"`
	ParseMode string `json:"parse_mode,omitempty"`
}

func NewTelegramBot(token, chatID string) *TelegramBot {
	return &TelegramBot{
		token:      token,
		chatID:     chatID,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		lastAlert:  make(map[string]time.Time),
	}
}

func (tb *TelegramBot) SendMessage(text string) error {
	if tb.token == "" || tb.chatID == "" || tb.token == "mock-token" {
		log.Println("Telegram not configured, skipping alert")
		return nil
	}

	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", tb.token)

	message := TelegramMessage{
		ChatID:    tb.chatID,
		Text:      text,
		ParseMode: "Markdown",
	}

	jsonData, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %v", err)
	}

	resp, err := tb.httpClient.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return fmt.Errorf("failed to send request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram API returned status %d", resp.StatusCode)
	}

	return nil
}

func (tb *TelegramBot) SendAlertWithRateLimit(sensorID string, data SensorData) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	lastTime, exists := tb.lastAlert[sensorID]
	if exists && time.Since(lastTime) < 5*time.Minute {
		log.Printf("Rate limit: Skipping alert for %s (last alert was %.0f seconds ago)",
			sensorID, time.Since(lastTime).Seconds())
		return
	}

	message := fmt.Sprintf(
		"🚨 *КРИТИЧНЕ ЗАБРУДНЕННЯ ПОВІТРЯ*\n\n"+
			"📍 Датчик: `%s`\n"+
			"📊 CO2: *%.1f ppm*\n"+
			"💨 PM2.5: *%.1f µg/m³*\n"+
			"🌡 Температура: %.1f°C\n"+
			"💧 Вологість: %.0f%%\n\n"+
			"⏰ Час: %s\n\n"+
			"⚠️ Рекомендується уникати перебування на вулиці!\n\n"+
			"🔍 *Ймовірна причина:* Ілля знову забив підгорілий кальян 🪔💨",
		sensorID,
		data.CO2,
		data.PM25,
		data.Temperature,
		data.Humidity,
		data.Timestamp.Format("15:04:05 02.01.2006"),
	)

	err := tb.SendMessage(message)
	if err != nil {
		log.Printf("Failed to send Telegram alert: %v", err)
	} else {
		log.Printf("✅ Telegram alert sent for %s", sensorID)
		tb.lastAlert[sensorID] = time.Now()
	}
}

var telegramBot *TelegramBot

func main() {
	// 1. Configuration
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	topic := os.Getenv("TOPIC")
	dbHost := os.Getenv("DB_HOST")
	dbUser := os.Getenv("DB_USER")
	dbPass := os.Getenv("DB_PASSWORD")
	dbName := os.Getenv("DB_NAME")
	telegramToken := os.Getenv("TELEGRAM_TOKEN")
	telegramChatID := os.Getenv("TELEGRAM_CHAT_ID")

	if kafkaBroker == "" {
		kafkaBroker = "localhost:29092"
	}
	if topic == "" {
		topic = "air-quality-readings"
	}

	telegramBot = NewTelegramBot(telegramToken, telegramChatID)
	if telegramToken != "" && telegramToken != "mock-token" {
		log.Printf("Telegram bot initialized for chat ID: %s", telegramChatID)
	} else {
		log.Println("Telegram bot not configured (will only log alerts)")
	}

	// 2. Connect to DB
	connStr := fmt.Sprintf("host=%s user=%s password=%s dbname=%s sslmode=disable",
		dbHost, dbUser, dbPass, dbName)

	var db *sql.DB
	var err error

	// Retry loop for DB connection
	for i := 0; i < 10; i++ {
		db, err = sql.Open("postgres", connStr)
		if err == nil {
			err = db.Ping()
			if err == nil {
				log.Println("Successfully connected to Database")
				break
			}
		}
		log.Printf("Waiting for DB... (%v)", err)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("Could not connect to DB: %v", err)
	}
	defer db.Close()

	// 3. Connect to Kafka Reader
	log.Printf("Connecting to Kafka: %s, Topic: %s", kafkaBroker, topic)
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    topic,
		GroupID:  "processor-group",
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	defer r.Close()

	log.Println("Starting processor loop...")

	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Error reading message: %v", err)
			continue // Or break? usually continue
		}

		var data SensorData
		if err := json.Unmarshal(m.Value, &data); err != nil {
			log.Printf("Error unmarshalling JSON: %v", err)
			continue
		}

		// 4. Validation
		if !isValid(data) {
			log.Printf("Validation failed for sensor %s: Temp=%.2f, CO2=%.2f. Discarding.", data.SensorID, data.Temperature, data.CO2)
			continue
		}

		// 5. Processing / Enrichment
		status := determineStatus(data)

		// 6. Alerting
		if status == "Critical" {
			sendAlert(data)
		}

		// 7. Save to DB
		query := `
			INSERT INTO readings (sensor_id, latitude, longitude, co2_level, pm25_level, temperature, humidity, status, recorded_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`
		_, err = db.Exec(query, data.SensorID, data.Latitude, data.Longitude, data.CO2, data.PM25, data.Temperature, data.Humidity, status, data.Timestamp)
		if err != nil {
			log.Printf("Error inserting into DB: %v", err)
		} else {
			// log.Printf("Processed and saved data for %s", data.SensorID)
		}
	}
}

func isValid(d SensorData) bool {
	// Temperature: -50 to +60 C
	if d.Temperature < -50 || d.Temperature > 60 {
		return false
	}
	// Humidity: 0 to 100 %
	if d.Humidity < 0 || d.Humidity > 100 {
		return false
	}
	// CO2: must be positive
	if d.CO2 < 0 {
		return false
	}
	// PM2.5: must be non-negative
	if d.PM25 < 0 {
		return false
	}
	return true
}

func determineStatus(d SensorData) string {
	// Simple logic
	// CO2 > 1000 is bad. PM2.5 > 50 is bad.
	if d.CO2 > 1000 || d.PM25 > 50 {
		return "Critical"
	}
	if d.CO2 > 800 || d.PM25 > 35 {
		return "Warning"
	}
	return "Good"
}

func sendAlert(d SensorData) {
	log.Printf("🚨 CRITICAL ALERT: Pollution high at %s (CO2: %.2f, PM2.5: %.2f)", d.SensorID, d.CO2, d.PM25)
	telegramBot.SendAlertWithRateLimit(d.SensorID, d)
}
