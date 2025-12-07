package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

type SensorData struct {
	SensorID    string    `json:"sensor_id"`
	Latitude    float64   `json:"latitude"`
	Longitude   float64   `json:"longitude"`
	CO2         float64   `json:"co2"`         // ppm
	PM25        float64   `json:"pm25"`        // µg/m³
	Temperature float64   `json:"temperature"` // Celsius
	Humidity    float64   `json:"humidity"`    // %
	Timestamp   time.Time `json:"timestamp"`
}

type SensorConfig struct {
	ID  string
	Lat float64
	Lon float64
}

var sensors = []SensorConfig{
	{"sensor-01-shevchenko-center", 50.4501, 30.5234},
	{"sensor-02-khreshchatyk", 50.4476, 30.5236},
	{"sensor-03-maidan", 50.4504, 30.5245},
	{"sensor-04-podil-kontraktova", 50.4651, 30.5169},
	{"sensor-05-podil-poshtova", 50.4621, 30.5211},
	{"sensor-06-pechersk-lavra", 50.4345, 30.5579},
	{"sensor-07-pechersk-arsenalna", 50.4428, 30.5467},
	{"sensor-08-pechersk-klovska", 50.4401, 30.5334},
	{"sensor-09-obolon-heroiv", 50.5101, 30.4981},
	{"sensor-10-obolon-minska", 50.5201, 30.4971},
	{"sensor-11-obolon-petrivka", 50.5051, 30.4821},
	{"sensor-12-darnytsia-levoberezh", 50.4501, 30.6134},
	{"sensor-13-darnytsia-livoberezh", 50.4421, 30.6334},
	{"sensor-14-darnytsia-kharkivska", 50.4321, 30.6534},
	{"sensor-15-dnipro-hidropark", 50.4651, 30.5734},
	{"sensor-16-sviatoshyn-akadem", 50.4551, 30.4434},
	{"sensor-17-sviatoshyn-zhytomyr", 50.4501, 30.4134},
	{"sensor-18-solomyanka-victory", 50.4251, 30.4834},
	{"sensor-19-solomyanka-boryspil", 50.4151, 30.4934},
	{"sensor-20-holosiiv-vasilkivska", 50.4001, 30.5134},
	{"sensor-21-holosiiv-teremky", 50.3851, 30.4534},
	{"sensor-22-holosiiv-forest", 50.3801, 30.5034},
	{"sensor-23-desnyanskyi-lisnyi", 50.5251, 30.5634},
	{"sensor-24-desnyanskyi-troiesh", 50.5351, 30.6134},
	{"sensor-25-desnyanskyi-vygurivsh", 50.5451, 30.5934},
	{"sensor-26-vynohradar-borshahiv", 50.4751, 30.3934},
	{"sensor-27-lukyanivska-metro", 50.4601, 30.4934},
	{"sensor-28-tarasa-shevchenka-univ", 50.4551, 30.5034},
	{"sensor-29-bessarabska-square", 50.4401, 30.5234},
	{"sensor-30-vydubychi", 50.4151, 30.5534},
}

func main() {
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	topic := os.Getenv("TOPIC")

	if kafkaBroker == "" {
		kafkaBroker = "localhost:29092"
	}
	if topic == "" {
		topic = "air-quality-readings"
	}

	log.Printf("Starting producer. Broker: %s, Topic: %s", kafkaBroker, topic)

	// Wait for Kafka to be ready
	time.Sleep(10 * time.Second)

	w := &kafka.Writer{
		Addr:     kafka.TCP(kafkaBroker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	for {
		for _, s := range sensors {
			data := generateSensorData(s)
			jsonData, err := json.Marshal(data)
			if err != nil {
				log.Printf("Error marshalling data: %v", err)
				continue
			}

			err = w.WriteMessages(context.Background(),
				kafka.Message{
					Key:   []byte(s.ID),
					Value: jsonData,
				},
			)
			if err != nil {
				log.Printf("Error writing to kafka: %v", err)
			} else {
				log.Printf("Sent data for %s: Temp=%.2f CO2=%.2f", s.ID, data.Temperature, data.CO2)
			}
		}
		time.Sleep(2 * time.Second)
	}
}

func generateSensorData(config SensorConfig) SensorData {
	// Base values with some randomness
	co2 := 400.0 + rand.Float64()*100.0
	pm25 := 10.0 + rand.Float64()*20.0
	temp := 15.0 + rand.Float64()*10.0
	humidity := 40.0 + rand.Float64()*20.0

	// Introduce glitches (anomalies) occasionally (5% chance)
	if rand.Float64() < 0.05 {
		typeOfGlitch := rand.Intn(3)
		switch typeOfGlitch {
		case 0:
			temp = 200.0 // Impossible temp
		case 1:
			co2 = -50.0 // Negative CO2
		case 2:
			humidity = 150.0 // > 100% humidity
		}
	} else {
		// Simulate occasional pollution spikes (10% chance)
		if rand.Float64() < 0.10 {
			co2 += 400
			pm25 += 100
		}
	}

	return SensorData{
		SensorID:    config.ID,
		Latitude:    config.Lat,
		Longitude:   config.Lon,
		CO2:         co2,
		PM25:        pm25,
		Temperature: temp,
		Humidity:    humidity,
		Timestamp:   time.Now(),
	}
}
