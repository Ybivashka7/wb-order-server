package kafkaadm

import (
	"context"
	"log"
	"net"
	"strconv"

	"github.com/segmentio/kafka-go"
)

const (
	kafkaBroker = "localhost:9092"
	kafkaTopic  = "orders"
)

// CreateKafkaTopic подключается к брокеру Kafka и создает топик, если он не существует.
func CreateKafkaTopic() {
	controllerConn := getKafkaControllerConnection()
	defer controllerConn.Close()

	topicConfigs := configureKafkaTopic()

	err := controllerConn.CreateTopics(topicConfigs...)
	if err != nil {
		if err.Error() != "topic already exists" {
			log.Fatalf("Не удалось создать топик Kafka %s: %v", kafkaTopic, err)
		} else {
			log.Printf("Топик Kafka %s уже существует.", kafkaTopic)
		}
	} else {
		log.Printf("Топик Kafka %s успешно создан.", kafkaTopic)
	}
}

// getKafkaControllerConnection устанавливает соединение с Kafka-контроллером.
func getKafkaControllerConnection() *kafka.Conn {
	conn, err := kafka.DialContext(context.Background(), "tcp", kafkaBroker)
	if err != nil {
		log.Fatalf("Не удалось подключиться к брокеру для создания топика: %v", err)
	}

	controller, err := conn.Controller()
	if err != nil {
		log.Fatalf("Не удалось получить контроллер: %v", err)
	}
	controllerConn, err := kafka.DialContext(context.Background(), "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		log.Fatalf("Не удалось подключиться к контроллеру: %v", err)
	}
	return controllerConn
}

// configureKafkaTopic определяет конфигурацию топика Kafka.
func configureKafkaTopic() []kafka.TopicConfig {
	return []kafka.TopicConfig{
		{
			Topic:             kafkaTopic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
	}
}
