package consumer

import (
	"context"
	"encoding/json"
	"log"

	"order-server/internal/cache"
	"order-server/internal/models"
	"order-server/internal/repository"

	"github.com/segmentio/kafka-go"
)

// Константы для конфигурации Kafka.
const (
	kafkaBroker = "localhost:9092"
	kafkaTopic  = "orders"
	kafkaGroup  = "order-service-group"
)

// StartKafkaConsumer запускает горутину для чтения сообщений из Kafka.
func StartKafkaConsumer(repo *repository.OrderRepository, orderCache *cache.Cache) {
	r := newKafkaReader()
	defer r.Close()

	log.Printf("Kafka-потребитель запущен для топика %s и группы %s", kafkaTopic, kafkaGroup)

	for {
		m, err := fetchKafkaMessage(r)
		if err != nil {
			log.Printf("Ошибка при получении сообщения из Kafka: %v", err)
			continue
		}

		log.Printf("Получено сообщение из Kafka: %s", string(m.Value))
		parseAndProcessOrder(m.Value, repo, orderCache)
		commitKafkaMessage(r, m)
	}
}

// newKafkaReader создает и возвращает новый Kafka-ридер с предопределенными конфигурациями.
func newKafkaReader() *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    kafkaTopic,
		GroupID:  kafkaGroup,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
}

// fetchKafkaMessage получает одно сообщение из Kafka-ридера.
func fetchKafkaMessage(r *kafka.Reader) (kafka.Message, error) {
	return r.FetchMessage(context.Background())
}

// commitKafkaMessage подтверждает смещение обработанного сообщения Kafka.
func commitKafkaMessage(r *kafka.Reader, m kafka.Message) {
	err := r.CommitMessages(context.Background(), m)
	if err != nil {
		log.Printf("Ошибка при подтверждении смещения сообщения: %v", err)
	}
}

// parseAndProcessOrder парсит JSON-сообщение о заказе, сохраняет его в бд и кэш.
func parseAndProcessOrder(message []byte, repo *repository.OrderRepository, orderCache *cache.Cache) {
	var order models.Order
	err := json.Unmarshal(message, &order)
	if err != nil {
		log.Printf("Ошибка десериализации сообщения Kafka: %v", err) // Логируем ошибку парсинга
		return
	}
	err = repo.SaveOrder(&order)
	if err != nil {
		log.Printf("Ошибка сохранения заказа %s в бд: %v", order.OrderUID, err) // Логируем ошибку сохранения
		return
	}
	orderCache.Set(order.OrderUID, order)
	log.Printf("Заказ %s обработан и сохранен в бд и кэше.", order.OrderUID)
}
