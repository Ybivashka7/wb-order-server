package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"order-server/internal/cache"
	"order-server/internal/repository"

	"github.com/gorilla/mux"
	_ "github.com/lib/pq"

	"order-server/internal/consumer"
	dbinit "order-server/internal/dbinit"
	kfadm "order-server/internal/kafkaadm"
	"order-server/internal/producer"
)

const (
	httpPort = ":8081"
)

func main() {
	// Инициализация Kafka для создания топиков
	kfadm.CreateKafkaTopic()

	// Инициализация зависимостей (БД, кэш, репозиторий)
	repo, orderCache := initializeDependencies()

	log.Println("Кэш успешно инициализирован.")

	// Запускаем Kafka в отдельной горутине.
	go consumer.StartKafkaConsumer(repo, orderCache)

	// Запускаем тестовый продюсер Kafka в отдельной горутине
	go producer.SendTestOrderMessage()

	// Запускаем HTTP-сервер.
	startHTTPServer(repo, orderCache)
}

// initializeDependencies инициализирует базу данных, репозиторий и кэш.
func initializeDependencies() (*repository.OrderRepository, *cache.Cache) {
	db, err := initDB("host=localhost port=5432 user=user password=password dbname=order_service sslmode=disable")
	if err != nil {
		log.Fatalf("Не удалось инициализировать базу данных: %v", err)
	}
	err = dbinit.ApplyMigrations(db)
	if err != nil {
		log.Fatalf("Не удалось применить миграции базы данных: %v", err)
	}

	repo := repository.NewOrderRepository(db)
	orderCache := cache.NewCache()

	err = initCache(repo, orderCache)
	if err != nil {
		log.Fatalf("Не удалось инициализировать кэш из бд: %v", err)
	}
	return repo, orderCache
}

// initDB устанавливает соединение с базой данных PostgreSQL.
func initDB(dataSourceName string) (*sql.DB, error) {
	db, err := sql.Open("postgres", dataSourceName) // Открываем соединение с БД
	if err != nil {
		return nil, fmt.Errorf("не удалось открыть соединение с бд: %w", err)
	}

	err = db.Ping()
	if err != nil {
		return nil, fmt.Errorf("не удалось подключиться к бд: %w", err)
	}

	return db, nil
}

// initCache заполняет in-memory кэш данными о заказах из базы данных.
func initCache(repo *repository.OrderRepository, orderCache *cache.Cache) error {
	orders, err := repo.GetAllOrders()
	if err != nil {
		return fmt.Errorf("не удалось получить все заказы : %w", err)
	}
	// Добавляем каждый заказ в кэш.
	for _, order := range orders {
		orderCache.Set(order.OrderUID, order)
	}

	return nil
}

// startHTTPServer запускает HTTP-сервер и регистрирует маршруты.
func startHTTPServer(repo *repository.OrderRepository, orderCache *cache.Cache) {
	r := configureRouter(repo, orderCache)
	startServer(r)
}

// configureRouter настраивает маршрутизатор HTTP-запросов.
func configureRouter(repo *repository.OrderRepository, orderCache *cache.Cache) *mux.Router {
	r := mux.NewRouter()
	r.HandleFunc("/order/{order_uid}", getOrderHandler(repo, orderCache)).Methods("GET")
	r.PathPrefix("/").Handler(http.FileServer(http.Dir("./web")))
	return r
}

// startServer запускает HTTP-сервер на заданном порту.
func startServer(r *mux.Router) {
	log.Printf("HTTP-сервер запущен на порту %s", httpPort)
	log.Fatal(http.ListenAndServe(httpPort, r))
}

// getOrderHandler возвращает функцию-обработчик HTTP-запросов для получения заказа по ID.
func getOrderHandler(repo *repository.OrderRepository, orderCache *cache.Cache) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		orderUID := vars["order_uid"]
		// Пытаемся получить заказ из кэша.
		if order, found := orderCache.Get(orderUID); found {
			log.Printf("Заказ %s найден в кэше.", orderUID)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(order)
			return
		}
		log.Printf("Заказ %s не найден в кэше, получаем в  бд.", orderUID)
		// Если заказа нет в кэше, получаем его из базы данных.
		order, err := repo.GetOrder(orderUID)
		if err != nil {
			log.Printf("Ошибка при получении заказа %s из бд: %v", orderUID, err)
			http.Error(w, "ошибка сервера", http.StatusInternalServerError)
			return
		}
		// Если заказ не найден ни в кэше, ни в БД.
		if order == nil {
			log.Printf("Заказ %s не найден в бд.", orderUID)
			http.Error(w, "Заказ не найден", http.StatusNotFound)
			return
		}
		// Если заказ найден в БД, сохраняем его в кэше для будущих запросов.
		orderCache.Set(order.OrderUID, *order)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(order)
	}
}
