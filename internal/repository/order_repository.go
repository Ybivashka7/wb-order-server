package repository

import (
	"database/sql"
	"fmt"
	"log"
	"order-server/internal/models"

	_ "github.com/lib/pq"
)

// OrderRepository предоставляет методы для взаимодействия с базой данных PostgreSQL
type OrderRepository struct {
	DB *sql.DB // Подключение к базе данных
}

// NewOrderRepository создает новый экземпляр OrderRepository.
func NewOrderRepository(db *sql.DB) *OrderRepository {
	return &OrderRepository{DB: db}
}

// SaveOrder сохраняет новый заказ в базе данных PostgreSQL.
func (r *OrderRepository) SaveOrder(order *models.Order) error {
	tx, err := r.DB.Begin()
	if err != nil {
		return fmt.Errorf("не удалось начать транзакцию: %w", err)
	}
	defer func() {
		if p := recover(); p != nil {
			tx.Rollback()
			panic(p)
		} else if err != nil {
			tx.Rollback()
		} else {
			err = tx.Commit()
		}
	}()

	// Вставляем данные в таблицу orders
	_, err = tx.Exec(`
		INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (order_uid) DO NOTHING
	`, order.OrderUID, order.TrackNumber, order.Entry, order.Locale, order.InternalSignature, order.CustomerID, order.DeliveryService, order.Shardkey, order.SmID, order.DateCreated, order.OofShard)
	if err != nil {
		return fmt.Errorf("не удалось вставить заказ: %w", err)
	}

	// Вставляем данные в таблицу delivery
	_, err = tx.Exec(`
		INSERT INTO delivery (order_uid, name, phone, zip, city, address, region, email)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (order_uid) DO NOTHING
	`, order.OrderUID, order.Delivery.Name, order.Delivery.Phone, order.Delivery.Zip, order.Delivery.City, order.Delivery.Address, order.Delivery.Region, order.Delivery.Email)
	if err != nil {
		return fmt.Errorf("не удалось вставить данные о доставке: %w", err)
	}

	// Вставляем данные в таблицу payment
	_, err = tx.Exec(`
		INSERT INTO payment (order_uid, transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (order_uid) DO NOTHING
	`, order.OrderUID, order.Payment.Transaction, order.Payment.RequestID, order.Payment.Currency, order.Payment.Provider, order.Payment.Amount, order.Payment.PaymentDt, order.Payment.Bank, order.Payment.DeliveryCost, order.Payment.GoodsTotal, order.Payment.CustomFee)
	if err != nil {
		return fmt.Errorf("не удалось вставить данные об оплате: %w", err)
	}

	// Вставляем данные о товарах в таблицу items
	for _, item := range order.Items {
		_, err = tx.Exec(`
			INSERT INTO items (chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status, order_uid)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			ON CONFLICT (rid) DO NOTHING
		`, item.ChrtID, item.TrackNumber, item.Price, item.Rid, item.Name, item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status, order.OrderUID)
		if err != nil {
			return fmt.Errorf("не удалось вставить товар: %w", err)
		}
	}

	return nil
}

// GetOrder получает данные заказа из базы данных по его уникальному идентификатору (orderUID).
func (r *OrderRepository) GetOrder(orderUID string) (*models.Order, error) {
	order := &models.Order{}

	// Получаем основные данные заказа из таблицы orders
	err := r.DB.QueryRow(`
		SELECT order_uid, track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard
		FROM orders WHERE order_uid = $1
	`, orderUID).Scan(
		&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale, &order.InternalSignature, &order.CustomerID,
		&order.DeliveryService, &order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("не удалось получить заказ из таблицы orders: %w", err)
	}

	// Получаем информацию о доставке из таблицы delivery
	delivery := models.Delivery{}
	err = r.DB.QueryRow(`
		SELECT name, phone, zip, city, address, region, email
		FROM delivery WHERE order_uid = $1
	`, orderUID).Scan(
		&delivery.Name, &delivery.Phone, &delivery.Zip, &delivery.City, &delivery.Address, &delivery.Region, &delivery.Email,
	)
	// Логируем предупреждение, если не удалось получить информацию о доставке, но не считаем это критической ошибкой
	if err != nil && err != sql.ErrNoRows {
		log.Printf("Предупреждение: не удалось получить информацию о доставке для заказа %s: %v", orderUID, err)
	}
	order.Delivery = delivery

	// Получаем информацию об оплате из таблицы payment
	payment := models.Payment{}
	err = r.DB.QueryRow(`
		SELECT transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee
		FROM payment WHERE order_uid = $1
	`, orderUID).Scan(
		&payment.Transaction, &payment.RequestID, &payment.Currency, &payment.Provider, &payment.Amount, &payment.PaymentDt,
		&payment.Bank, &payment.DeliveryCost, &payment.GoodsTotal, &payment.CustomFee,
	)
	// Логируем предупреждение, если не удалось получить информацию об оплате
	if err != nil && err != sql.ErrNoRows {
		log.Printf("Предупреждение: не удалось получить информацию об оплате для заказа %s: %v", orderUID, err)
	}
	order.Payment = payment

	// Получаем список товаров из таблицы items
	rows, err := r.DB.Query(`
		SELECT chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status
		FROM items WHERE order_uid = $1
	`, orderUID)
	if err != nil {
		log.Printf("Предупреждение: не удалось получить товары для заказа %s: %v", orderUID, err)
		return order, nil
	}
	defer rows.Close()

	var items []models.Item
	// Итерируемся по каждой строке результата запроса
	for rows.Next() {
		item := models.Item{}
		// Сканируем значения полей в структуру Item
		err := rows.Scan(
			&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid, &item.Name, &item.Sale,
			&item.Size, &item.TotalPrice, &item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			log.Printf("Предупреждение: не удалось сканировать товар для заказа %s: %v", orderUID, err)
			continue
		}
		items = append(items, item)
	}
	order.Items = items

	return order, nil
}

// GetAllOrders получает все заказы из базы данных.

func (r *OrderRepository) GetAllOrders() ([]models.Order, error) {
	rows, err := r.DB.Query(`SELECT order_uid FROM orders`)
	if err != nil {
		return nil, fmt.Errorf("не удалось получить все order : %w", err)
	}
	defer rows.Close()

	var orderUIDs []string

	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			log.Printf("Предупреждение: не удалось сканировать order : %v", err)
			continue
		}
		orderUIDs = append(orderUIDs, uid)
	}

	var orders []models.Order
	// Для каждого order_uid получаем полный заказ
	for _, uid := range orderUIDs {
		order, err := r.GetOrder(uid)
		if err != nil {
			log.Printf("Предупреждение: не удалось получить заказ %s: %v", uid, err)
			continue
		}
		if order != nil {
			orders = append(orders, *order)
		}
	}

	return orders, nil
}
