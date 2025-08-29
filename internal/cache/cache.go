package cache

import (
	"order-server/internal/models"
	"sync"
)

// Cache представляет собой in-memory кэш для хранения данных о заказах.

type Cache struct {
	data map[string]models.Order
	mu   sync.RWMutex
}

// NewCache создает и возвращает новый экземпляр кэша.
func NewCache() *Cache {
	return &Cache{
		data: make(map[string]models.Order),
	}
}

// Set добавляет или обновляет заказ в кэше.
func (c *Cache) Set(orderUID string, order models.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[orderUID] = order
}

// Get извлекает заказ из кэша по его уникальному идентификатору (orderUID).
func (c *Cache) Get(orderUID string) (models.Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	order, found := c.data[orderUID]
	return order, found
}

// GetAll возвращает список всех заказов, хранящихся в кэше.
func (c *Cache) GetAll() []models.Order {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var orders []models.Order
	// Итерируемся по всем элементам карты и добавляем их в срез
	for _, order := range c.data {
		orders = append(orders, order)
	}
	return orders
}
