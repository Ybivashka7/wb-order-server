# Order-Service

Демонстрационный сервис для работы с заказами.  
Сервис получает сообщения из Kafka, сохраняет их в PostgreSQL и кэширует в памяти для быстрого доступа.  
Для получения информации о заказе используется HTTP API.

## Технологии
- Go
- PostgreSQL
- Kafka
- Docker Compose

## Запуск

# 1. Клонируем репозиторий
git clone 
cd order-service

# 2. Поднимаем инфраструктуру (Kafka и PostgreSQL)
docker compose up -d

# 3. Запускаем сервис
go run main.go

# 4. Переходим по ссылке 
http://localhost:8081

# 5. Вводим данные заказа 
b563feb7b2b84b6test
