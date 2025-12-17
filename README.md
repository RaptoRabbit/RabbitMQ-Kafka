# Система уведомлений с RabbitMQ

Асинхронная система уведомлений, реализующая создание постов с валидацией пользователей через RabbitMQ.

## Архитектура

### Сервисы
- **Post Service** (порт 5001) - управление постами
- **User Service** (порт 5002) - управление пользователями
- **Notification Service** (порт 5003) - обработка уведомлений
- **RabbitMQ** (порты 5672, 15672) - брокер сообщений

### Очереди сообщений
- `user_validation` - запросы на валидацию пользователей (Post → User)
- `post_service_responses` - ответы User Service (User → Post)
- `notifications` - уведомления о новых постах (User → Notification)
- `post_service_events` - события создания постов (User → Post)

### Поток обработки
1. **POST /posts** → Post Service получает запрос на создание поста
2. Post Service → отправляет сообщение в `user_validation` очередь
3. User Service → получает сообщение, валидирует пользователя
4. Если пользователь существует:
   - User Service → отправляет уведомление в `notifications` очередь
   - User Service → отправляет ответ в `post_service_responses`
   - Notification Service → получает уведомление и логирует
5. Если пользователь не существует:
   - User Service → отправляет отказ в `post_service_responses`

## Запуск

### Предварительные требования
- Docker
- Docker Compose

### Команды запуска

1. **Сборка и запуск всех сервисов:**
```bash
cd /home/Student/kafka/RabbitMQ-Kafka
docker-compose up --build
```

2. **Запуск в фоновом режиме:**
```bash
docker-compose up -d --build
```

3. **Просмотр логов:**
```bash
docker-compose logs -f [service-name]
```

4. **Остановка:**
```bash
docker-compose down
```

## Тестирование

### 1. Проверка состояния сервисов

```bash
# Post Service
curl http://localhost:5001/health

# User Service  
curl http://localhost:5002/health

# Notification Service
curl http://localhost:5003/health
```

### 2. Создание пользователя

```bash
curl -X POST http://localhost:5002/users \
  -H "Content-Type: application/json" \
  -d '{"username": "john_doe"}'
```

Запомните `user_id` из ответа!

### 3. Создание поста

```bash
curl -X POST http://localhost:5001/posts \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "YOUR_USER_ID",
    "title": "Мой первый пост",
    "content": "Это содержимое моего поста"
  }'
```

### 4. Проверка постов

```bash
curl http://localhost:5001/posts
```

### 5. Тестирование уведомлений вручную

```bash
curl -X POST http://localhost:5003/notify \
  -H "Content-Type: application/json" \
  -d '{
    "type": "post_created",
    "username": "test_user",
    "title": "Тестовый пост"
  }'
```

## RabbitMQ Management UI

Доступен по адресу: http://localhost:15672
- Пользователь: `admin`
- Пароль: `admin`

## Мониторинг логов

### Просмотр всех логов
```bash
docker-compose logs
```

### Просмотр логов конкретного сервиса
```bash
docker-compose logs -f post-service
docker-compose logs -f user-service  
docker-compose logs -f notification-service
docker-compose logs -f rabbitmq
```

## Структура проекта

```
RabbitMQ-Kafka/
├── docker-compose.yml
├── notification-service/
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── user-service/
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
└── post-service/
    ├── app.py
    ├── Dockerfile
    └── requirements.txt
```

## API Endpoints

### Post Service (5001)
- `GET /health` - состояние сервиса
- `POST /posts` - создание поста
- `GET /posts` - список всех постов
- `GET /posts/<id>` - получение поста по ID

### User Service (5002)
- `GET /health` - состояние сервиса
- `POST /users` - создание пользователя
- `GET /users` - список всех пользователей
- `GET /users/<id>` - получение пользователя по ID

### Notification Service (5003)
- `GET /health` - состояние сервиса
- `POST /notify` - отправка уведомления (тестирование)

## Особенности реализации

1. **Асинхронная обработка** - все сервисы работают через RabbitMQ
2. **Повторные попытки подключения** - автоматическое переподключение к RabbitMQ
3. **Отказоустойчивость** - обработка ошибок и таймаутов
4. **Логирование** - подробные логи для отладки
5. **Correlation ID** - отслеживание запросов между сервисами

## Устранение неполадок

1. **Сервисы не запускаются:**
   - Проверьте доступность портов: `netstat -tulpn | grep :5001`
   - Перезапустите: `docker-compose restart`

2. **Ошибки подключения к RabbitMQ:**
   - Убедитесь, что RabbitMQ запущен: `docker-compose logs rabbitmq`
   - Проверьте переменные окружения в docker-compose.yml

3. **Уведомления не приходят:**
   - Проверьте логи Notification Service
   - Убедитесь, что очередь `notifications` создана в RabbitMQ UI
