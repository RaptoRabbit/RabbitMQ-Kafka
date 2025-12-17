from flask import Flask, request, jsonify
import pika
import json
import os
import logging
import time
import uuid
from threading import Thread

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

# Подключение к RabbitMQ
def connect_rabbitmq():
    """Подключение к RabbitMQ с повторными попытками"""
    max_retries = 10
    retry_delay = 3
    
    for attempt in range(max_retries):
        try:
            credentials = pika.PlainCredentials(
                os.getenv('RABBITMQ_USER', 'admin'),
                os.getenv('RABBITMQ_PASSWORD', 'admin')
            )
            parameters = pika.ConnectionParameters(
                host=os.getenv('RABBITMQ_HOST', 'rabbitmq'),
                credentials=credentials
            )
            connection = pika.BlockingConnection(parameters)
            return connection
        except Exception as e:
            logging.warning(f"Попытка {attempt + 1} подключения к RabbitMQ неудачна: {e}")
            if attempt < max_retries - 1:
                logging.info(f"Повторная попытка через {retry_delay} секунд...")
                time.sleep(retry_delay)
            else:
                raise Exception("Не удалось подключиться к RabbitMQ")

# Глобальное подключение
try:
    connection = connect_rabbitmq()
    channel = connection.channel()
    logging.info("Успешно подключен к RabbitMQ")
except Exception as e:
    logging.error(f"Ошибка подключения к RabbitMQ: {e}")
    connection = None
    channel = None

# Простая база данных пользователей в памяти
users_db = {}

def validate_user_callback(ch, method, properties, body):
    """Обработчик валидации пользователей из очереди"""
    try:
        message = json.loads(body)
        logging.info(f"🔍 Получен запрос на валидацию пользователя: {message}")
        
        user_id = message.get('user_id')
        post_data = message.get('post_data', {})
        correlation_id = properties.correlation_id
        reply_to = properties.reply_to
        
        # Проверяем существование пользователя
        if user_id in users_db:
            user = users_db[user_id]
            logging.info(f"✅ Пользователь {user_id} найден: {user['username']}")
            
            # Создаем событие post_created для отправки уведомлений
            notification_message = {
                'type': 'post_created',
                'user_id': user_id,
                'username': user['username'],
                'title': post_data.get('title', ''),
                'content': post_data.get('content', ''),
                'timestamp': str(time.time())
            }
            
            # Отправляем уведомление в очередь notifications
            if channel:
                channel.basic_publish(
                    exchange='notifications_exchange',
                    routing_key='notifications.post_created',
                    body=json.dumps(notification_message)
                )
                logging.info(f"📧 Уведомление отправлено в очередь notifications: {notification_message}")
            
            # Отправляем ответ в очередь post_service_responses
            response_message = {
                'status': 'success',
                'user_id': user_id,
                'username': user['username'],
                'post_data': post_data
            }
            
            if channel and reply_to:
                ch.basic_publish(
                    exchange='',
                    routing_key=reply_to,
                    properties=pika.BasicProperties(correlation_id=correlation_id),
                    body=json.dumps(response_message)
                )
                logging.info(f"📤 Ответ отправлен в очередь {reply_to}: {response_message}")
                
        else:
            logging.warning(f"❌ Пользователь {user_id} не найден")
            
            # Отправляем отказ в очередь post_service_responses
            response_message = {
                'status': 'error',
                'error': 'User not found',
                'user_id': user_id
            }
            
            if channel and reply_to:
                ch.basic_publish(
                    exchange='',
                    routing_key=reply_to,
                    properties=pika.BasicProperties(correlation_id=correlation_id),
                    body=json.dumps(response_message)
                )
                logging.info(f"📤 Отказ отправлен в очередь {reply_to}: {response_message}")
                
        # Подтверждаем обработку сообщения
        ch.basic_ack(delivery_tag=method.delivery_tag)
        
    except Exception as e:
        logging.error(f"Ошибка при валидации пользователя: {e}")
        # В случае ошибки отклоняем сообщение
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def setup_queues():
    """Настройка очередей и обменников"""
    if not channel:
        logging.error("Нет подключения к RabbitMQ")
        return
    
    # Объявляем exchange для уведомлений
    channel.exchange_declare(exchange='notifications_exchange', exchange_type='topic')
    
    # Создаем очередь для валидации пользователей
    channel.queue_declare(queue='user_validation', durable=True)
    
    # Создаем очередь для ответов Post Service
    channel.queue_declare(queue='post_service_responses', durable=True)
    
    # Подписываемся на очередь валидации
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue='user_validation', 
        on_message_callback=validate_user_callback
    )
    
    logging.info("User Service подписан на очередь 'user_validation'")

@app.route('/users', methods=['POST'])
def create_user():
    """Создание нового пользователя"""
    try:
        data = request.get_json()
        if not data or 'username' not in data:
            return jsonify({'error': 'Username is required'}), 400
        
        user_id = str(uuid.uuid4())
        username = data['username']
        
        users_db[user_id] = {
            'id': user_id,
            'username': username,
            'created_at': str(time.time())
        }
        
        logging.info(f"👤 Создан пользователь: {username} (ID: {user_id})")
        
        return jsonify({
            'id': user_id,
            'username': username,
            'message': 'User created successfully'
        }), 201
        
    except Exception as e:
        logging.error(f"Ошибка при создании пользователя: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/users', methods=['GET'])
def get_users():
    """Получение списка всех пользователей"""
    try:
        users_list = list(users_db.values())
        return jsonify({
            'users': users_list,
            'count': len(users_list)
        })
        
    except Exception as e:
        logging.error(f"Ошибка при получении пользователей: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/users/<user_id>', methods=['GET'])
def get_user(user_id):
    """Получение пользователя по ID"""
    try:
        if user_id in users_db:
            return jsonify(users_db[user_id])
        else:
            return jsonify({'error': 'User not found'}), 404
            
    except Exception as e:
        logging.error(f"Ошибка при получении пользователя: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/health', methods=['GET'])
def health():
    """Проверка состояния сервиса"""
    return jsonify({
        'status': 'healthy',
        'service': 'user-service',
        'rabbitmq_connected': channel is not None,
        'users_count': len(users_db)
    })

def start_consuming():
    """Запуск потребления сообщений из очереди"""
    if channel:
        logging.info("🚀 User Service запущен, ожидание сообщений...")
        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            logging.info("Получен сигнал остановки")
            channel.stop_consuming()
        except Exception as e:
            logging.error(f"Ошибка при потреблении сообщений: {e}")
    else:
        logging.error("Нет подключения к RabbitMQ для потребления сообщений")

if __name__ == '__main__':
    # Настраиваем очереди
    if channel:
        setup_queues()
    
    # Запускаем сервер в отдельном потоке для потребления сообщений
    def run_consumer():
        start_consuming()
    
    consumer_thread = Thread(target=run_consumer, daemon=True)
    consumer_thread.start()
    
    logging.info("🚀 Запуск User Service на порту 5002...")
    app.run(host='0.0.0.0', port=5002, debug=False)
