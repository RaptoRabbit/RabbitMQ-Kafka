from flask import Flask, request, jsonify
import pika
import json
import os
import logging
import time
import uuid
import threading
from threading import Thread
from concurrent.futures import ThreadPoolExecutor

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

# База данных постов в памяти
posts_db = {}

# Обработчики ответов от User Service
response_callbacks = {}

def post_created_callback(ch, method, properties, body):
    """Обработчик события создания поста"""
    try:
        message = json.loads(body)
        logging.info(f"📝 СОБЫТИЕ POST_CREATED получено: {message}")
        
        # Здесь можно выполнить дополнительные действия при успешном создании
        post_id = message.get('post_id')
        if post_id:
            if post_id in posts_db:
                posts_db[post_id]['status'] = 'published'
                posts_db[post_id]['notified_at'] = str(time.time())
                logging.info(f"✅ Пост {post_id} помечен как опубликованный")
        
    except Exception as e:
        logging.error(f"Ошибка при обработке события post_created: {e}")

def user_validation_response_callback(ch, method, properties, body):
    """Обработчик ответов от User Service"""
    try:
        message = json.loads(body)
        correlation_id = properties.correlation_id
        logging.info(f"📥 Получен ответ от User Service: {message} (ID: {correlation_id})")
        
        # Находим соответствующий обработчик
        if correlation_id in response_callbacks:
            future = response_callbacks.pop(correlation_id)
            future.set_result(message)
        
    except Exception as e:
        logging.error(f"Ошибка при обработке ответа от User Service: {e}")

def setup_queues():
    """Настройка очередей и обменников"""
    if not channel:
        logging.error("Нет подключения к RabbitMQ")
        return
    
    # Объявляем exchange для событий
    channel.exchange_declare(exchange='events_exchange', exchange_type='topic')
    
    # Объявляем exchange для уведомлений
    channel.exchange_declare(exchange='notifications_exchange', exchange_type='topic')
    
    # Создаем очередь для событий post_created/post_rejected
    channel.queue_declare(queue='post_service_events', durable=True)
    channel.queue_bind(exchange='events_exchange', queue='post_service_events', routing_key='post.*')
    
    # Создаем очередь для ответов от User Service
    channel.queue_declare(queue='post_service_responses', durable=True)
    
    # Подписываемся на события
    channel.basic_consume(
        queue='post_service_events', 
        on_message_callback=post_created_callback,
        auto_ack=True
    )
    
    # Подписываемся на ответы от User Service
    channel.basic_consume(
        queue='post_service_responses', 
        on_message_callback=user_validation_response_callback,
        auto_ack=True
    )
    
    logging.info("Post Service подписан на очереди 'post_service_events' и 'post_service_responses'")

def send_user_validation_request(user_id, post_data):
    """Отправка запроса на валидацию пользователя"""
    if not channel:
        raise Exception("Нет подключения к RabbitMQ")
    
    # Генерируем correlation ID
    correlation_id = str(uuid.uuid4())
    
    # Создаем событие для отправки в User Service
    validation_message = {
        'user_id': user_id,
        'post_data': post_data,
        'correlation_id': correlation_id
    }
    
    # Публикуем в очередь валидации пользователей
    channel.basic_publish(
        exchange='',
        routing_key='user_validation',
        body=json.dumps(validation_message),
        properties=pika.BasicProperties(
            reply_to='post_service_responses',
            correlation_id=correlation_id
        )
    )
    
    logging.info(f"🔍 Запрос на валидацию отправлен: {validation_message}")
    
    # Создаем Future для ожидания ответа
    future = ThreadPoolExecutor().submit(lambda: None)  # Заглушка для совместимости
    response_callbacks[correlation_id] = future
    
    return correlation_id

@app.route('/posts', methods=['POST'])
def create_post():
    """Создание нового поста (асинхронно через RabbitMQ)"""
    try:
        data = request.get_json()
        if not data:
            return jsonify({'error': 'No JSON data provided'}), 400
        
        required_fields = ['user_id', 'title', 'content']
        for field in required_fields:
            if field not in data:
                return jsonify({'error': f'Missing required field: {field}'}), 400
        
        user_id = data['user_id']
        post_data = {
            'title': data['title'],
            'content': data['content']
        }
        
        # Генерируем ID для поста
        post_id = str(uuid.uuid4())
        
        # Создаем пост сначала в статусе pending
        posts_db[post_id] = {
            'id': post_id,
            'user_id': user_id,
            'title': data['title'],
            'content': data['content'],
            'status': 'pending',
            'created_at': str(time.time())
        }
        
        logging.info(f"📝 Создан пост в статусе pending: {post_id}")
        
        # Отправляем запрос на валидацию пользователя
        try:
            correlation_id = send_user_validation_request(user_id, posts_db[post_id])
            
            # Ожидаем ответ с таймаутом
            if correlation_id in response_callbacks:
                future = response_callbacks[correlation_id]
                try:
                    # Простой таймаут ожидания ответа (в реальной системе можно использовать более сложные механизмы)
                    start_time = time.time()
                    timeout = 10  # 10 секунд
                    
                    while time.time() - start_time < timeout:
                        if correlation_id not in response_callbacks:
                            break
                        time.sleep(0.1)
                    
                    if correlation_id in response_callbacks:
                        # Таймаут - отклоняем запрос
                        del response_callbacks[correlation_id]
                        posts_db[post_id]['status'] = 'timeout'
                        return jsonify({'error': 'User validation timeout'}), 408
                    
                    # Получаем результат из Future (заглушка - в реальной системе нужен proper async)
                    # Это упрощенная версия - в продакшене нужна более продвинутая async обработка
                    
                    return jsonify({
                        'id': post_id,
                        'message': 'Post created and sent for validation',
                        'status': 'pending_validation'
                    }), 202  # Accepted
                    
                except Exception as e:
                    logging.error(f"Ошибка при ожидании ответа: {e}")
                    return jsonify({'error': 'Validation request failed'}), 500
                    
        except Exception as e:
            logging.error(f"Ошибка при отправке запроса валидации: {e}")
            return jsonify({'error': 'Failed to send validation request'}), 500
            
    except Exception as e:
        logging.error(f"Ошибка при создании поста: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/posts', methods=['GET'])
def get_posts():
    """Получение списка всех постов"""
    try:
        posts_list = list(posts_db.values())
        return jsonify({
            'posts': posts_list,
            'count': len(posts_list)
        })
        
    except Exception as e:
        logging.error(f"Ошибка при получении постов: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/posts/<post_id>', methods=['GET'])
def get_post(post_id):
    """Получение поста по ID"""
    try:
        if post_id in posts_db:
            return jsonify(posts_db[post_id])
        else:
            return jsonify({'error': 'Post not found'}), 404
            
    except Exception as e:
        logging.error(f"Ошибка при получении поста: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/health', methods=['GET'])
def health():
    """Проверка состояния сервиса"""
    return jsonify({
        'status': 'healthy',
        'service': 'post-service',
        'rabbitmq_connected': channel is not None,
        'posts_count': len(posts_db)
    })

def start_consuming():
    """Запуск потребления сообщений из очереди"""
    if channel:
        logging.info("🚀 Post Service запущен, ожидание сообщений...")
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
    
    logging.info("🚀 Запуск Post Service на порту 5001...")
    app.run(host='0.0.0.0', port=5001, debug=False)
