from flask import Flask, request, jsonify
import pika
import json
import os
import logging
import time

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

def callback(ch, method, properties, body):
    """Обработчик получения уведомлений из очереди"""
    try:
        message = json.loads(body)
        logging.info(f"📧 ПОЛУЧЕНО УВЕДОМЛЕНИЕ: {message}")
        
        # Здесь будет логика отправки email
        # Пока просто логируем
        if message.get('type') == 'post_created':
            username = message.get('username', 'Unknown')
            post_title = message.get('title', 'Без названия')
            logging.info(f"📧 Уведомление: Новый пост пользователя {username} опубликован! Заголовок: {post_title}")
        
    except Exception as e:
        logging.error(f"Ошибка при обработке уведомления: {e}")

def setup_queues():
    """Настройка очередей и обменников"""
    if not channel:
        logging.error("Нет подключения к RabbitMQ")
        return
    
    # Объявляем exchange для уведомлений
    channel.exchange_declare(exchange='notifications_exchange', exchange_type='topic')
    
    # Создаем очередь для уведомлений
    channel.queue_declare(queue='notifications', durable=True)
    
    # Подписываемся на очередь
    channel.queue_bind(exchange='notifications_exchange', queue='notifications', routing_key='notifications.*')
    
    # Начинаем потребление сообщений
    channel.basic_consume(queue='notifications', on_message_callback=callback, auto_ack=True)
    logging.info("Notification Service подписан на очередь 'notifications'")

@app.route('/notify', methods=['POST'])
def notify():
    """Эндпоинт для ручной отправки уведомлений (для тестирования)"""
    try:
        data = request.get_json()
        if not data:
            return jsonify({'error': 'No JSON data provided'}), 400
        
        message_type = data.get('type', 'general')
        message = {
            'type': message_type,
            'content': data.get('content', ''),
            'timestamp': str(time.time()),
            'source': 'manual_api'
        }
        
        # Публикуем в очередь уведомлений
        if channel:
            channel.basic_publish(
                exchange='notifications_exchange',
                routing_key=f'notifications.{message_type}',
                body=json.dumps(message)
            )
            logging.info(f"📤 Уведомление отправлено через API: {message}")
            return jsonify({'status': 'sent', 'message': message}), 200
        else:
            logging.error("Нет подключения к RabbitMQ")
            return jsonify({'error': 'RabbitMQ not available'}), 503
            
    except Exception as e:
        logging.error(f"Ошибка при отправке уведомления: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/health', methods=['GET'])
def health():
    """Проверка состояния сервиса"""
    return jsonify({
        'status': 'healthy',
        'service': 'notification-service',
        'rabbitmq_connected': channel is not None
    })

def start_consuming():
    """Запуск потребления сообщений из очереди"""
    if channel:
        logging.info("🚀 Notification Service запущен, ожидание сообщений...")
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
    from threading import Thread
    
    def run_consumer():
        start_consuming()
    
    consumer_thread = Thread(target=run_consumer, daemon=True)
    consumer_thread.start()
    
    logging.info("🚀 Запуск Notification Service на порту 5003...")
    app.run(host='0.0.0.0', port=5003, debug=False)
