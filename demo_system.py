"""
Демонстрационная версия системы уведомлений (работает без RabbitMQ)
Показывает архитектуру и логику работы через имитацию очередей сообщений
"""

import json
import time
import uuid
import threading
from typing import Dict, Any, Optional, Callable
from dataclasses import dataclass
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

@dataclass
class Message:
    """Структура сообщения"""
    id: str
    type: str
    content: Dict[str, Any]
    timestamp: str
    correlation_id: Optional[str] = None
    reply_to: Optional[str] = None

class MockRabbitMQ:
    """Имитация RabbitMQ для демонстрации"""
    
    def __init__(self):
        self.queues: Dict[str, list] = {}
        self.consumers: Dict[str, Callable] = {}
        self.exchanges: Dict[str, str] = {}
        self.lock = threading.Lock()
        
    def declare_queue(self, queue_name: str):
        """Объявление очереди"""
        with self.lock:
            if queue_name not in self.queues:
                self.queues[queue_name] = []
                logging.info(f"📋 Очередь создана: {queue_name}")
    
    def declare_exchange(self, exchange_name: str, exchange_type: str):
        """Объявление обменника"""
        with self.lock:
            self.exchanges[exchange_name] = exchange_type
            logging.info(f"🔄 Обменник создан: {exchange_name} ({exchange_type})")
    
    def bind_queue(self, queue_name: str, exchange_name: str, routing_key: str):
        """Привязка очереди к обменнику"""
        logging.info(f"🔗 Очередь {queue_name} привязана к {exchange_name} с ключом {routing_key}")
    
    def publish(self, exchange_name: str, routing_key: str, message: Message):
        """Публикация сообщения"""
        with self.lock:
            if routing_key in self.queues:
                self.queues[routing_key].append(message)
                logging.info(f"📤 Сообщение опубликовано в {routing_key}: {message.type}")
                
                # Проверяем есть ли потребители для этой очереди
                if routing_key in self.consumers:
                    # Вызываем обработчик в отдельном потоке
                    threading.Thread(
                        target=self._deliver_message,
                        args=(routing_key, message),
                        daemon=True
                    ).start()
    
    def _deliver_message(self, queue_name: str, message: Message):
        """Доставка сообщения потребителю"""
        try:
            if queue_name in self.consumers:
                self.consumers[queue_name](message)
        except Exception as e:
            logging.error(f"Ошибка доставки сообщения: {e}")
    
    def consume(self, queue_name: str, callback: Callable):
        """Подписка на очередь"""
        with self.lock:
            self.consumers[queue_name] = callback
            logging.info(f"👂 Подписка на очередь: {queue_name}")
    
    def get_message(self, queue_name: str) -> Optional[Message]:
        """Получение сообщения из очереди (для ручной обработки)"""
        with self.lock:
            if queue_name in self.queues and self.queues[queue_name]:
                return self.queues[queue_name].pop(0)
            return None

# Глобальный имитатор RabbitMQ
mq = MockRabbitMQ()

class BaseService:
    """Базовый класс сервиса"""
    
    def __init__(self, name: str, port: int):
        self.name = name
        self.port = port
        self.running = False
        
    def start(self):
        """Запуск сервиса"""
        self.running = True
        logging.info(f"🚀 {self.name} запущен на порту {self.port}")
        
    def stop(self):
        """Остановка сервиса"""
        self.running = False
        logging.info(f"🛑 {self.name} остановлен")

class NotificationService(BaseService):
    """Сервис уведомлений"""
    
    def __init__(self):
        super().__init__("Notification Service", 5003)
        self.setup_queues()
        
    def setup_queues(self):
        """Настройка очередей"""
        mq.declare_exchange('notifications_exchange', 'topic')
        mq.declare_queue('notifications')
        mq.bind_queue('notifications', 'notifications_exchange', 'notifications.post_created')
        mq.consume('notifications', self.handle_notification)
    
    def handle_notification(self, message: Message):
        """Обработка уведомления"""
        content = message.content
        logging.info(f"📧 УВЕДОМЛЕНИЕ: Новый пост пользователя {content.get('username')} опубликован!")
        logging.info(f"   Заголовок: {content.get('title')}")
        logging.info(f"   Время: {content.get('timestamp')}")
        
    def notify_manual(self, data: Dict[str, Any]):
        """Ручная отправка уведомления (для тестирования)"""
        message = Message(
            id=str(uuid.uuid4()),
            type='manual_notification',
            content=data,
            timestamp=str(time.time())
        )
        mq.publish('notifications_exchange', 'notifications.post_created', message)

class UserService(BaseService):
    """Сервис пользователей"""
    
    def __init__(self):
        super().__init__("User Service", 5002)
        self.users_db = {}
        self.setup_queues()
        
    def setup_queues(self):
        """Настройка очередей"""
        mq.declare_queue('user_validation')
        mq.consume('user_validation', self.validate_user)
        
        mq.declare_queue('post_service_responses')
        
    def validate_user(self, message: Message):
        """Валидация пользователя"""
        content = message.content
        user_id = content.get('user_id')
        post_data = content.get('post_data', {})
        correlation_id = content.get('correlation_id')
        
        logging.info(f"🔍 Запрос валидации пользователя: {user_id}")
        
        if user_id in self.users_db:
            user = self.users_db[user_id]
            logging.info(f"✅ Пользователь найден: {user['username']}")
            
            # Создаем уведомление
            notification = Message(
                id=str(uuid.uuid4()),
                type='post_created',
                content={
                    'type': 'post_created',
                    'user_id': user_id,
                    'username': user['username'],
                    'title': post_data.get('title', ''),
                    'content': post_data.get('content', ''),
                    'timestamp': str(time.time())
                },
                timestamp=str(time.time())
            )
            
            # Отправляем уведомление
            mq.publish('notifications_exchange', 'notifications.post_created', notification)
            
            # Отправляем ответ Post Service
            if correlation_id:
                response = Message(
                    id=str(uuid.uuid4()),
                    type='user_validation_response',
                    content={
                        'status': 'success',
                        'user_id': user_id,
                        'username': user['username'],
                        'post_data': post_data
                    },
                    timestamp=str(time.time())
                )
                mq.publish('', 'post_service_responses', response)
                
        else:
            logging.warning(f"❌ Пользователь не найден: {user_id}")
            
            # Отправляем отказ
            if correlation_id:
                response = Message(
                    id=str(uuid.uuid4()),
                    type='user_validation_response',
                    content={
                        'status': 'error',
                        'error': 'User not found',
                        'user_id': user_id
                    },
                    timestamp=str(time.time())
                )
                mq.publish('', 'post_service_responses', response)
    
    def create_user(self, username: str) -> str:
        """Создание пользователя"""
        user_id = str(uuid.uuid4())
        self.users_db[user_id] = {
            'id': user_id,
            'username': username,
            'created_at': str(time.time())
        }
        logging.info(f"👤 Пользователь создан: {username} (ID: {user_id})")
        return user_id
    
    def get_users(self) -> Dict[str, Any]:
        """Получение списка пользователей"""
        return {
            'users': list(self.users_db.values()),
            'count': len(self.users_db)
        }

class PostService(BaseService):
    """Сервис постов"""
    
    def __init__(self):
        super().__init__("Post Service", 5001)
        self.posts_db = {}
        self.setup_queues()
        
    def setup_queues(self):
        """Настройка очередей"""
        mq.declare_queue('post_service_events')
        mq.declare_queue('post_service_responses')
        mq.consume('post_service_responses', self.handle_user_response)
        
    def handle_user_response(self, message: Message):
        """Обработка ответа от User Service"""
        content = message.content
        correlation_id = content.get('correlation_id')
        
        logging.info(f"📥 Ответ от User Service: {content.get('status')}")
        
        if content.get('status') == 'success':
            post_id = content.get('post_data', {}).get('id')
            if post_id and post_id in self.posts_db:
                self.posts_db[post_id]['status'] = 'published'
                self.posts_db[post_id]['notified_at'] = str(time.time())
                logging.info(f"✅ Пост опубликован: {post_id}")
        elif content.get('status') == 'error':
            logging.warning(f"❌ Пост отклонен: {content.get('error')}")
    
    def create_post(self, user_id: str, title: str, content_text: str) -> Dict[str, Any]:
        """Создание поста"""
        post_id = str(uuid.uuid4())
        
        # Создаем пост
        self.posts_db[post_id] = {
            'id': post_id,
            'user_id': user_id,
            'title': title,
            'content': content_text,
            'status': 'pending',
            'created_at': str(time.time())
        }
        
        logging.info(f"📝 Пост создан: {post_id} (статус: pending)")
        
        # Отправляем запрос на валидацию
        validation_message = Message(
            id=str(uuid.uuid4()),
            type='user_validation',
            content={
                'user_id': user_id,
                'post_data': self.posts_db[post_id],
                'correlation_id': post_id
            },
            timestamp=str(time.time())
        )
        
        mq.publish('', 'user_validation', validation_message)
        
        return {
            'id': post_id,
            'status': 'pending_validation',
            'message': 'Post sent for validation'
        }
    
    def get_posts(self) -> Dict[str, Any]:
        """Получение списка постов"""
        return {
            'posts': list(self.posts_db.values()),
            'count': len(self.posts_db)
        }

def demo_system():
    """Демонстрация работы системы"""
    print("🎭 ДЕМОНСТРАЦИЯ СИСТЕМЫ УВЕДОМЛЕНИЙ С RABBITMQ")
    print("=" * 60)
    
    # Создаем сервисы
    notification_service = NotificationService()
    user_service = UserService()
    post_service = PostService()
    
    # Запускаем сервисы
    notification_service.start()
    user_service.start()
    post_service.start()
    
    print("\n📋 Демонстрационный сценарий:")
    print("1. Создание пользователя")
    print("2. Создание поста (успешный сценарий)")
    print("3. Создание поста с несуществующим пользователем")
    print("4. Ручное уведомление")
    print("=" * 60)
    
    try:
        # Сценарий 1: Создание пользователя
        print("\n📝 ШАГ 1: Создание пользователя")
        user_id = user_service.create_user("john_doe")
        print(f"   👤 Создан пользователь с ID: {user_id}")
        
        # Сценарий 2: Создание поста с существующим пользователем
        print("\n📝 ШАГ 2: Создание поста с существующим пользователем")

        result = post_service.create_post(
            user_id=user_id,
            title="Мой первый пост",
            content_text="Это содержимое моего первого поста!"
        )
        print(f"   📤 Пост отправлен на валидацию: {result['id']}")
        print(f"   ⏳ Статус: {result['status']}")
        
        # Ждем обработки
        print("   ⏳ Ожидание обработки (2 секунды)...")
        time.sleep(2)
        
        # Сценарий 3: Создание поста с несуществующим пользователем
        print("\n📝 ШАГ 3: Создание поста с несуществующим пользователем")
        fake_user_id = "fake-user-123"

        result2 = post_service.create_post(
            user_id=fake_user_id,
            title="Пост от несуществующего пользователя",
            content_text="Этот пост должен быть отклонен"
        )
        print(f"   📤 Пост отправлен на валидацию: {result2['id']}")
        print(f"   ⏳ Статус: {result2['status']}")
        
        # Ждем обработки
        print("   ⏳ Ожидание обработки (2 секунды)...")
        time.sleep(2)
        
        # Сценарий 4: Ручное уведомление
        print("\n📝 ШАГ 4: Ручное уведомление")
        notification_service.notify_manual({
            'type': 'post_created',
            'username': 'test_user',
            'title': 'Тестовый пост',
            'content': 'Это тестовое уведомление'
        })
        
        # Итоговый отчет
        print("\n" + "=" * 60)
        print("📊 ИТОГОВЫЙ ОТЧЕТ")
        print("=" * 60)
        
        users_data = user_service.get_users()
        posts_data = post_service.get_posts()
        
        print(f"👥 Пользователей в системе: {users_data['count']}")
        for user in users_data['users']:
            print(f"   - {user['username']} (ID: {user['id'][:8]}...)")
        
        print(f"\n📄 Постов в системе: {posts_data['count']}")
        for post in posts_data['posts']:
            print(f"   - '{post['title']}' [Статус: {post['status']}]")
        
        print("\n🎉 Демонстрация завершена!")
        print("\n💡 В реальной системе:")
        print("   - Все сервисы работают в отдельных контейнерах")
        print("   - RabbitMQ обеспечивает асинхронную доставку сообщений")
        print("   - Система масштабируется горизонтально")
        print("   - Реализована отказоустойчивость и повторные попытки")
        
    except KeyboardInterrupt:
        print("\n🛑 Демонстрация прервана пользователем")
    
    finally:
        # Останавливаем сервисы
        notification_service.stop()
        user_service.stop()
        post_service.stop()

if __name__ == "__main__":
    demo_system()
