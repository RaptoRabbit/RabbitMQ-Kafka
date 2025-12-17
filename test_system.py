#!/usr/bin/env python3
"""
Тестовый скрипт для системы уведомлений с RabbitMQ
Автоматически тестирует создание пользователей, постов и уведомлений
"""

import requests
import time
import json
import sys
from typing import Optional, Dict, Any

# Конфигурация сервисов
POST_SERVICE_URL = "http://localhost:5001"
USER_SERVICE_URL = "http://localhost:5002" 
NOTIFICATION_SERVICE_URL = "http://localhost:5003"

class NotificationSystemTester:
    def __init__(self):
        self.user_id = None
        self.post_id = None
        
    def wait_for_services(self, max_retries: int = 30) -> bool:
        """Ожидание запуска всех сервисов"""
        print("⏳ Ожидание запуска всех сервисов...")
        
        services = [
            ("Post Service", POST_SERVICE_URL + "/health"),
            ("User Service", USER_SERVICE_URL + "/health"),
            ("Notification Service", NOTIFICATION_SERVICE_URL + "/health")
        ]
        
        for service_name, url in services:
            print(f"   Проверка {service_name}...")
            for i in range(max_retries):
                try:
                    response = requests.get(url, timeout=2)
                    if response.status_code == 200:
                        print(f"   ✅ {service_name} доступен")
                        break
                except requests.exceptions.RequestException:
                    if i == max_retries - 1:
                        print(f"   ❌ {service_name} недоступен после {max_retries} попыток")
                        return False
                    time.sleep(2)
            else:
                return False
        
        print("🎉 Все сервисы запущены!")
        return True
    
    def test_user_creation(self) -> Optional[str]:
        """Тест создания пользователя"""
        print("\n📝 Тест 1: Создание пользователя")
        
        try:
            response = requests.post(
                USER_SERVICE_URL + "/users",
                json={"username": "test_user_" + str(int(time.time()))},
                headers={"Content-Type": "application/json"}
            )
            
            if response.status_code == 201:
                data = response.json()
                self.user_id = data['id']
                print(f"   ✅ Пользователь создан: {data['username']} (ID: {self.user_id})")
                return self.user_id
            else:
                print(f"   ❌ Ошибка создания пользователя: {response.status_code}")
                print(f"   Response: {response.text}")
                return None
                
        except Exception as e:
            print(f"   ❌ Исключение при создании пользователя: {e}")
            return None
    
    def test_invalid_user_post_creation(self) -> bool:
        """Тест создания поста с несуществующим пользователем"""
        print("\n📝 Тест 2: Создание поста с несуществующим пользователем")
        
        try:
            fake_user_id = "fake-user-id-" + str(int(time.time()))
            
            response = requests.post(
                POST_SERVICE_URL + "/posts",
                json={
                    "user_id": fake_user_id,
                    "title": "Пост от несуществующего пользователя",
                    "content": "Этот пост должен быть отклонен"
                },
                headers={"Content-Type": "application/json"}
            )
            
            print(f"   📤 Запрос отправлен (статус: {response.status_code})")
            print(f"   📥 Ответ: {response.json()}")
            
            # Пост должен быть принят в обработку, но отклонен асинхронно
            if response.status_code == 202:
                print("   ✅ Пост принят в обработку (ожидается отклонение)")
                return True
            else:
                print(f"   ⚠️  Неожиданный статус ответа: {response.status_code}")
                return False
                
        except Exception as e:
            print(f"   ❌ Исключение при создании поста: {e}")
            return False
    
    def test_valid_post_creation(self) -> bool:
        """Тест создания поста с существующим пользователем"""
        print("\n📝 Тест 3: Создание поста с существующим пользователем")
        
        if not self.user_id:
            print("   ❌ Нет пользователя для тестирования")
            return False
        
        try:
            response = requests.post(
                POST_SERVICE_URL + "/posts",
                json={
                    "user_id": self.user_id,
                    "title": "Мой первый тестовый пост",
                    "content": "Это содержимое моего тестового поста. Система должна отправить уведомление!"
                },
                headers={"Content-Type": "application/json"}
            )
            
            print(f"   📤 Запрос отправлен (статус: {response.status_code})")
            
            if response.status_code == 202:
                data = response.json()
                self.post_id = data.get('id')
                print(f"   ✅ Пост принят в обработку: {self.post_id}")
                print(f"   📋 Статус: {data.get('status')}")
                
                # Ждем обработки
                print("   ⏳ Ожидание обработки (5 секунд)...")
                time.sleep(5)
                
                return True
            else:
                print(f"   ❌ Ошибка создания поста: {response.status_code}")
                print(f"   📥 Ответ: {response.json()}")
                return False
                
        except Exception as e:
            print(f"   ❌ Исключение при создании поста: {e}")
            return False
    
    def test_manual_notification(self) -> bool:
        """Тест ручной отправки уведомления"""
        print("\n📝 Тест 4: Ручная отправка уведомления")
        
        try:
            response = requests.post(
                NOTIFICATION_SERVICE_URL + "/notify",
                json={
                    "type": "post_created",
                    "username": "test_user",
                    "title": "Ручное тестовое уведомление",
                    "content": "Это тестовое уведомление, отправленное вручную"
                },
                headers={"Content-Type": "application/json"}
            )
            
            if response.status_code == 200:
                print("   ✅ Уведомление отправлено успешно")
                print(f"   📥 Ответ: {response.json()}")
                return True
            else:
                print(f"   ❌ Ошибка отправки уведомления: {response.status_code}")
                print(f"   📥 Ответ: {response.text}")
                return False
                
        except Exception as e:
            print(f"   ❌ Исключение при отправке уведомления: {e}")
            return False
    
    def test_data_retrieval(self) -> bool:
        """Тест получения данных"""
        print("\n📝 Тест 5: Получение данных")
        
        try:
            # Получаем список пользователей
            users_response = requests.get(USER_SERVICE_URL + "/users")
            if users_response.status_code == 200:
                users_data = users_response.json()
                print(f"   👥 Пользователей в системе: {users_data.get('count', 0)}")
            else:
                print(f"   ❌ Ошибка получения пользователей: {users_response.status_code}")
            
            # Получаем список постов
            posts_response = requests.get(POST_SERVICE_URL + "/posts")
            if posts_response.status_code == 200:
                posts_data = posts_response.json()
                print(f"   📄 Постов в системе: {posts_data.get('count', 0)}")
                
                # Проверяем статус нашего тестового поста
                posts = posts_data.get('posts', [])
                for post in posts:
                    if post.get('id') == self.post_id:
                        print(f"   📋 Статус нашего поста: {post.get('status')}")
                        break
                
                return True
            else:
                print(f"   ❌ Ошибка получения постов: {posts_response.status_code}")
                return False
                
        except Exception as e:
            print(f"   ❌ Исключение при получении данных: {e}")
            return False
    
    def run_all_tests(self):
        """Запуск всех тестов"""
        print("🚀 ЗАПУСК ТЕСТИРОВАНИЯ СИСТЕМЫ УВЕДОМЛЕНИЙ")
        print("=" * 50)
        
        # Ожидание запуска сервисов
        if not self.wait_for_services():
            print("❌ Сервисы не запущены. Запустите docker-compose up --build")
            sys.exit(1)
        
        # Выполнение тестов
        tests = [
            ("Создание пользователя", self.test_user_creation),
            ("Пост с несуществующим пользователем", self.test_invalid_user_post_creation),
            ("Пост с существующим пользователем", self.test_valid_post_creation),
            ("Ручное уведомление", self.test_manual_notification),
            ("Получение данных", self.test_data_retrieval)
        ]
        
        results = []
        
        for test_name, test_func in tests:
            try:
                if test_func():
                    results.append((test_name, "✅ ПРОЙДЕН"))
                else:
                    results.append((test_name, "❌ ПРОВАЛЕН"))
            except Exception as e:
                results.append((test_name, f"💥 ОШИБКА: {e}"))
        
        # Итоговый отчет
        print("\n" + "=" * 50)
        print("📊 ИТОГОВЫЙ ОТЧЕТ")
        print("=" * 50)
        
        passed = 0
        for test_name, result in results:
            print(f"{result} {test_name}")
            if result == "✅ ПРОЙДЕН":
                passed += 1
        
        print(f"\n🎯 Результат: {passed}/{len(results)} тестов пройдено")
        
        if passed == len(results):
            print("🎉 ВСЕ ТЕСТЫ ПРОЙДЕНЫ! Система работает корректно!")
        else:
            print("⚠️  Некоторые тесты провалились. Проверьте логи сервисов.")
        
        return passed == len(results)

def main():
    """Главная функция"""
    if len(sys.argv) > 1:
        if sys.argv[1] == "--help" or sys.argv[1] == "-h":
            print("Тестовый скрипт для системы уведомлений с RabbitMQ")
            print("\nИспользование:")
            print("  python test_system.py")
            print("\nСначала убедитесь, что все сервисы запущены:")
            print("  docker-compose up --build")
            return
    
    tester = NotificationSystemTester()
    success = tester.run_all_tests()
    
    # Выход с соответствующим кодом
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
