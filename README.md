# exercise-3-producer-consumer-with-kafka

## Завдання:
1. Створити python або java проєкт який буде відігравати роль продюсера.

2. Продюсер читатиме з csv файлу дані й на базі кожного запису формувати повідомлення/подію яку відправлятиме до Kafka кластеру. 

3. Kafka кластер має складатися з наступних компонентів:

- a. Zookeeper; 
- b. Broker1;
- c. Broker2;
- e. Kafka UI;

4. Kafka кластер повинен мати два топіки (Topic1, Topic2), кожне сформоване повідомлення продюсером потрібно публікувати у Topic1 і Topic2.

5. За допомогою Kafka UI перевірте чи надходять повідомлення.

6. Продюсер, Kafka кластер повинні запускатися за допомогою Docker.

## Запуск

Потрібні Docker і Docker Compose.

```bash
docker compose up --build -d
```
**Kafka UI** — `http://localhost:8080` (кластер `lab-cluster`) →  **Topic1** / **Topic2**
