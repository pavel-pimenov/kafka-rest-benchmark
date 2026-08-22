# Kafka / Redpanda REST Benchmark

Бенчмарк сравнивает пропускную способность (throughput) записи сообщений в
[Kafka](https://kafka.apache.org/) и [Redpanda](https://redpanda.com/) четырьмя
способами:

| Режим            | Транспорт            | Клиент                          |
| ---------------- | -------------------- | ------------------------------- |
| Kafka binary     | native Kafka протокол | `confluent-kafka` (librdkafka)  |
| Kafka REST       | HTTP через Confluent REST Proxy | `requests`            |
| Redpanda binary  | native Kafka протокол | `confluent-kafka` (librdkafka)  |
| Redpanda REST    | HTTP через Redpanda Pandaproxy | `requests`            |

## Описание проекта

Проект запускает изолированный стенд через `docker-compose` и измеряет время
отправки пакета JSON-сообщений одинаковой структуры (имитация CDC-сигналов).

Стек сервисов (`docker-compose.yml`):

- **kafka** — `confluentinc/cp-kafka:7.6.3`, KRaft-режим (без Zookeeper).
- **redpanda** — `redpandadata/redpanda:v24.2.7` с включённым Pandaproxy (REST).
- **rest-proxy** — `confluentinc/cp-kafka-rest:7.6.3` (Confluent REST Proxy для Kafka).
- **benchmark** — Python-скрипт `benchmark/benchmark.py`.

Каждое сообщение содержит поля `ts`, `op`, `pk`, `sys`, `metadata`, `data`
(имитация события изменения данных). Сообщения сериализуются в JSON; для REST
endpoint'ов ключ и значение кодируются в base64 (бинарный формат Confluent
`application/vnd.kafka.binary.v2+json`).

### Методика измерений

- Размер пакета (`BATCH_SIZE`): **5000** сообщений за один вызов.
- Прогрев (`WARMUP`): **1** прогон (не учитывается в результатах).
- Итерации (`ITERATIONS`): **3** измеренных прогона.
- Итог — среднее время по итерациям и расчётная скорость `BATCH_SIZE / avg`
  (сообщений в секунду).
- Для binary-режима используется `acks=1`, `linger.ms=5`, пакетная отправка
  с `flush()` в конце.

Параметры задаются переменными окружения и легко меняются в `docker-compose.yml`.

## Результаты теста

Тест пройден успешно — все 4 режима отработали без ошибок.

Конфигурация прогона: `BATCH_SIZE=5000`, `ITERATIONS=3`, `WARMUP=1`,
`TOPIC=benchmark-topic`.

```
================================================================
Rank  Protocol             avg sec           msg/s
1     Kafka binary          0.0282         177,023
2     Redpanda binary       0.0284         176,106
3     Kafka REST            0.0771          64,856
4     Redpanda REST         6.2749             797
================================================================
Fastest: Kafka binary at 177,023 msg/s
Kafka binary is 222.16x faster than Redpanda REST
```

| Место | Протокол         | Среднее время, с | Пропускная способность, msg/s |
| ----- | ---------------- | ---------------- | ----------------------------- |
| 1     | Kafka binary     | 0.0282           | 177 023                       |
| 2     | Redpanda binary  | 0.0284           | 176 106                       |
| 3     | Kafka REST       | 0.0771           | 64 856                        |
| 4     | Redpanda REST    | 6.2749           | 797                           |

> Примечание: в первых прогонах при «холодном» старте Redpanda бинарный клиент
> мог выдавать таймауты `ApiVersionRequest`, что завышало время первого измерения.
> Приведённые выше цифры — стабильный прогон после прогрева.

## Выводы

1. **Нативный протокол значительно быстрее REST.** Kafka/Redpanda binary
   (~176–177 тыс. msg/s) в **~2.7 раза** быстрее Kafka REST и в **~222 раза**
   быстрее Redpanda REST. HTTP-прокси добавляют существенные накладные расходы
   на сериализацию, base64, сетевой round-trip и пакетную обработку на стороне
   прокси.

2. **Kafka и Redpanda на нативном протоколе практически равны** (~177 vs ~176 тыс.
   msg/s) — в рамках погрешности одной машины (бенчмарк запускался внутри Docker
   на общем хосте, без выделенного сетевого изоляции).

3. **Kafka REST (Confluent) заметно эффективнее Redpanda REST.** 64 856 vs
   797 msg/s — разница более чем в 80 раз. Это ключевой результат теста:
   Pandaproxy в данной конфигурации (`v24.2.7`, `--overprovisioned`, 4G памяти)
   сильно уступает Confluent REST Proxy по пропускной способности при
   батч-загрузке base64-сообщений.

4. **Рекомендация.** Для высоконагруженной записи использовать нативный
   Kafka-протокол (librdkafka / официальные клиенты). REST-шлюзы стоит
   применять только там, где нативный клиент недоступен (например, легковесные
   клиенты без бинарных зависимостей), и предпочтение отдавать Confluent REST
   Proxy перед Redpanda Pandaproxy при сопоставимых нагрузках.

## Как запустить

```bash
docker compose up --build
# или один прогон в foreground:
docker compose run --rm benchmark
```

Параметры (`BATCH_SIZE`, `ITERATIONS`, `WARMUP`, `TOPIC`) задаются в секции
`environment` сервиса `benchmark` в `docker-compose.yml`.
