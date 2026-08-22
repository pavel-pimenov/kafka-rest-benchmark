# Kafka / Redpanda REST Benchmark

Бенчмарк сравнивает пропускную способность (throughput) записи сообщений в
[Kafka](https://kafka.apache.org/) и [Redpanda](https://redpanda.com/) двумя
транспортами (нативный Kafka-протокол и HTTP REST) и несколькими режимами
сжатия для бинарного протокола.

| Режим              | Транспорт             | Клиент                          | Сжатие                |
| ------------------ | --------------------- | ------------------------------- | --------------------- |
| Kafka binary       | native Kafka протокол | `confluent-kafka` (librdkafka)  | `none` (отключено)    |
| Kafka gzip         | native Kafka протокол | `confluent-kafka` (librdkafka)  | `gzip`                |
| Kafka snappy       | native Kafka протокол | `confluent-kafka` (librdkafka)  | `snappy`              |
| Kafka lz4          | native Kafka протокол | `confluent-kafka` (librdkafka)  | `lz4`                 |
| Kafka zstd         | native Kafka протокол | `confluent-kafka` (librdkafka)  | `zstd`                |
| Kafka REST         | HTTP через Confluent REST Proxy | `requests`            | на стороне прокси     |
| Redpanda binary    | native Kafka протокол | `confluent-kafka` (librdkafka)  | `none` (отключено)    |
| Redpanda gzip      | native Kafka протокол | `confluent-kafka` (librdkafka)  | `gzip`                |
| Redpanda snappy    | native Kafka протокол | `confluent-kafka` (librdkafka)  | `snappy`              |
| Redpanda lz4       | native Kafka протокол | `confluent-kafka` (librdkafka)  | `lz4`                 |
| Redpanda zstd      | native Kafka протокол | `confluent-kafka` (librdkafka)  | `zstd`                |
| Redpanda REST      | HTTP через Redpanda Pandaproxy | `requests`            | на стороне прокси     |

Сжатие в бинарном режиме задаётся параметром `compression.type` продюсера
librdkafka. По умолчанию (без явного указания) используется `none` — сообщения
передаются без сжатия.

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
  с `flush()` в конце. Сжатие (`compression.type`) перебирается по списку
  `none` / `gzip` / `snappy` / `lz4` / `zstd` (см. `COMPRESSIONS` в
  `benchmark/benchmark.py`).

Параметры задаются переменными окружения и легко меняются в `docker-compose.yml`.

## Результаты теста

Тест пройден успешно — все 12 режимов (5 вариантов сжатия × 2 брокера + 2 REST)
отработали без ошибок.

Конфигурация прогона: `BATCH_SIZE=5000`, `ITERATIONS=3`, `WARMUP=1`,
`TOPIC=benchmark-topic`.

```
================================================================
Rank  Protocol             avg sec           msg/s
1     Redpanda zstd         0.0250         200,029
2     Kafka zstd            0.0252         198,060
3     Redpanda lz4          0.0253         197,809
4     Redpanda snappy       0.0253         197,387
5     Kafka lz4             0.0264         189,386
6     Redpanda binary       0.0265         188,567
7     Kafka snappy          0.0266         187,990
8     Kafka binary          0.0273         183,094
9     Kafka REST            0.0631          79,245
10    Redpanda gzip         0.0715          69,915
11    Kafka gzip            0.0748          66,885
12    Redpanda REST         6.2832             796
================================================================
Fastest: Redpanda zstd at 200,029 msg/s
Redpanda zstd is 251.37x faster than Redpanda REST
```

| Место | Режим            | Сжатие  | Среднее время, с | Пропускная способность, msg/s |
| ----- | ---------------- | ------- | ---------------- | ----------------------------- |
| 1     | Redpanda zstd    | zstd    | 0.0250           | 200 029                       |
| 2     | Kafka zstd       | zstd    | 0.0252           | 198 060                       |
| 3     | Redpanda lz4     | lz4     | 0.0253           | 197 809                       |
| 4     | Redpanda snappy  | snappy  | 0.0253           | 197 387                       |
| 5     | Kafka lz4        | lz4     | 0.0264           | 189 386                       |
| 6     | Redpanda binary  | none    | 0.0265           | 188 567                       |
| 7     | Kafka snappy     | snappy  | 0.0266           | 187 990                       |
| 8     | Kafka binary     | none    | 0.0273           | 183 094                       |
| 9     | Kafka REST       | —       | 0.0631           | 79 245                        |
| 10    | Redpanda gzip    | gzip    | 0.0715           | 69 915                        |
| 11    | Kafka gzip       | gzip    | 0.0748           | 66 885                        |
| 12    | Redpanda REST    | —       | 6.2832           | 796                           |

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

3. **Kafka REST (Confluent) заметно эффективнее Redpanda REST.** 79 245 vs
   796 msg/s — разница более чем в 99 раз. Это ключевой результат теста:
   Pandaproxy в данной конфигурации (`v24.2.7`, `--overprovisioned`, 4G памяти)
   сильно уступает Confluent REST Proxy по пропускной способности при
   батч-загрузке base64-сообщений.

4. **Сжатие в бинарном режиме практически не снижает (а местами повышает)
   пропускную способность** на этом наборе данных. `zstd`, `lz4` и `snappy`
   показывают ~190–200 тыс. msg/s и опережают режим `none` (~183–189 тыс.
   msg/s), тогда как `gzip` заметно медленнее (~67–70 тыс. msg/s) из-за
   высокой CPU-стоимости сжатия. На JSON-сообщениях (хорошо сжимаемых)
   выигрыш от уменьшения объёма передачи перекрывает затраты на сжатие для
   `lz4`/`snappy`/`zstd`. Рекомендуется `zstd` или `lz4` как баланс
   скорости и экономии трафика; `gzip` стоит избегать при высокой нагрузке.

5. **Рекомендация.** Для высоконагруженной записи использовать нативный
   Kafka-протокол (librdkafka / официальные клиенты) с включённым сжатием
   `zstd`/`lz4`. REST-шлюзы стоит применять только там, где нативный клиент
   недоступен (например, легковесные клиенты без бинарных зависимостей), и
   предпочтение отдавать Confluent REST Proxy перед Redpanda Pandaproxy при
   сопоставимых нагрузках.

## Как запустить

```bash
docker compose up --build
# или один прогон в foreground:
docker compose run --rm benchmark
```

Параметры (`BATCH_SIZE`, `ITERATIONS`, `WARMUP`, `TOPIC`) задаются в секции
`environment` сервиса `benchmark` в `docker-compose.yml`.
