# ДЗ № 7. Потоковая обработка вакансий аналитиков

`silver.analyst` → `prepare.py` → `producer.py` → Kafka `vacancies` → `decision.py` → локальный Ollama → Kafka `answers` → `sink.py` → Iceberg.

[Отчёт](REPORT.md) · [Выгрузка из Iceberg](answers.csv) · [Журналы и замеры](evidence/)

## Воспроизведение

Нужны Python 3.11 или новее, Docker с Compose, локальный Ollama, каталог из ДЗ № 6 и исходный `hh.zip`. В качестве каталога можно использовать рабочую папку ДЗ № 6 либо распакованный `hw6-iceberg.tar.gz` из предыдущего проекта. Укажите путь к папке с `catalog.sqlite`. Для архива `original_root.txt` позволяет прочитать файлы, ссылки на которые были сохранены как абсолютные пути. Архив следует распаковывать в постоянное место, поскольку в Iceberg хранятся абсолютные пути к файлам таблиц.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export LAKE=/path/to/hw6-iceberg
export HH=/path/to/hh.zip
export OLLAMA_HOST=127.0.0.1:11437
ollama serve
```

В другом терминале активируйте то же окружение, задайте `LAKE`, `HH` и выполните команды ниже. Подготовленный батч сохранится в `data/vacancies.jsonl`. Docker по умолчанию слушает порт 19092 только на localhost. Каталогу Iceberg нужна доступная для записи директория.

```bash
export OLLAMA_HOST=127.0.0.1:11437
export OLLAMA_URL=http://127.0.0.1:11437
export OLLAMA_MODEL=qwen2.5:1.5b
export HW7_FORMAT_PROMPT=codes
export HW7_GRADE_PROMPT=codes
ollama pull "$OLLAMA_MODEL"

docker compose up -d
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic vacancies --partitions 1 --replication-factor 1
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic answers --partitions 1 --replication-factor 1

python prepare.py --lake "$LAKE" --hh "$HH"
python experiment.py --output evidence-replay/experiment.csv
python run.py --lake "$LAKE" --table gold.vacancy_answers_replay \
  --evidence evidence-replay --output answers-replay.csv
```

`run.py` запускает три сервиса. В середине потока скрипт посылает сервису модели `SIGKILL`, ждёт 120 секунд и поднимает его с тем же consumer group. Затем сверяет идентификаторы входных вакансий со строками Iceberg и сохраняет CSV. Для режима с разбиением описаний есть флаг `--chunked`.

Для повторного опыта нужны пустые топики и пустая таблица ответов. Чтобы сохранить данные предыдущего прогона, задайте новые `COMPOSE_PROJECT_NAME`, `KAFKA_HOST_PORT` и `KAFKA_BOOTSTRAP_SERVERS`, например `hw7-replay`, `19093` и `127.0.0.1:19093`, перед запуском Docker и скриптов. После прогона остановите контейнер командой `docker compose stop` в том же окружении.

## Гарантии записи

Сервис модели подтверждает Kafka offset только после подтверждения публикации ответа. Приёмник подтверждает второй offset после записи Iceberg. Если сервис модели падает между публикацией ответа и подтверждением offset, Kafka может доставить ответ повторно. В топике `answers` одна партиция и запись в таблицу ведёт одна группа, поэтому при повторной доставке приёмник проверяет `vacancy_id` в текущем снапшоте и сохраняет первый ответ. Схемы обоих топиков лежат в [schemas](schemas/).
