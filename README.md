# ДЗ № 7. Потоковая обработка вакансий

Вариант «Аналитик». Конвейер читает вакансии из Iceberg, передаёт их через Kafka в Ollama и сохраняет ответы в Iceberg.

[Отчёт PDF](output/pdf/REPORT.pdf) · [Выгрузка из Iceberg](answers.csv) · [Журналы итогового прогона](evidence/final/)

## Воспроизведение

Нужны Python 3.11+, Docker Compose, Ollama, исходный архив `hh.zip` и каталог Iceberg ДЗ № 6 с таблицей `silver.analyst`. Укажите путь к папке с `catalog.sqlite`. Подойдёт и распакованный архив каталога ДЗ № 6. Для записи нужна пустая таблица ответов в доступном для записи каталоге.

В первом терминале запустите Ollama.

```bash
OLLAMA_HOST=127.0.0.1:11437 ollama serve
```

Во втором терминале перейдите в каталог проекта и выполните команды.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export LAKE=/path/to/hw6-iceberg
export HH=/path/to/hh.zip
OLLAMA_HOST=127.0.0.1:11437 ollama pull qwen2.5:1.5b

docker compose up -d
for topic in vacancies answers; do
  docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done

python prepare.py --lake "$LAKE" --hh "$HH"
python experiment.py --output evidence-replay/experiment.csv
python run.py --lake "$LAKE" --table gold.vacancy_answers_replay \
  --evidence evidence-replay --output answers-replay.csv
```

`run.py` запускает три сервиса, останавливает сервис модели на 120 секунд в середине потока, затем записывает замеры и сверяет итоговую таблицу с батчем. Для повторного прогона используйте пустые топики и пустую выходную таблицу. Новый контейнер можно запустить с другими значениями `COMPOSE_PROJECT_NAME`, `KAFKA_HOST_PORT` и `KAFKA_BOOTSTRAP_SERVERS`. После прогона остановите контейнер командой `docker compose stop`.
