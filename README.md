# NimbusDesk

Учебный агент поддержки. FastAPI принимает вопросы и отдаёт ответ по SSE. Второй HTTP-сервис отвечает за тарифы, инциденты и обращения. Данные и векторы хранятся в PostgreSQL 16 с pgvector.

[Условие](ASSIGNMENT.md) · [Отчёт](reports/REPORT.md) · [Протокол сравнения](reports/PLAN.md)

## Запуск

Нужны Python 3.10+ и Docker Compose v2 с поддержкой `gpus`. На Windows используется Docker Desktop с Linux-контейнерами. Все команды выполняются из корня проекта.

Для тестов достаточно CPU и интернета для первой сборки. Скрипт скачивает в `encoder/` токенизатор и ONNX-веса multilingual-e5-small (около 135 МБ), проверяет SHA-256. Поиск по документам и памяти работает через pgvector. При первом запуске создаётся локальный `.env` со случайными токенами. Не удаляйте его, пока используете созданный том БД.

```bash
python tools/validate_data.py
python run.py test
```

Для реальных ответов нужен GPU NVIDIA. Эксперимент проведён на RTX 4070 Laptop с 8 ГиБ. Скачайте веса один раз в каталог `model`. Платный API не нужен. Профиль `gpu` запускает vLLM с контекстом 4096 токенов. Приложение использует потоковый Chat Completions, учёт токенов и выбор из списка команд через `structured_outputs.choice`.

```bash
python -m pip install huggingface_hub
hf download Qwen/Qwen2.5-3B-Instruct-AWQ --revision 3559b226e8ce77211e2c1bd7ddfb7686fec4d6dd --local-dir model
python run.py up
python run.py health
```

В ответе ожидаются `chunks=22`, `domain=True` и `llm=True`. Если модель недоступна, проверьте `docker compose --profile gpu logs llm`. [Swagger](http://127.0.0.1:18080/docs) и [просмотр трасс](http://127.0.0.1:18080/) доступны локально.

| Make | Без Make, например в Git Bash |
|---|---|
| `make up` | `python run.py up` |
| `make health` | `python run.py health` |
| `make seed` | `python run.py seed` |
| `make test` | `python run.py test` |
| `make dev` | `python run.py dev baseline` |
| `make eval CONFIG=baseline` | `python run.py eval baseline` |
| `make eval CONFIG=candidate` | `python run.py eval candidate` |
| `make load CONFIG=baseline CONCURRENCY=4` | `python run.py load baseline 4` |
| `make down` | `python run.py down` |
| `make clean` | `python run.py clean` |

`up` и `test` собирают образ и запускают индексацию. Повторный `seed` сохраняет обращения и диалоги. `down` оставляет данные в томе. **`clean` удаляет том БД проекта nimbus-hw3 вместе с диалогами, памятью, трассами и созданными обращениями.** Каталоги `model`, `encoder` и `reports` остаются на диске. Повторный эксперимент перезаписывает одноимённые результаты в `reports`.

## Проверка результатов

Для просмотра сданных результатов достаточно `python metrics.py` без Docker. [В отчёте](reports/REPORT.md) разобраны ошибки и трассы.

Для нового эксперимента после `up` выполните команды ниже. Оценка с настоящей моделью запускается отдельно от тестов.

```bash
python run.py dev baseline
python run.py dev candidate
python run.py eval baseline
python run.py eval candidate
for n in 1 4 8; do python run.py load baseline "$n"; done
python metrics.py
```

Каждая попытка получает новый `ns`. После повторного запуска для смысловых метрик нужны новые оценки в `reports/review.csv` по [шкале](reports/PLAN.md). До этого скрипт покажет только измерения и автоматические проверки.

## Демонстрация в Git Bash

```bash
cli() { docker compose exec -T agent python cli.py "$@"; }
cli chat alice a "Сколько дней хранится корзина на Team?"
cli chat alice b "Сейчас работает вход?"
cli memory alice client_os Linux
cli chat alice c "Для какой ОС я просил инструкции?"
cli chat alice d "Покажи T200"
cli chat alice e "Подготовь обращение о медленной загрузке"
```

Проверьте ссылку на актуальный документ, вызовы API, память в новом диалоге и отказ в доступе. Последняя команда возвращает черновик. Подставьте значение поля `proposal` вместо `ID` в обе команды. Ожидается один и тот же номер обращения.

```bash
cli confirm alice e ID
cli confirm alice e ID
cli history alice e
cli trace alice REQUEST_ID
```

Для трассы нужен `id` из ответа. В веб-интерфейсе используйте токен владельца из `.env`. Для изменения факта повторите `cli memory alice client_os Windows`, для удаления вызовите `cli memory alice client_os`.

```bash
python run.py switch candidate
cli history alice e
python run.py switch baseline
cli history alice e
python run.py test
```

После переключений история сохраняется. В `reports/checks.json` смотрите `dev-17` для потери ответа после записи, `reindex` для смены версии документа в отдельной копии и `switch` для отката. На время тестов контейнер приложения может перезапуститься.

## HTTP

Токен передаётся как `Authorization: Bearer …`. В `POST /chat` отправляются `session`, `idempotency_key` и одно из полей `text` или `confirm`. Событие `start` содержит ID, `text` — часть ответа, `end` — итоговый статус. При ошибке частичный текст нужно отбросить. В `PUT /memory` передаются `key` и `value`, значение `null` удаляет факт. Для чтения доступны `GET /trace/{id}` и `GET /history/{session}`.
