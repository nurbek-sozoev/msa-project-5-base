# Пакетная обработка данных на Apache Airflow

## Выбранное решение

Для пакетной обработки выбран Apache Airflow 3.4.1.

Требования к решению и то, как Airflow их закрывает:

| Требование | Как закрывается в Airflow |
|---|---|
| Данные из CSV, PostgreSQL, Kafka и внешних API | Готовые хуки и операторы: `PostgresHook`, `HttpOperator`, операторы Kafka-провайдера, чтение файлов из `PythonOperator` |
| Гибкое построение пайплайна | Пайплайн описывается кодом на Python в виде DAG и хранится в Git |
| Интеграция с BigQuery, Redshift, Kafka и Spark | Есть официальные пакеты-провайдеры для каждой системы |
| Встроенный мониторинг и оповещения | Веб-интерфейс со статусами задач и логами, коллбэки `on_success_callback` и `on_failure_callback`, отправка писем через SMTP |
| Объём около 1 млн записей за запуск | Airflow запускает обработку в Spark или BigQuery и отслеживает её статус. Сами данные обрабатывает внешняя система |
| Развёртывание в облаке | Управляемые сервисы Google Cloud Composer и Amazon MWAA, официальный Helm-чарт для Kubernetes |

Альтернативы:

- cron и Quartz запускают задачи по расписанию. Зависимостей между шагами, интерфейса мониторинга и повторов у них нет, их пришлось бы писать самим.
- Spring Batch подходит для обработки внутри одного Java-приложения. Интеграции с BigQuery, Redshift и Spark придётся писать самостоятельно, а для оркестрации нескольких шагов нужен Spring Cloud Data Flow.

Команда маркетинга работает с данными из нескольких систем и строит отчёты, поэтому нужен оркестратор с готовыми интеграциями. Airflow подходит под это требование.

## Интеграция с BigQuery, Redshift, Kafka и Spark

| Система | Пакет-провайдер | Операторы |
|---|---|---|
| BigQuery | `apache-airflow-providers-google` | `BigQueryInsertJobOperator`, `GCSToBigQueryOperator`, `PostgresToGCSOperator` |
| Redshift | `apache-airflow-providers-amazon` | `S3ToRedshiftOperator`, `RedshiftDataOperator` |
| Kafka | `apache-airflow-providers-apache-kafka` | `ConsumeFromTopicOperator`, `ProduceToTopicOperator`, `AwaitMessageSensor` |
| Spark | `apache-airflow-providers-apache-spark` | `SparkSubmitOperator`, `SparkSqlOperator` |
| Spark в Kubernetes | `apache-airflow-providers-cncf-kubernetes` | `SparkKubernetesOperator` |

Провайдеры `google`, `amazon` и `cncf-kubernetes` уже входят в образ `apache/airflow:3.4.1`. Провайдеры Kafka и Spark ставятся через `pip install` в собственном образе на основе официального.

## Ветвление, условия и запуск по событиям

- Ветвление: `BranchPythonOperator` возвращает `task_id` следующей задачи. Задачи другой ветки получают статус `skipped`. В POC он выбирает между отправкой предупреждения и сохранением отчёта.
- Условия: `ShortCircuitOperator` останавливает пайплайн, если функция вернула `False`. Параметр `trigger_rule` задаёт, при каком статусе предыдущих задач запускается следующая: `all_success`, `one_failed`, `none_failed_min_one_success` и другие.
- Запуск по событиям: сенсоры ждут события. `FileSensor` ждёт файл, `AwaitMessageSensor` ждёт сообщение в Kafka. Внешняя система может запустить DAG через REST API (`POST /api/v2/dags/{dag_id}/dagRuns`). DAG можно запускать по обновлению Asset, когда другой DAG записал данные.

## Fallback, retry и email-уведомления

Всё перечисленное есть в Airflow без дополнительного кода:

- Retry: параметры `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay` задаются для задачи или для всех задач DAG через `default_args`.
- Fallback: задача с `trigger_rule="one_failed"` запускается, только если упала одна из предыдущих задач. В ней можно выполнить запасной вариант обработки. Коллбэк `on_failure_callback` вызывается при падении задачи или DAG.
- Email: `EmailOperator` отправляет письмо как шаг пайплайна. `SmtpNotifier` отправляет письмо из коллбэка при успешном или неуспешном завершении DAG.

## Развёртывание в облаке

DAG-файлы не зависят от способа развёртывания. Их можно перенести без изменений, поменяются только подключения.

1. Google Cloud: Cloud Composer. DAG-файлы загружаются в бакет GCS, Composer управляет Airflow сам. Подходит, если отчёты строятся в BigQuery.
2. AWS: Amazon MWAA. DAG-файлы загружаются в S3. Подходит, если отчёты строятся в Redshift.
3. Свой Kubernetes: официальный Helm-чарт `apache-airflow/airflow` с `KubernetesExecutor`. Каждая задача запускается в отдельном поде, количество подов растёт с числом задач. Metadata DB выносится в управляемую PostgreSQL, логи пишутся в S3 или GCS.

Пароли и ключи в облаке хранятся в Secret Manager или AWS Secrets Manager, Airflow читает их через Secrets Backend.

## POC

### Состав

| Файл | Назначение |
|---|---|
| `docker-compose.yaml` | Airflow 3.4.1 с `LocalExecutor`, Metadata DB, база заказов `orders-db`, SMTP-сервер Mailpit |
| `dags/delivery_report_dag.py` | Пайплайн `delivery_report` |
| `data/deliveries.csv` | Файловое хранилище: статусы доставок, 20 строк |
| `initdb/01_orders.sql` | Таблица `orders` в PostgreSQL, 20 заказов |

Основа `docker-compose.yaml`: официальный файл Airflow. Для локального запуска `CeleryExecutor` и Redis заменены на `LocalExecutor`.

### Пайплайн `delivery_report`

1. `read_deliveries` читает CSV со статусами доставок.
2. `read_orders` читает заказы из PostgreSQL. Первая попытка задачи падает специально, чтобы в логах была видна работа retry.
3. `check_failed_deliveries` считает долю доставок со статусом `FAILED` и сумму этих заказов. Если доля больше параметра `threshold` (по умолчанию 0.1), пайплайн идёт в ветку `send_alert`, иначе в ветку `save_report`.
4. `send_alert` отправляет письмо маркетингу с числом неуспешных доставок и суммой заказов.
5. `save_report` выводит в лог, что доля в норме.
6. `end` завершает DAG после любой из веток.

Retry-политика: 3 повтора, первая задержка 10 секунд, задержка растёт экспоненциально.

Письма: при успешном завершении DAG приходит письмо "delivery_report завершился успешно", при ошибке приходит "delivery_report завершился с ошибкой". Письма задаются через `SmtpNotifier` в параметрах DAG `on_success_callback` и `on_failure_callback`.

SMTP-сервер задан в подключении `smtp_default`: хост `mailpit`, порт 1025, отправитель `airflow@example.com`. Подключение создаёт сервис `airflow-init` командой `airflow connections add` при старте стенда. Оно хранится в базе Airflow и видно в Admin → Connections. Параметры подключения шифруются ключом `AIRFLOW__CORE__FERNET_KEY`, он одинаковый для всех контейнеров Airflow.

### Запуск

```bash
cd task-1/results
docker compose up -d
```

- Airflow: http://localhost:8082, логин `airflow`, пароль `airflow`.
- Письма: http://localhost:8025.

Веб-интерфейс Airflow опубликован на порту 8082. Порт задаётся в сервисе `airflow-apiserver`.

DAG создаётся на паузе. После снятия паузы его можно запустить кнопкой Trigger с параметрами:

| Сценарий | Параметры | Результат |
|---|---|---|
| Ветка с предупреждением | `{"threshold": 0.1}` | Доля FAILED 0.2, выполняется `send_alert`, приходят письмо с предупреждением и письмо об успехе |
| Ветка без предупреждения | `{"threshold": 0.5}` | Выполняется `save_report`, `send_alert` пропущен, приходит письмо об успехе |
| Ошибка | `{"fail": true}` | `read_deliveries` падает 4 раза, DAG завершается с ошибкой, приходит письмо об ошибке |

Остановка стенда: `docker compose down -v`.

### Скриншоты

![docker compose ps](screenshots/01-docker-ps.png)
![Список DAG](screenshots/02-dags-list.png)

Граф пайплайна.

![Граф DAG](screenshots/03-dag-graph.png)

Ветвление.

![Ветка send_alert](screenshots/04-run-alert-branch.png)


![Ветка save_report](screenshots/06-run-regular-branch.png)

Retry. `read_orders` упал на попытке 1 и выполнился на попытке 2.

![Попытки read_orders](screenshots/07-retry-tries.png)

Письма об успешном и неуспешном завершении в `SmtpNotifier` и retry-политика в `default_args`. Привязка писем к DAG через `on_success_callback` и `on_failure_callback`.

![Код: SmtpNotifier и retry](screenshots/09-email-settings.png)

Подключение `smtp_default` к SMTP-серверу Mailpit в Admin-ке.

![Список подключений](screenshots/16-smtp-connection-list.png)
![Подключение smtp_default](screenshots/17-smtp-connection-edit.png)

Письма в Mailpit.

![Входящие](screenshots/12-mailpit-inbox.png)
