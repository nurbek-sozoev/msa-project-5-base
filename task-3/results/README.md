# Ежедневная выгрузка перевозок на K8s CronJob

Каждый день в 20:00 по Москве CronJob запускает контейнер выгрузки. Контейнер выгружает перевозки за текущий день из таблицы `shipments` в PostgreSQL и записывает их в CSV-файл `shipments_<дата>.csv` на томе `shipments-exports`.

## Состав

| Файл | Назначение |
|---|---|
| `app/export.py` | Скрипт выгрузки на Python |
| `app/requirements.txt` | Зависимости скрипта |
| `app/Dockerfile` | Docker-образ `shipments-export:1.0` |
| `k8s/01-namespace.yaml` | Namespace `shipments` |
| `k8s/02-db-secret.yaml` | Логин и пароль БД |
| `k8s/03-postgres.yaml` | Тестовая БД: 90 000 перевозок за последние 3 дня |
| `k8s/04-exports-pvc.yaml` | Том для CSV-файлов |
| `k8s/05-cronjob.yaml` | CronJob выгрузки |

Настройки CronJob:

- запуск каждый день в 20:00 по Москве;
- новый запуск не начинается, пока не закончился предыдущий;
- при ошибке задача повторяется до 3 раз;
- хранятся 3 последних успешных и 3 последних неуспешных запуска.

## Запуск в MiniKube

```bash
cd task-3/results
minikube start
minikube image build -t shipments-export:1.0 app/
kubectl apply -f k8s/
```

Запуск выгрузки вручную, не дожидаясь 20:00:

```bash
kubectl -n shipments create job --from=cronjob/shipments-export shipments-export-manual
kubectl -n shipments logs job/shipments-export-manual
```

Просмотр файла выгрузки:

```bash
minikube ssh -- ls /tmp/hostpath-provisioner/shipments/shipments-exports/exports
```

## Проверка

Чтобы проверить запуск по расписанию, расписание временно меняли на каждую минуту:

```bash
kubectl -n shipments patch cronjob shipments-export -p '{"spec":{"schedule":"* * * * *"}}'
```

CronJob запустил три выгрузки подряд. Каждая выгрузила 30 000 строк за 3 секунды. После проверки расписание вернули командой `kubectl apply -f k8s/05-cronjob.yaml`.

Начало файла выгрузки:

```
id,client_id,driver_id,vehicle_id,origin,destination,status,weight_kg,created_at
3,4,4,4,Новосибирск,Тюмень,CREATED,4293.7,2026-12-15 07:17:52.027214
6,7,7,7,Екатеринбург,Омск,CREATED,7028.7,2026-12-15 08:56:35.012899
```

## Скриншоты

CronJob `shipments-export` с расписанием `0 20 * * *`:

![Cron Jobs](screenshots/01-cronjobs.png)
![Workloads](screenshots/02-workloads.png)

Три успешных запуска по расписанию:

![Jobs](screenshots/03-jobs.png)
![Pods](screenshots/04-pods.png)

Лог выгрузки:

![Лог пода](screenshots/05-pod-logs.png)
