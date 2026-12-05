# Версионирование признаков с DVC

В Git хранится указатель `data/features.parquet.dvc`. Он описывает версию полной таблицы признаков и меток. Колонка `split` содержит `train` или `test`. Таблица построена из синтетического TDG S с seed `20260827`.

## 1. Установить DVC и настроить папку на Google Drive

В активированном окружении проекта выполните:

```bash
python -m pip install dvc dvc-gdrive
dvc remote add -d -f gdrive gdrive://GOOGLE_DRIVE_FOLDER_ID
```

Замените `GOOGLE_DRIVE_FOLDER_ID` на идентификатор существующей папки из её ссылки в Google Drive. В исходной настройке путь `gdrive://root/Telekom-Churn-Prediction-DVC` указывает на папку с таким именем в корне своего диска. Для общей папки курса используйте её ID. DVC уже инициализирован в проекте.

При первом обращении DVC может запросить авторизацию Google. Если Google требует собственный OAuth-клиент, задайте `gdrive_client_id` и `gdrive_client_secret` через `dvc remote modify --local`. [Документация DVC по Google Drive](https://dvc.org/doc/user-guide/data-management/remote-storage/google-drive)

## 2. Скачать сохранённую версию

```bash
dvc pull data/features.parquet.dvc
```

Команда загружает файл после того, как владелец папки опубликовал эту версию в DVC remote. Исходные дневные CSV для полного обучения и скоринга по новым снимкам подготавливаются отдельно по README.

## 3. Пересобрать и опубликовать версию

Подготовьте `dataset/` по README, затем выполните:

```bash
python main.py --output artifacts/reproduced train --features-output data/features.parquet
dvc add data/features.parquet
dvc push data/features.parquet.dvc
git add .dvc/config data/.gitignore data/features.parquet.dvc
git commit -m "Version the feature dataset with DVC"
```

Настройки авторизации в `.dvc/config.local` хранятся локально.
