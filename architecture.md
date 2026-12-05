# Архитектура конвейера

```mermaid
flowchart LR
    subgraph Sources["Источники"]
        CDR["CDR / биллинг"]
        CRM["CRM / активные абоненты"]
        Support["Система поддержки"]
        Labels["Даты прекращения обслуживания"]
    end
    subgraph Storage["Сбор и хранение"]
        Extract["Пакетные выгрузки"]
        Raw["Сырой слой TDG · CSV по дням"]
        Ref["Разметка и паспорт · CSV / JSON"]
        CDR & CRM & Support --> Extract --> Raw
        Labels --> Ref
    end
    subgraph Processing["Подготовка в Spark SQL"]
        Clean["Чтение, валидация и дедупликация"]
        Features["Признаки на дату среза"]
        FeatureStore["features.parquet · версия DVC / Google Drive"]
        Target["Когорты и разметка по времени"]
        Raw --> Clean --> Features
        Ref --> Target
        Features --> Target
        Target --> FeatureStore
    end
    subgraph ML["Обучение и применение"]
        Fit["XGBoost на CPU"]
        Test["Оценка на поздних срезах"]
        Registry["Версия модели · JSON"]
        Score["Пакетный скоринг"]
        Target --> Fit --> Registry
        Target --> Test
        Fit --> Test
        Features --> Score
        Registry --> Score
    end
    subgraph Output["Публикация и BI"]
        Audit["Метрики и журнал качества"]
        Mart["Витрина рисков · Parquet"]
        DB["PostgreSQL · churn_scores"]
        BI["BI · ранжирование риска"]
        Campaign["Приоритизация обзвона"]
        Test --> Audit
        Clean --> Audit
        Score --> Mart --> Campaign
        Mart --> DB --> BI
    end
```

Локальный прототип получает уже сформированные выгрузки TDG. `main.py train` выполняет этапы подготовки, разметки, обучения, оценки и публикации в нужном порядке. `main.py score` получает актуальный срез CRM, признаки и опубликованную модель. Контейнеризация описана в `Dockerfile`. Витрина готова для подключения к отчётности через Parquet.

Spark читает дневные CSV-партиции, проверяет кодировку, очищает и дедуплицирует записи, учитывает время поступления CDR и агрегирует события по абоненту и дате расчёта. В Python передаётся матрица признаков на уровне «абонент — дата» для обучения и скоринга XGBoost. Справочник абонентов и метки читаются отдельно.

По умолчанию Spark работает в локальном режиме `local[4]`. Для запуска на кластере требуется общее файловое хранилище для Spark-драйвера и исполнителей. Память драйвера при обучении зависит от размера матрицы признаков XGBoost.

Compose запускает PostgreSQL, ждёт готовности базы и запускает конвейер. Конвейер публикует один срез прогнозов в транзакции. BI стартует после публикации и читает последний срез из PostgreSQL. DVC связывает выгрузку признаков с коммитом Git через файл `data/features.parquet.dvc`.
