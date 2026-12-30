# ДЗ 7. Потоковая обработка вакансий

[Отчёт](report.pdf) | [Выгрузка Iceberg](answers.csv) | [Метрики](logs/metrics.csv) | [Проверка](logs/check.json)

## Среда

Python 3.12, Docker Compose и каталог Iceberg из ДЗ 6. Переменная HW6_HOME задаёт папку с catalog.db и lake. Для повторной подготовки нужны обе таблицы, silver.php и bronze.vacancies. Полный текст вакансий хранится в Bronze. В архиве ДЗ 6 сохранены только Silver и Gold, поэтому для нового стенда потребуется также выполнить загрузку Bronze из исходного CSV.

## Подготовка

Команды выполняются из корня проекта в PowerShell. Нужны свободные порты 19092 и 18707, пустые топики и пустая таблица stream.answers. Для повторного эксперимента используйте отдельный стенд, чтобы сохранить результаты первого запуска.

~~~powershell
python -m pip install -r requirements.txt
$env:HW6_HOME = "D:/HW6-Iceberg"
python prepare.py
python long_texts.py
docker compose -p hw7 up -d --wait --wait-timeout 160
docker exec hw7-kafka kafka-topics --bootstrap-server broker:29092 --create --topic vacancies --partitions 1 --replication-factor 1
docker exec hw7-kafka kafka-topics --bootstrap-server broker:29092 --create --topic answers --partitions 1 --replication-factor 1
~~~

## Запуск

~~~powershell
python -u run.py > logs/run.log
python verify.py
docker compose -p hw7 stop
~~~

Сценарий run.py запускает backend.py, sink.py, producer.py и decision.py. После 75 подтверждений он принудительно завершает процесс decision.py, ждёт 120 секунд и повторно запускает его с группой php-decision. Проверка verify.py сопоставляет последовательность ID и смещений в журналах с таблицей Iceberg и сохраняет ответы в answers.csv.

В selection.csv приведены ID, даты публикации, позиции до удаления повторов и длины описаний. Исходный batch.json создаётся локально. Схемы обоих сообщений находятся в schemas. В long_texts.csv приведены замеры функции классификации в миллисекундах без сетевого вызова и задержки.
