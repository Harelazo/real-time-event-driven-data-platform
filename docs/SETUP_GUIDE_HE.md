# Real-Time Event-Driven Data Platform — מדריך התקנה והרצה

המדריך הזה מסביר איך להרים את הפרויקט ממחשב נקי ולהריץ את הזרימה המרכזית מקצה לקצה.

הפרויקט רץ מקומית באמצעות:

* Python 3.14
* Apache Kafka דרך Docker Compose
* Parquet על מערכת הקבצים המקומית
* DuckDB
* Streamlit

לא נדרשים שירותי ענן בתשלום.

---

## 1. דרישות מוקדמות

יש להתקין:

* Git
* Docker Desktop
* Python 3.14
* חיבור לאינטרנט לצורך הורדת dependencies ו־Docker image בהרצה הראשונה

ה־scripts בפרויקט משתמשים ב־Bash.

### בדיקת Git

```bash
git --version
```

### בדיקת Docker

```bash
docker --version
```

### בדיקת Docker Compose

```bash
docker compose version
```

### בדיקה ש־Docker Desktop פועל

```bash
docker info
```

אם הפקודה נכשלת, יש להפעיל את Docker Desktop לפני שממשיכים.

### בדיקת Python

```bash
python3.14 --version
```

נדרשת גרסה:

```text
Python 3.14
```

הפרויקט מוגדר עבור:

```text
>=3.14,<3.15
```

---

## 2. הורדת הפרויקט

```bash
git clone https://github.com/Harelazo/real-time-event-driven-data-platform.git
```

כניסה לתיקייה:

```bash
cd real-time-event-driven-data-platform
```

מבנה מרכזי של הפרויקט:

```text
.github/
docs/
scripts/
sql/
src/
tests/

docker-compose.yml
pyproject.toml
README.md
```

---

## 3. יצירת סביבת Python

הפרויקט כולל את:

```text
scripts/setup_python.sh
```

הרץ:

```bash
bash scripts/setup_python.sh
```

ה־script:

1. מחפש `python3.14`.
2. יוצר `.venv` אם היא עדיין לא קיימת.
3. מפעיל את הסביבה הווירטואלית.
4. מתקין את הפרויקט ואת dependencies הפיתוח.
5. מריץ את כל הטסטים.

ההתקנה מתבצעת באמצעות:

```bash
python -m pip install -e ".[dev]"
```

בין ה־dependencies המרכזיים:

```text
confluent-kafka
pydantic
pyarrow
duckdb
pytz
streamlit
pytest
```

### אם Python 3.14 נמצא בנתיב אחר

אפשר להעביר executable ידנית:

```bash
PYTHON_BIN=/path/to/python3.14 \
  bash scripts/setup_python.sh
```

---

## 4. הפעלת הסביבה הווירטואלית

```bash
source .venv/bin/activate
```

אחרי ההתקנה אין צורך להשתמש ב:

```text
PYTHONPATH=src
```

אפשר להריץ ישירות:

```bash
python -m producer.app
python -m consumer.app
python -m backfill.app
python -m quality.app
```

---

## 5. הרצת הטסטים

ה־setup script כבר מריץ את הטסטים פעם אחת.

אפשר להריץ אותם שוב:

```bash
python -m pytest -q
```

הטסטים מכסים בין היתר:

* event contracts
* generator deterministic
* producer
* Parquet publication
* micro-batching
* Kafka offset boundaries
* crash-after-publish behavior
* Bronze / Curated deduplication
* analytics
* schema evolution
* observability
* offline backfill
* Data Quality
* dashboard data

אין צורך ב־Kafka אמיתי כדי להריץ את ה־automated test suite.

---

## 6. הפעלת Kafka ויצירת Topics

הרץ:

```bash
bash scripts/bootstrap_kafka.sh
```

ה־script מבצע:

```text
הפעלת Kafka המקומי
        ↓
המתנה עד שה־broker זמין
        ↓
יצירת topics חסרים
        ↓
הצגת תיאור ה־topics
```

Kafka נגיש ב:

```text
localhost:9092
```

### Main Topic

```text
orders.events.v1
```

ב־clean environment:

```text
3 partitions
replication factor 1
```

### Dead-Letter Queue Topic

```text
orders.events.dlq.v1
```

ב־clean environment:

```text
1 partition
replication factor 1
```

### הערה חשובה

ה־script משתמש ב:

```text
--if-not-exists
```

לכן הוא יוצר את התצורה הרצויה כאשר ה־topic עדיין לא קיים.

אם topic כבר קיים עם מספר partitions אחר, ה־script לא משנה אותו אוטומטית.

---

## 7. בדיקת Kafka

```bash
docker compose ps
```

לצפייה בלוגים:

```bash
docker compose logs broker
```

---

## 8. סדר ההפעלה הנכון

Consumer חדש מוגדר עם:

```text
auto.offset.reset = latest
```

לכן ב־demo רגיל סדר ההפעלה צריך להיות:

```text
Kafka
↓
Consumer
↓
Producer
```

כלומר יש להפעיל את ה־consumer לפני שליחת האירועים שאותם רוצים לראות.

---

## 9. הפעלת Consumer ראשון

בטרמינל:

```bash
source .venv/bin/activate
```

ואז:

```bash
python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo
```

ה־consumer מאזין ל:

```text
orders.events.v1
```

הגדרות חשובות:

```text
enable.auto.commit = false
auto.offset.reset = latest
```

כלומר Kafka offsets מבוצעים ידנית על ידי האפליקציה.

---

## 10. הפעלת Consumer שני

כדי להדגים Consumer Group, פתח טרמינל נוסף:

```bash
source .venv/bin/activate
```

והרץ:

```bash
python -m consumer.app \
  --client-id consumer-2 \
  --group-id portfolio-demo
```

שני ה־consumers משתמשים באותו:

```text
group.id = portfolio-demo
```

Kafka יכול לחלק ביניהם את שלושת ה־partitions.

החלוקה המדויקת יכולה להשתנות בזמן rebalance.

---

## 11. יצירת Events

פתח טרמינל נוסף:

```bash
source .venv/bin/activate
```

הרץ:

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

ה־producer שולח ל:

```text
orders.events.v1
```

כאשר:

```text
key = order_id
```

וה־producer משתמש ב:

```text
acks = all
```

ה־generator deterministic.

אותם:

```text
event_count
seed
order_created_version
```

ייצרו את אותו רצף לוגי של events.

---

## 12. מה ה־Consumer עושה

עבור event חוקי:

```text
Kafka record
        ↓
Pydantic validation
        ↓
Normalization
        ↓
MicroBatch
        ↓
Parquet publication
        ↓
Kafka offset commit
```

ה־batch נשטף כאשר מגיעים ל:

```text
100 records
```

או לאחר בערך:

```text
5 seconds
```

לכן בהרצה קטנה כדאי להמתין מספר שניות לאחר סיום ה־producer.

---

## 13. Bronze Data

ה־events נשמרים תחת:

```text
data/bronze/order_events/
```

ה־dataset מחולק לפי:

```text
event_date
```

לדוגמה:

```text
data/
└── bronze/
    └── order_events/
        └── event_date=2026-01-01/
            └── batch_<uuid>.parquet
```

כל row כולל גם Kafka metadata כגון:

```text
kafka_topic
kafka_partition
kafka_offset
ingested_at
```

התיקייה:

```text
data/
```

היא generated local data ואינה מיועדת ל־Git.

---

## 14. הרצת Data Quality

לאחר שקיים Bronze:

```bash
python -m quality.app
```

האפליקציה:

1. קוראת את Bronze Parquet.
2. בונה את שכבות DuckDB downstream.
3. מריצה Data Quality checks.
4. מדפיסה JSON report.

כל check כולל:

```text
check_name
status
observed
expected
details
```

הסטטוסים האפשריים:

```text
PASS
WARN
FAIL
```

Duplicate ב־Bronze יכול להיות:

```text
WARN
```

כי duplicates אפשריים תחת at-least-once.

Duplicate ב־Curated הוא:

```text
FAIL
```

כי Curated אמור להכיל event לוגי יחיד לכל `event_id`.

---

## 15. Offline Rebuild / Backfill

אפשר לבנות מחדש את שכבות האנליטיקה מ־Bronze קיים ללא Kafka.

### Full rebuild

```bash
python -m backfill.app
```

### Rebuild ליום מסוים

```bash
python -m backfill.app \
  --event-date 2026-01-01
```

פורמט התאריך:

```text
YYYY-MM-DD
```

ה־backfill:

* קורא Bronze שכבר נשמר
* לא צורך Kafka
* לא משנה את Bronze
* משתמש באותה Curated logic
* משתמש באותם SQL analytics

---

## 16. הפעלת Dashboard

לאחר שקיים Bronze:

```bash
streamlit run src/dashboard/app.py
```

Streamlit יציג כתובת מקומית שאפשר לפתוח בדפדפן.

ה־dashboard מציג בין היתר:

### Overview

* Total Orders
* Payment Rate
* Cancellation Rate
* Bronze Duplicates

### Lifecycle

* Paid Orders
* Cancelled Orders
* Shipped Orders
* Unique Events
* Average Creation → Payment
* Average Creation → Shipment

### Additional Views

* Duplicate Metrics
* Schema Versions
* Anomalies
* Data Quality

ה־sidebar מאפשר:

```text
All dates
```

או:

```text
Specific date
```

הפילטר משנה את ה־data scope, אך לא את הגדרות ה־metrics.

---

## 17. יצירת Duplicate מכוון

ה־producer כולל מצב שמייצר duplicate בכוונה:

```bash
python -m producer.app \
  --event-count 20 \
  --seed 43 \
  --generation-rate 0 \
  --duplicate-first-event
```

ההתנהגות הצפויה:

```text
Bronze
→ יכול להכיל שתי physical occurrences
```

אבל:

```text
Curated
→ deduplicate by event_id
```

ה־duplicate לא מוסתר בזמן ingestion.

---

## 18. יצירת Schema Version 2

`order_created` תומך ב:

```text
schema_version = 1
```

וגם:

```text
schema_version = 2
```

Version 2 מוסיף:

```text
sales_channel
```

להפקת v2:

```bash
python -m producer.app \
  --event-count 20 \
  --seed 44 \
  --generation-rate 0 \
  --order-created-version 2
```

שתי הגרסאות מנורמלות לאותו downstream schema.

ב־v1:

```text
sales_channel = NULL
```

וב־v2 השדה יכול להכיל ערך.

---

## 19. Failure Injection

ל־consumer קיימים flags שמאפשרים להדגים failure scenarios:

```text
--crash-before-processing
--crash-after-processing
--crash-after-publish-before-commit
--crash-after-commit
```

התרחיש החשוב ביותר:

```bash
python -m consumer.app \
  --client-id crash-demo \
  --group-id crash-demo-group \
  --crash-after-publish-before-commit
```

המשמעות:

```text
Parquet publish מצליח
        ↓
האפליקציה קורסת
        ↓
Kafka offset לא committed
        ↓
Kafka יכול לשלוח שוב את אותו record
        ↓
Bronze יכול לקבל occurrence נוסף
        ↓
Curated deduplicates by event_id
```

זהו at-least-once behavior מכוון.

הפרויקט אינו טוען ל־exactly-once.

---

## 20. Dead-Letter Queue

כאשר event לא עובר validation:

```text
ValidationError
        ↓
DLQ record
        ↓
orders.events.dlq.v1
```

רשומת ה־DLQ שומרת:

```text
original_payload
validation_error
source_topic
source_partition
source_offset
failed_at
```

לאחר אישור successful DLQ delivery, ה־source record יכול להיות committed.

כך event לא חוקי לא נכנס ל־Bronze הרגיל, אבל גם לא נעלם.

---

## 21. עצירת Consumers

אפשר לעצור Consumer באמצעות:

```text
Ctrl+C
```

ה־consumer סוגר את חיבור Kafka בזמן shutdown.

---

## 22. עצירת Kafka

בסיום:

```bash
docker compose down
```

ה־Kafka המקומי מיועד להיות disposable development infrastructure.

Bronze Parquet נשמר בנפרד על המחשב תחת:

```text
data/
```

---

## 23. הרצה חוזרת בהמשך

### הפעלת Python environment

```bash
source .venv/bin/activate
```

### הפעלת Kafka

```bash
bash scripts/bootstrap_kafka.sh
```

### הפעלת Consumer

```bash
python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo-2
```

### הפעלת Producer

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

ל־demo חדש אפשר להשתמש ב־consumer group חדש.

---

## 24. מחיקת Generated Data

כדי להתחיל מחדש ללא Bronze קיים:

```bash
rm -rf data
```

בהרצת consumer הבאה התיקיות ייווצרו מחדש.

הפקודה מוחקת את הנתונים המקומיים של הפרויקט, ולכן אין להריץ אותה אם רוצים לשמור אותם.

---

## 25. תקלה נפוצה — Python 3.14 לא נמצא

אם:

```bash
bash scripts/setup_python.sh
```

מחזיר ש־Python 3.14 לא נמצא, בדוק:

```bash
python3.14 --version
```

או העבר נתיב ידנית:

```bash
PYTHON_BIN=/path/to/python3.14 \
  bash scripts/setup_python.sh
```

---

## 26. תקלה נפוצה — Docker לא פועל

בדוק:

```bash
docker info
```

אם הפקודה נכשלת, הפעל Docker Desktop ונסה שוב.

---

## 27. תקלה נפוצה — Port 9092 תפוס

Kafka המקומי משתמש ב:

```text
localhost:9092
```

אם שירות אחר כבר משתמש בפורט, Docker לא יוכל להפעיל את ה־broker.

יש לעצור את השירות המתנגש או סביבת Kafka מקומית אחרת.

---

## 28. תקלה נפוצה — Consumer לא מקבל Events

ודא שסדר ההפעלה היה:

```text
1. Kafka
2. Consumer
3. Producer
```

עבור consumer group חדש, ההגדרה היא:

```text
auto.offset.reset = latest
```

לכן events שנוצרו לפני שה־consumer התחיל לא בהכרח ייקראו על ידי אותו group חדש.

---

## 29. תקלה נפוצה — Dashboard לא מוצא Bronze

ה־dashboard מצפה למצוא:

```text
data/bronze/order_events
```

אם התיקייה אינה קיימת:

1. הפעל Kafka.
2. הפעל Consumer.
3. הפעל Producer.
4. המתן ל־micro-batch flush.
5. הפעל מחדש את Streamlit.

---

## 30. תקלה נפוצה — Topic קיים עם Partition Count לא נכון

ה־bootstrap script משתמש ב:

```text
--create --if-not-exists
```

ולכן הוא לא משנה אוטומטית topic שכבר קיים.

יש לבדוק את תיאור ה־topics שה־script מדפיס.

בסביבת demo מקומית ו־disposable, בדרך כלל פשוט יותר לאתחל את סביבת Kafka מאשר להפוך את ה־script למערכת production configuration management.

---

## 31. הרצה מינימלית ממחשב נקי

### Terminal 1

```bash
git clone https://github.com/Harelazo/real-time-event-driven-data-platform.git
cd real-time-event-driven-data-platform

bash scripts/setup_python.sh
source .venv/bin/activate

bash scripts/bootstrap_kafka.sh

python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo
```

### Terminal 2

```bash
cd real-time-event-driven-data-platform
source .venv/bin/activate

python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

לאחר שהנתונים נשמרו:

```bash
python -m quality.app
```

ולבסוף:

```bash
streamlit run src/dashboard/app.py
```

זה מספיק כדי להריץ את ה־main end-to-end flow של הפרויקט.

---

## 32. מסמכים נוספים

לסקירת הפרויקט:

```text
README.md
```

להסבר טכני עמוק:

```text
docs/PROJECT_WALKTHROUGH.md
```

ל־demo מסודר:

```text
docs/DEMO_GUIDE.md
```

בקצרה:

```text
Setup Guide
= איך מריצים

Project Walkthrough
= איך ולמה המערכת עובדת

Demo Guide
= מה כדאי להראות
```
