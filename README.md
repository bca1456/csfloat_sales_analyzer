# CSFloat Sales Analyzer

Read-only анализ покупок и продаж CS2 на **Steam Market** и **CSFloat** с помесячными отчётами в TXT/JSON и отправкой в Telegram.

Скрипт ничего не покупает, не продаёт и не принимает трейды — только читает историю.

## Возможности

- Загрузка истории Steam Market через `QueryMyHistory` с учётом rate limit.
- Загрузка истории сделок CSFloat через `/me/trades`.
- Сопоставление покупок и продаж по `asset_id`, а при его отсутствии — по имени предмета (FIFO).
- Разбивка по направлениям:
  - `CSFloat -> Steam`
  - `Steam -> CSFloat`
  - `CSFloat -> CSFloat`
  - `Unknown -> CSFloat` (продажа без найденной закупки)
- Помесячные отчёты с прибылью и ROI по каждому направлению и общий ROI.
- Локальные отчёты `reports/YYYY-MM.txt` и `reports/YYYY-MM.json`.
- Отправка отчётов в Telegram в компактном HTML-формате.
- Кэш операций по аккаунту (`cache/<steam_id64>.json`), чтобы не грузить историю заново.
- Обработка `429` от Steam: задержки с джиттером, пауза-кулдаун, fallback на legacy-эндпоинт.

## Требования

- Python 3.10+
- Зависимости из `requirements.txt`:

```bash
python -m pip install -r requirements.txt
```

`brotli` обязателен: без него `aiohttp` отправляет `Accept-Encoding: gzip, deflate`, и Steam WAF часто отвечает `429`.

## Настройка

Скопируй пример конфигурации:

```bash
copy config.example.json config.json      # Windows
# cp config.example.json config.json      # Linux/macOS
```

Заполни `config.json`:

| Параметр | Описание |
|---|---|
| `months` | Сколько последних месяцев строить (1–120). |
| `steam_id64` | SteamID64 аккаунта. |
| `steam_login` | Логин Steam. |
| `steam_password` | Пароль Steam. |
| `shared_secret` | Секрет Steam Guard (необязательно). Если заполнен, коды генерируются автоматически; иначе скрипт попросит ввести код. |
| `csfloat_api_key` | API-ключ CSFloat. |
| `output_dir` | Папка локальных отчётов (по умолчанию `reports`). |
| `cookie_file` | Файл cookies Steam (по умолчанию `cookies.json`). |
| `cache_dir` | Папка кэша (по умолчанию `cache`). |
| `proxy_file` | Оставлен для совместимости; для Steam сейчас **не используется**. |
| `purchase_lookback_days` | Насколько глубоко назад искать закупки (0–3650 дней). |
| `cache_overlap_days` | Перекрытие при инкрементальной загрузке CSFloat (0–365 дней). |
| `csfloat_seller_fee_percent` | Комиссия CSFloat при продаже, % (обычно `2.0`). |
| `request_delay_seconds` | Базовая пауза между запросами к CSFloat. |
| `send_telegram` | Отправлять ли отчёты в Telegram. |
| `telegram_bot_token` | Токен Telegram-бота. |
| `telegram_chat_id` | ID чата/канала для отчётов. |

`telegram_bot_token` и `telegram_chat_id` должны быть заполнены оба, если `send_telegram = true`.

## Запуск

```bash
python csfloat_sales_analyzer.py
# или на Windows:
py csfloat_sales_analyzer.py
```

Путь к конфигу можно указать явно:

```bash
python csfloat_sales_analyzer.py --config path/to/config.json
```

## Результат

Для каждого месяца создаются:

- `reports/YYYY-MM.txt` — полный текстовый отчёт;
- `reports/YYYY-MM.json` — та же информация в JSON.

В Telegram уходит компактный отчёт вида:

```text
📊 Monthly report
📅 01.12.2026 00:00 — 14.12.2026 10:06

💰 CSFloat -> Steam
Bought: 20.73 USD
Sold: 28.05 USD
Profit: +7.32 USD
Percent: +35.3%
Transactions : 65

💸 Steam -> CSFloat
Bought: 1.89 USD
Sold: 1.60 USD
Profit: -0.29 USD
Percent: -15.5%
Transactions : 1

💰 CSFloat -> CSFloat
Bought: n/a
Sold: 0.00 USD
Percent: n/a
Transactions : 0

📈 Overall ROI
Bought: ...
Matched sold: ...
Profit: ...
ROI: ...
Matched transactions : ...
```

## Как считается прибыль

- `cost` — стоимость сопоставленной закупки (в валюте отчёта).
- `matched_sales_net` — net-сумма сопоставленных продаж.
- `Profit = matched_sales_net - cost`
- `Percent / ROI = matched_sales_net / cost - 1`

Стоимость закупки относится к месяцу **продажи**, а не покупки.

Сопоставление:

1. По `asset_id` (Steam-покупка → CSFloat-продажа, CSFloat-покупка → CSFloat-продажа).
2. Если `asset_id` не совпал — по имени предмета в порядке FIFO, отдельно для Steam- и CSFloat-покупок.

`CSFloat -> Steam`: продажа на Steam сопоставляется с CSFloat-покупкой по имени.
`Steam -> CSFloat`: CSFloat-продажа сопоставляется со Steam-покупкой по `asset_id` или имени.
`CSFloat -> CSFloat`: CSFloat-продажа сопоставляется с CSFloat-покупкой по `asset_id` или имени.

## Даты и месяцы

Отчёт группирует продажи по дате продажи (`sold_at` / `accepted_at` / `created_at`), как в `CSFloat-Auto-Trade`.

Страница CSFloat «Transactions» может показывать дату `trade_verified` — это дата зачисления/подтверждения. Предмет мог быть продан в ноябре, а `trade_verified` получить в декабре; в отчёте он будет в ноябре.

## Rate limit Steam (429)

Если Steam отвечает `429`:

- Скрипт делает паузы между запросами (3–4.5 сек) и сохраняет кулдаун в
  `cache/<steam_id64>.steam_rate_limit.json` (по умолчанию 15 минут).
- Пока кулдаун активен, новые запросы к Steam не выполняются.
- При `429` на `/market/actions` автоматически пробуется legacy-эндпоинт
  `/market/myhistory?norender=1`.
- Для обхода WAF отправляются браузерные заголовки (`Accept`, `Accept-Language`,
  `X-Requested-With`, `Sec-Fetch-*`).

Если `429` повторяется долго — подожди (иногда несколько часов/суток) и не запускай скрипт повторно каждые несколько минут, иначе блок продлевается.

## Тесты

```bash
python -m unittest test_csfloat_sales_analyzer -v
```

## Структура проекта

```text
csfloat_sales_analyzer.py        # основной скрипт
test_csfloat_sales_analyzer.py   # тесты
config.example.json              # пример конфигурации
requirements.txt                 # зависимости
proxies.example.txt              # пример формата прокси (сейчас не используется)
reports/                         # локальные отчёты (в .gitignore)
cache/                           # кэш операций и кулдауны (в .gitignore)
```

## Безопасность

В `.gitignore` уже исключены:

- `config.json`
- `cookies.json`
- `proxies.txt`
- `reports/`
- `cache/`

Не коммить эти файлы: в них API-ключи, пароли, cookies и история аккаунта.
