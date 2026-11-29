# Monkey Island VPN

Monkey Island VPN - это коммерческий VPN.

## Workspace Layout

These paths describe my local workspace.
When a task may affect another service, inspect the relevant service code before changing anything.

- Telegram Bot: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-vpn-bot`
- Website: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-website`
- User Notify: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-user-notify`
- RWMS: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-rwms`
- YM-STAT: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-ym-stat`
- RW Cleaner: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-rw-cleaner`
- Payment: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-payment`
- Email Service: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-email`
- Custom Config: `/Users/apugachev/Work/projects/monkeyislandvpn/monkey-island-custom-config`

## Cross-Service Awareness

This is not a single-service project.

Before changing code, check whether the change affects:

- database schema
- protobuf/gRPC contracts
- payment flow
- subscription lifecycle
- Remnawave synchronization
- Telegram bot UX
- website cabinet behavior
- notification logic

If another service depends on the changed behavior, inspect that service too and either update it or explicitly explain why no update is needed.

# Главная точка входа пользователя это телеграм бот.

## Алгоритм работы телеграм бота следующий:
1. Пользователь заходит в бот и нажимает кнопку start.
2. Если это новый пользователь, для него генерируется подписка и бесплатный пробный период на 7 дней путем создания записи в таблице users в postgres и создания одноименной подписки в remnawave панели через rwms сервис.
3. Далее бот позволяет установить подписку пользователю на устройство и дает возможность создать инвойс на оплату подписки, а также присылает уведомления о заканчивающемся времени подписки, успешные оплаты и прочее.

Также есть вебсайт, который служит для этих же целей.

При изменении кода обязательно всегда поправляй локальный README.md того проекта, который исправляешь.
Если исправляешь структуру таблиц базы данных, самостоятельно миграцию для alembic не создавай, для этого есть отдельный скрипт.

# Архитектурные правила

## Общие правила (самое важное)
- Изменения в одном из микросервисов часто влекут за собой потребности в изменении других микросервисов, поэтому самое главное и важное правило, после любых изменений в любом из перечисленных микросервисов проекта Monkey Island (tg bot, user-notify, payment, website, rwms, ym-stat, rw-cleaner, payment, email, custom-config) в обязательном порядке надо проверить корректность работы всех остальных микросервисом. Будут ли новые правки работать согласованно со всеми остальными микросервисами, если же нет, то надо вносить правки и в соседние микросервисы для обеспечения работоспособности всего проекта в целом.
- Критически важно всегда проверять, что правки не приводят к случайному удалению данных из таблицы users (со всеми связанными с ней таблицами) и панели remnawave. Панель remnawave, которая хранит подписки пользоватейлей и управляется через RWMS сервис хранит самую важную и критически значимую часть бизнеса, недопустимо случано удалить оттуда какую-то подписку, если непредусмотрено иное (сервис rw-cleaner).
- Всегда пиши тесты, покрывающие новую часть кода и если не хватает тестов на старую часть кода, обязательно дописывай их.

После изменений оцени, какие микросервисы могут быть затронуты.

Если изменяются:

- protobuf
- grpc API
- модели БД
- контракты сообщений
- бизнес-логика подписок

обязательно перечисли потенциально затронутые сервисы.

## База данных (common)
- Всегда используй SQLAlchemy ORM.
- Не используй raw SQL до тех пор пока явно не потребуется их наличие.
- Все изменения схемы базы данных должны происходить строго через Alembic migrations.
- Никогда не модифицируй production таблицы без миграции.
- Не модифицируй таблицы без понимания имеющейся бизнес логики.
- АГЕНТУ (Claude) КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО лезть в БД напрямую — в ЛЮБУЮ:
  production, staging и локальную дев-БД. Никаких ручных ALTER TABLE /
  CREATE INDEX / DROP / INSERT / UPDATE / DELETE мимо alembic-миграций —
  ни для «быстрой проверки», ни для тестовых данных. Локальная дев-БД —
  эталон для `alembic revision --autogenerate`: ручная правка её схемы
  прячет дифф, и autogenerate генерирует ПУСТУЮ миграцию (инцидент
  2026-09-01: пустая миграция уехала на прод, вкладка админки лежала).
  Миграции генерирует и применяет ТОЛЬКО пользователь своим скриптом.
  Агенту разрешено только читать (SELECT) для диагностики. Нужна новая
  схема или тестовые данные для проверки — попроси пользователя.

Запрещено:

- удалять записи
- изменять семантику полей
- менять ограничения

без понимания существующей бизнес-логики.

## Project Facts
- Database: PostgreSQL
- ORM: SQLAlchemy 2.x
- Bot: aiogram 3.x
- VPN Panel: Remnawave
- VPN Protocols:
  - VLESS Reality
  - XHTTP Reality
  - Hysteria2

## Telegram Bot
- При каждом изменении поправляй README.md файл.
- При изменении сервисных админских команд держи команду /help согласованной с реализацией.

## Вебсайт
- VPN домены это домены где показывается посадочные страницы с прямой подачей как VPN продукт
- VPS (или neutral domains) это домены, где никакогоу поминания VPN нет, позиционируются они как VPS виртуальные серверы, завуалированно дающее понять пользователю, что на самом деле продается VPN, эт осделано для возможности рекламироваться, т.к. напрямую рекламировать VPN в РФ нельзя
- Cabinet domains это домены, где на главной странице показывается форма авторизации в личный кабинет
- Личный кабинет позволяет управлять пользовательской подпиской, продлевать ее оплачивая, устанавливать локально на свое устройство.
- Все домены обязательно должны хорошо отображаться на мобильных устройствах, вся верстка, т.к. мобильные устройства это основные устройства, с которых лиды приходят на сайт
- Сайт должен взаимодействовать с основной базой данных сервиса также через sqlalchemy
- На всех доменах кроме cabinet domains при переходе на страницу авторизации однократно должен показываться онбординг — один экран (как в мобильном приложении): заголовок и пять самых важных преимуществ сервиса, появляющихся по очереди, затем «Продолжить»
- Страница авторизации повторяет экран входа мобильного приложения (жёлтая шапка, кнопки Google / Яндекс / Telegram / почта)

## User-notify
- Применяй правила из пункта "Общие правила (самое важное)"

## RWMS
- Применяй правила из пункта "Общие правила (самое важное)"

## YM-STAT
- Применяй правила из пункта "Общие правила (самое важное)"

## RW-CLEANER
- Применяй правила из пункта "Общие правила (самое важное)"

## PAYMENT
- Применяй правила из пункта "Общие правила (самое важное)"

## Email сервис
- Применяй правила из пункта "Общие правила (самое важное)"

## Custom-config
- Применяй правила из пункта "Общие правила (самое важное)"

## Понятность интерфейса, текстов и настроек (правило владельца, 22.11.2026)

Всё, что делает агент для людей, — админка, кабинет, бот, приложение, тексты алертов —
должно быть понятно без автора и без чтения кода. Админ не должен спрашивать «что это
и как это устроено». Если такой вопрос всё же возникает, ответ на него должен быть в
самой админке, рядом с элементом.

Как нельзя (случай 22.11.2026): автозамену детектора ТСПУ v2 включили переменной
окружения, а работала она только при выключенном флажке «Автозамена IP» детектора v1.
Флажок молча стал значить «отдать замены v1 и отнять у v2». Агент сам признал: «через
полгода никто не вспомнит, что флажок на деле значит…» — такого быть не должно.
Правильно — одна явная настройка «Кто меняет адреса при бане ТСПУ: v2 / v1 / никто».

Правила:
- Одна настройка — один смысл. Элемент не должен неявно менять поведение другого
  механизма, а поведение — зависеть от сочетания флажков, переменных окружения и
  скрытых условий. Взаимоисключающее — один выбор с вариантами, а не несколько
  независимых флажков.
- Название говорит, что произойдёт, словами админа, а не именем ключа или модуля.
  Технический ключ показывается мелко — для поиска.
- Наследование и значения по умолчанию видны: если значение берётся из другого места
  («как у сайта», «если у тарифа не выбрано — из вкладки „Сайт“»), рядом написано,
  откуда оно и что сейчас действует на самом деле.
- Ограничения объяснены там же: почему можно выбрать только одно, почему вариант
  недоступен и где это меняется.
- Если поведение различается по каналам (сайт, приложение с сайта, приложение из
  Google Play, бот, тариф), из интерфейса видно, где настраивается каждый канал.
- Переменные окружения — только для секретов и инфраструктуры. Поведение, которое
  админ может захотеть поменять, настраивается в админке.
- Длинные списки настроек — с поиском и группами; текст читаемый (контраст не ниже
  7:1, без бледно-серого).
- Сводки и статусы — не абзацы, а короткие строки «что — состояние» (23.11.2026:
  «сплошной текст просто тупо не читаемый»). Если строка говорит «выключено» или «не
  работает», в ней же кнопка «Включить ↓ / Исправить ↓», которая ведёт к самой
  настройке («пишет, что выключен приём платежей в Google Play, а как включить? Где
  эта настройка?»). Пояснения и технические причины — свёрнуты в «Подробнее».
- Тексты алертов и сообщений: понятно, что случилось, что уже сделано автоматически и
  что нужно от человека.
- Сообщения (алерты в Telegram, бот, уведомления) — простые, понятные, информативные и
  по возможности структурированные (правило владельца 27.11.2026). Заголовок, сразу под
  ним объект с флагом страны («🇩🇪 Германия #3 - akenai»), как в сообщениях детектора.
  Перечисления — не строкой через «;» или в скобках, а надписью с двоеточием и пунктами
  под ней («├ …», «└ …»), как в сообщениях ip-guard: «Где обрыв:», «Добавлен: / Убран:»,
  числа подсчёта — каждое своей строкой. Абзацы разделены пустой строкой.
- Перед сдачей задачи агент смотрит на интерфейс глазами нового админа: поймёт ли он
  без автора, что это, на что влияет и как вернуть как было. Если нет — переделать или
  добавить рядом подсказку «Как это работает».

## Сначала — нужно ли это вообще (правило владельца, 29.11.2026)

Прежде чем писать код под проблему или фичу, десять раз подумать, нужно ли это делать.
Чем меньше кода и чем он проще, тем лучше: каждая лишняя фича усложняет проект и его
понимание, даже если в момент написания казалась полезной.

Как нельзя: алерты по подсетям за последний час — целый механизм с настройками в
админке, практического смысла не было; какое-то время в проекте жили две реализации
алертинга, потом первую удалили. Как правильно (29.11.2026): перед правкой клиентского
конфига (почтовые порты напрямую) посчитали по логам, кого задевает серверное правило, —
почти никого; конфиг не меняли.

Правила:
- Сначала посчитать на реальных данных, есть ли проблема и у скольких людей. Нет
  проблемы — нет кода.
- Искать решение без кода или с минимумом кода: существующая настройка, уже готовый
  механизм, одна строка конфига, ручной шаг, «ничего не делать».
- Если код всё же нужен — самый простой вариант, который решает именно эту проблему.
  Без «на будущее», без настроек, которые никто не будет менять.
- Не заводить вторую реализацию рядом с существующей: переделать старую или удалить её.
  Код без практического смысла — удалять.
- В плане перед реализацией (см. «Before Implementing Any Change») прямо написать:
  почему без этого нельзя и почему проще не получится.

## Готово = тесты и линтер пройдены (правило владельца, 29.11.2026)

Задача не считается выполненной, пока не написаны и не пройдены автотесты и линтер.
До этого не писать «готово» и не выкатывать.

- Тесты: новая и изменённая логика покрыта автотестами; прогнан полный набор тестов
  затронутых репозиториев (у сайта — ещё и `node --test engine/tests_js/`), всё зелёное.
  Тесты, которые падают и в main без правки, перечислить в отчёте с командой проверки —
  пройденными их не называть.
- Линтер: в изменённых файлах нет новых замечаний. Python — `ruff check` (пока в
  репозитории нет своего конфига — с настройками по умолчанию), shell — `shellcheck`,
  Flutter — `flutter analyze`. Если для языка линтера нет — прямо сказать об этом в отчёте.
- В отчёте — какие команды запущены и с каким результатом (сколько тестов, что упало,
  замечания линтера). «Не запускал» — значит задача не выполнена.

## Перед каждым рефактором

Ты обязан:

1. Прочитать существующие реализации.
2. Объяснить почему это изменение необходимо.
3. Поддерживать обратную совместимость.
4. Избегать масштабных переработок текста, если это не было явно запрошено.

## Business Context

ВАЖНО:

- Пользователи платят реальные деньги.
- Поломка подписок считается критическим инцидентом.
- Поломка рекуррентных платежей считается критическим инцидентом.
- При сомнениях выбирать наиболее безопасное решение.

## Источники истины

Источниками истины являются подписки в Remnawave панели и база данных sqlalchemy.

## gRPC Compatibility

Backward compatibility is mandatory.

Never:

- remove fields from protobuf messages
- change field numbers
- rename protobuf fields

without explicit migration plan.

## Logging

Log:

- payments
- subscription creation
- subscription renewal
- referral bonuses
- Remnawave API calls
- grpc failures

Never log:

- passwords
- access tokens
- private keys
- payment secrets

## Before Implementing Any Change

You must first:

1. Explain current implementation.
2. Explain proposed implementation.
3. Explain risks.
4. List affected services.
5. Only then write code.

## When modifying a project:

update README.md if:

- new environment variables appear
- new API endpoints appear
- startup procedure changes
- database migrations are required
- architecture changes

## Production First

This is a production system.

Prefer:

- stability
- compatibility
- predictability

over:

- code elegance
- architectural purity
- large refactoring

## Remnawave Safety Rules

Remnawave stores active VPN subscriptions and is one of the most critical parts of the business.

By default, never:

- delete subscriptions
- recreate subscriptions
- regenerate user UUIDs
- regenerate subscription URLs

unless the task explicitly requires it.

Existing active client configurations must remain functional.

### Allowed exception: RW Cleaner

The `monkey-island-rw-cleaner` service is allowed to delete expired Remnawave subscriptions only when all of the following conditions are true:

1. The subscription is expired.
2. The expiration date is older than the configured retention period.
3. The user has no active paid subscription.
4. The deletion candidate was selected by the cleaner logic, not manually guessed.
5. The operation is logged.
6. The operation is safe to retry.
7. A dry-run mode exists or is preserved.
8. The service never deletes active, trial-active, paid-active, or recently expired subscriptions.

When modifying `monkey-island-rw-cleaner`, always preserve safety checks that prevent accidental deletion of active subscriptions.

## RW Cleaner Rules

RW Cleaner is the only service that may delete expired subscriptions from Remnawave.

It must be conservative.

Required safety features:

- configurable retention period
- dry-run mode
- structured logs for every deletion candidate
- structured logs for every actual deletion
- idempotent behavior
- no deletion of active users
- no deletion of recently expired users
- no deletion when database state is ambiguous
- no deletion when Remnawave state is ambiguous

If there is any mismatch between PostgreSQL and Remnawave, do not delete automatically.
Log the mismatch and skip the subscription.

## Правило: миграции БД и связывание подписок (merge)

В боте есть функционал связывания (merge) подписок: «проигравший» аккаунт удаляется из users,
а его дочерние строки перепривязываются/удаляются согласно явному реестру merge-семантик
(см. handlers/menu.py: rebind_user_foreign_key / remove_notification_info и реестр рядом с ними).

ЛЮБАЯ миграция БД обязана проводиться с учётом этого функционала:

- Добавляешь таблицу с FK на users.id — В ТОМ ЖЕ изменении добавь её в реестр merge-семантик
  (rebind / rebind с разрешением конфликта / delete / refuse) и обнови merge-логику.
- Структурный тест в vpn-bot сверяет все FK на users.id с реестром: таблица без решения = красный CI.
  Не выключай и не ослабляй этот тест — чини причину.
- Меняешь ограничения/уникальные индексы дочерних таблиц — проверь, что merge-перепривязка
  не начнёт падать по конфликтам, и покрой это тестом в tests/test_account_merge.py.
- Это правило действует для обоих брендов (island и village).

## Коммиты без подписи ИИ

Коммиты и pull request'ы оформляй без указания, что их сделал ИИ (Claude, Codex или другой агент): никаких строк `Co-Authored-By: Claude …` / `Co-Authored-By: Codex …`, «Generated with Claude Code» и подобных подписей — ни в сообщении коммита, ни в описании PR, ни в авторе коммита.
