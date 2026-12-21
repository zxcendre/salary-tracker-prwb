# Финансовый трекер

Учёт доходов и расходов с регистрацией пользователей. Node.js без внешних зависимостей, база — Turso (libSQL) или локальный SQLite.

## Локальный запуск

```bash
cp .env.example .env   # при необходимости укажите TURSO_DATABASE_URL и TURSO_AUTH_TOKEN
npm start              # http://127.0.0.1:3000
```

Без переменных Turso данные хранятся в локальном файле `finance.db` (нужен Node.js ≥ 22.5).

## Деплой на Vercel

Сайт: https://salary-tracker-1930-gamma.vercel.app — каждый push в `main` публикуется автоматически.

Статика лежит в `public/`, API обслуживает функция `api/index.js`. В настройках проекта Vercel задайте переменные `TURSO_DATABASE_URL` и `TURSO_AUTH_TOKEN`: файловая система Vercel не подходит для SQLite.
