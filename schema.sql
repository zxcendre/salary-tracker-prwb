-- Схема базы данных для Финансового трекера (Turso / SQLite)

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS categories (
  id TEXT PRIMARY KEY,
  type TEXT NOT NULL CHECK (type IN ('income', 'expense')),
  name TEXT NOT NULL,
  icon TEXT NOT NULL,
  color TEXT NOT NULL,
  is_default INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS transactions (
  id TEXT PRIMARY KEY,
  type TEXT NOT NULL CHECK (type IN ('income', 'expense')),
  amount REAL NOT NULL CHECK (amount > 0 AND amount <= 999999999.99),
  category_id TEXT NOT NULL,
  date TEXT NOT NULL,
  comment TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  FOREIGN KEY (category_id) REFERENCES categories(id)
);

CREATE INDEX IF NOT EXISTS idx_transactions_date ON transactions(date DESC, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_transactions_category ON transactions(category_id);

CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

-- Базовые категории расходов
INSERT OR IGNORE INTO categories (id, type, name, icon, color, is_default) VALUES
  ('exp-utilities', 'expense', 'Коммуналка', '💡', '#f59e0b', 1),
  ('exp-rent', 'expense', 'Аренда', '🏠', '#ef4444', 1),
  ('exp-groceries', 'expense', 'Продукты', '🛒', '#22c55e', 1),
  ('exp-subscriptions', 'expense', 'Подписки', '📺', '#8b5cf6', 1),
  ('exp-transport', 'expense', 'Транспорт', '🚗', '#3b82f6', 1),
  ('exp-health', 'expense', 'Здоровье', '💊', '#ec4899', 1),
  ('exp-entertainment', 'expense', 'Развлечения', '🎮', '#f97316', 1),
  ('exp-clothes', 'expense', 'Одежда', '👕', '#14b8a6', 1),
  ('exp-education', 'expense', 'Образование', '📚', '#6366f1', 1),
  ('exp-other', 'expense', 'Прочее', '📦', '#94a3b8', 1);

-- Базовые категории доходов
INSERT OR IGNORE INTO categories (id, type, name, icon, color, is_default) VALUES
  ('inc-salary', 'income', 'Зарплата', '💼', '#16a34a', 1),
  ('inc-bonus', 'income', 'Премия', '🏆', '#eab308', 1),
  ('inc-sidejob', 'income', 'Подработка', '🛠️', '#3b82f6', 1),
  ('inc-gifts', 'income', 'Подарки', '🎁', '#ec4899', 1),
  ('inc-investments', 'income', 'Инвестиции', '📈', '#8b5cf6', 1),
  ('inc-refunds', 'income', 'Возврат средств', '↩️', '#14b8a6', 1),
  ('inc-other', 'income', 'Прочее', '💰', '#94a3b8', 1);

-- Настройки по умолчанию
INSERT OR IGNORE INTO settings (key, value) VALUES
  ('version', '1'),
  ('theme', 'light'),
  ('currency', 'RUB');
