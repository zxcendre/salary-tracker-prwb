'use strict';

// Точка входа для Vercel: все запросы /api/* обрабатывает тот же код, что и локальный сервер
const { handler } = require('../server.js');

module.exports = handler;
