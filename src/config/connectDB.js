require('dotenv').config();
const { Pool } = require('pg');

const C = {
  reset: '\x1b[0m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  red: '\x1b[31m',
  cyan: '\x1b[36m',
  gray: '\x1b[90m',
};

// Config Pool
const poolConfig = {
  max: 10,
  min: 2,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 8000,
  statement_timeout: 15000,
  query_timeout: 12000,
  keepAlive: true,
  keepAliveInitialDelayMillis: 10000,
  ssl: { rejectUnauthorized: false }
};

const db_1 = new Pool({ ...poolConfig, host: process.env.DB_H, user: process.env.DB_U, password: process.env.DB_P, database: process.env.DB_N, port: parseInt(process.env.DB_PORT) || 5432 });
const db_2 = new Pool({ ...poolConfig, host: process.env.DB_H_REP, user: process.env.DB_U_REP, password: process.env.DB_P_REP, database: process.env.DB_N_REP, port: parseInt(process.env.DB_PORT_REP) || 5432 });

db_1.on('error', (err) => {
    console.error(C.red + '🚨 db_1 Pool Error:' + C.reset, err.message);
    db1Alive = false;
});

db_2.on('error', (err) => {
    console.error(C.red + '🚨 db_2 Pool Error:' + C.reset, err.message);
    db2Alive = false;
});

let db1Alive = true;
let db2Alive = true;
let readIndex = 0;
const pendingQueue = [];

// Health Check
async function checkHealth() {
  try {
    await db_1.query('SELECT 1');
    if (!db1Alive) {
      console.log(C.green + '✅ db_1 UP trở lại → Syncing queue...' + C.reset);
      db1Alive = true;
      flushQueue();
    }
  } catch (e) {
    if (db1Alive) {
      console.error(C.red + '🚨 db_1 DOWN' + C.reset);
      db1Alive = false;
    }
  }

  try {
    await db_2.query('SELECT 1');
    if (!db2Alive) {
      console.log(C.green + '✅ db_2 UP trở lại → Syncing queue...' + C.reset);
      db2Alive = true;
      flushQueue();
    }
  } catch (e) {
    if (db2Alive) {
      console.error(C.red + '🚨 db_2 DOWN' + C.reset);
      db2Alive = false;
    }
  }
}
setInterval(checkHealth, 20000);

// Flush pending writes
async function flushQueue() {
  while (pendingQueue.length > 0) {
    const task = pendingQueue.shift();
    const db = task.target === 'db1' ? db_1 : db_2;
    const alive = task.target === 'db1' ? db1Alive : db2Alive;

    if (!alive) {
      pendingQueue.unshift(task);
      break;
    }

    try {
      await db.query(task.sql);
      console.log(C.green + `[Sync] OK → ${task.target}` + C.reset);
    } catch (err) {
      console.error(C.red + `[Sync] Failed → ${task.target}` + C.reset);
      pendingQueue.unshift(task);
      break;
    }
  }
}

// ========== EXPORT ==========
const sql = {
  // === READ (Round Robin) ===
  query: (queryStr, callback) => {
    if (!db1Alive && !db2Alive) {
      return callback(new Error('Both databases are down'), null);
    }

    let db, label;

    if (db1Alive && db2Alive) {
      readIndex = (readIndex + 1) % 2;
      db = readIndex === 0 ? db_1 : db_2;
      label = readIndex === 0 ? 'db_1' : 'db_2';
    } else if (db1Alive) {
      db = db_1;
      label = 'db_1 (only)';
    } else {
      db = db_2;
      label = 'db_2 (only)';
    }

    console.log(C.cyan + `[READ] ${label}` + C.reset, queryStr.substring(0, 70));
    db.query(queryStr, callback);
  },

  // === WRITE (Mutate) - Ghi cả 2 DB ===
  mutate: (queryStr, callback) => {
    if (!db1Alive && !db2Alive) {
      return callback(new Error('Both databases are down'), null);
    }

    let successCount = 0;
    let errorCount = 0;

    const tryWrite = (db, target) => {
      db.query(queryStr, (err, res) => {
        if (err) {
          errorCount++;
          console.error(C.red + `❌ ${target} Write Failed` + C.reset);

          if (err.code === '57P01') {
            if (target === 'db1') db1Alive = false;
            else db2Alive = false;
          }

          // Queue để sync sau
          pendingQueue.push({ sql: queryStr, target: target === 'db1' ? 'db1' : 'db2' });
        } else {
          successCount++;
          console.log(C.green + `✅ ${target} Write OK` + C.reset);
        }

        // Gọi callback khi cả 2 đã xong hoặc không thể tiếp tục
        if (callback && (successCount + errorCount >= (db1Alive && db2Alive ? 2 : 1))) {
          callback(errorCount > 0 ? new Error('Some writes failed') : null, res);
        }
      });
    };

    // Thực hiện write
    if (db1Alive) tryWrite(db_1, 'db1');
    if (db2Alive) tryWrite(db_2, 'db2');
  }
};

module.exports = sql;