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

let db1Alive = true;
let db2Alive = true;
let readIndex = 0;
const pendingQueue = [];

db_1.on('error', (err) => {
  console.error(C.red + '🚨 db_1 Pool Error:' + C.reset, err.message);
  db1Alive = false;
});

db_2.on('error', (err) => {
  console.error(C.red + '🚨 db_2 Pool Error:' + C.reset, err.message);
  db2Alive = false;
});

// ========== HEALTH CHECK ==========
async function checkHealth() {
  // Check db_1
  try {
    await db_1.query('SELECT 1');
    if (!db1Alive) {
      console.log(C.green + '✅ db_1 UP trở lại' + C.reset);
      db1Alive = true;
      // Flush sau khi set alive = true
      setTimeout(flushQueue, 100);
    }
  } catch (e) {
    if (db1Alive) {
      console.error(C.red + '🚨 db_1 DOWN' + C.reset);
      db1Alive = false;
    }
  }

  // Check db_2
  try {
    await db_2.query('SELECT 1');
    if (!db2Alive) {
      console.log(C.green + '✅ db_2 UP trở lại' + C.reset);
      db2Alive = true;
      setTimeout(flushQueue, 100);
    }
  } catch (e) {
    if (db2Alive) {
      console.error(C.red + '🚨 db_2 DOWN' + C.reset);
      db2Alive = false;
    }
  }
}
setInterval(checkHealth, 20000);

// ========== FLUSH QUEUE ==========
let isFlushing = false;

async function flushQueue() {
  // Tránh chạy song song
  if (isFlushing) return;
  isFlushing = true;

  console.log(C.cyan + `[Queue] Kiểm tra queue: ${pendingQueue.length} lệnh chờ` + C.reset);

  while (pendingQueue.length > 0) {
    const task = pendingQueue[0]; // peek trước, không shift
    const isDb1 = task.target === 'db1';
    const targetAlive = isDb1 ? db1Alive : db2Alive;
    const targetName = isDb1 ? 'db_1' : 'db_2';
    const db = isDb1 ? db_1 : db_2;

    if (!targetAlive) {
      console.log(C.yellow + `[Queue] ${targetName} vẫn DOWN, dừng flush` + C.reset);
      break;
    }

    pendingQueue.shift(); // xác nhận lấy ra sau khi check alive

    try {
      console.log(C.yellow + `[Sync] → ${targetName}:` + C.reset, task.sql.substring(0, 80));
      const result = await db.query(task.sql);
      console.log(C.green + `[Sync] ✅ OK → ${targetName} | rowCount: ${result.rowCount || 0}` + C.reset);
    } catch (err) {
      console.error(C.red + `[Sync] ❌ Thất bại → ${targetName}:` + C.reset, err.message);
      // Đưa lại vào đầu queue
      pendingQueue.unshift(task);
      if (isDb1) db1Alive = false;
      else db2Alive = false;
      break;
    }
  }

  isFlushing = false;
  console.log(C.cyan + `[Queue] Còn lại: ${pendingQueue.length} lệnh` + C.reset);
}

// ========== CHECK CONNECT ==========
async function checkConnect() {
  try {
    const c1 = await db_1.connect();
    console.log(C.green + '✅ db_1 Connected! DB:' + C.reset, process.env.DB_N);
    c1.release();
  } catch (err) {
    console.error(C.red + '❌ db_1 Failed:' + C.reset, err.message);
    db1Alive = false;
  }

  try {
    const c2 = await db_2.connect();
    console.log(C.green + '✅ db_2 Connected! DB:' + C.reset, process.env.DB_N_REP);
    c2.release();
  } catch (err) {
    console.error(C.red + '❌ db_2 Failed:' + C.reset, err.message);
    db2Alive = false;
  }
}
checkConnect();

// ========== EXPORT ==========
const sql = {
  query: (queryStr, callback) => {
    if (!db1Alive && !db2Alive) {
      console.error(C.red + '[READ] Cả 2 DB đều DOWN' + C.reset);
      return callback(new Error('Both databases are down'), null);
    }

    let db, label;
    if (db1Alive && db2Alive) {
      readIndex = (readIndex + 1) % 2;
      db = readIndex === 0 ? db_1 : db_2;
      label = readIndex === 0 ? 'db_1' : 'db_2';
    } else if (db1Alive) {
      db = db_1; label = 'db_1 (only)';
    } else {
      db = db_2; label = 'db_2 (only)';
    }

    console.log(C.cyan + `[READ] ${label}` + C.reset, queryStr.substring(0, 70));
    db.query(queryStr, callback);
  },

  mutate: (queryStr, callback) => {
    if (!db1Alive && !db2Alive) {
      console.error(C.red + '[WRITE] Cả 2 DB đều DOWN' + C.reset);
      return callback(new Error('Both databases are down'), null);
    }

    let primaryResult = null;
    let completed = 0;
    const targets = [];
    if (db1Alive) targets.push({ db: db_1, name: 'db_1', target: 'db1' });
    if (db2Alive) targets.push({ db: db_2, name: 'db_2', target: 'db2' });

    // DB down thì push vào queue ngay
    if (!db1Alive) {
      console.log(C.yellow + '[Queue] db_1 DOWN — queuing write' + C.reset);
      pendingQueue.push({ sql: queryStr, target: 'db1' });
    }
    if (!db2Alive) {
      console.log(C.yellow + '[Queue] db_2 DOWN — queuing write' + C.reset);
      pendingQueue.push({ sql: queryStr, target: 'db2' });
    }

    targets.forEach(({ db, name, target }) => {
      db.query(queryStr, (err, res) => {
        completed++;
        if (err) {
          console.error(C.red + `❌ ${name} Write Failed:` + C.reset, err.message);
          if (target === 'db1') db1Alive = false;
          else db2Alive = false;
          // Query vừa fail → push vào queue để retry
          pendingQueue.push({ sql: queryStr, target });
          console.log(C.yellow + `[Queue] Đã queue → ${name}` + C.reset);
        } else {
          primaryResult = res;
          console.log(C.green + `✅ ${name} Write OK | rowCount: ${res?.rowCount || 0}` + C.reset);
        }

        if (completed === targets.length && callback) {
          callback(null, primaryResult);
        }
      });
    });
  },
};

module.exports = sql;