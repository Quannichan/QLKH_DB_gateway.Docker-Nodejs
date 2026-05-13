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
  if (pendingQueue.length === 0) {
    console.log(C.gray + '[Queue] Không có task nào cần sync' + C.reset);
    return;
  }

  console.log(C.cyan + `[Queue] Bắt đầu sync ${pendingQueue.length} task...` + C.reset);

  while (pendingQueue.length > 0) {
    const task = pendingQueue.shift();
    const db = task.target === 'db1' ? db_1 : db_2;
    const targetName = task.target === 'db1' ? 'db_1' : 'db_2';

    if (!(task.target === 'db1' ? db1Alive : db2Alive)) {
      console.log(C.yellow + `[Queue] ${targetName} vẫn DOWN → Hoãn sync` + C.reset);
      pendingQueue.unshift(task);
      break;
    }

    try {
      console.log(C.yellow + `[Sync] Đang chạy → ${targetName}:` + C.reset, task.sql.substring(0, 100));
      
      await db.query(task.sql);
      
      console.log(C.green + `[Sync] ✅ Thành công → ${targetName}` + C.reset);
    } catch (err) {
      console.error(C.red + `[Sync] ❌ Thất bại → ${targetName}:` + C.reset, err.message);
      
      // Nếu vẫn bị terminate thì đẩy lại queue
      if (err.code === '57P01' || err.code === 'ECONNRESET') {
        pendingQueue.unshift(task);
        if (task.target === 'db1') db1Alive = false;
        else db2Alive = false;
      }
      break; // Dừng lại nếu sync lỗi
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

    const tasks = [];

    if (db1Alive) tasks.push({ db: db_1, target: 'db1' });
    if (db2Alive) tasks.push({ db: db_2, target: 'db2' });

    let completed = 0;

    tasks.forEach(({ db, target }) => {
      const targetName = target === 'db1' ? 'db_1' : 'db_2';

      db.query(queryStr, (err, res) => {
        completed++;

        if (err) {
          console.error(C.red + `❌ ${targetName} Write Failed` + C.reset, err.message);

          if (err.code === '57P01') {
            if (target === 'db1') db1Alive = false;
            else db2Alive = false;
          }

          // Queue để sync sau
          pendingQueue.push({ sql: queryStr, target });
          console.log(C.yellow + `[Queue] Đã thêm task sync cho ${targetName}` + C.reset);
        } else {
          console.log(C.green + `✅ ${targetName} Write OK` + C.reset);
        }

        // Gọi callback khi tất cả write hoàn thành
        if (completed === tasks.length && callback) {
          callback(null, res);   // tạm thời trả về kết quả của write cuối cùng
        }
      });
    });
  },
};

module.exports = sql;