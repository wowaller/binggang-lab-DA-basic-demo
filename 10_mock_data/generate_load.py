#!/usr/bin/env python3
"""
RedNote CDC 压测发数器 —— 向 MySQL rednote.note_interactions 灌数，走真 CDC。

特性:
  * --mb-per-sec 调速（按行字节估算目标行速率），多线程批量 INSERT 逼近目标吞吐
  * 周期性 UPDATE / DELETE 制造 CDC update/delete 事件
  * 实时打印「实际吞吐 MB/s、行/s、累计行数」

必须从 VPC 内可达 MySQL 私网的主机运行。凭据从 Secret Manager 读取（或用环境变量覆盖）。

示例:
  python3 generate_load.py --mb-per-sec 5 --threads 12 --duration 120
  python3 generate_load.py --mb-per-sec 10 --threads 16 --batch-size 800 --duration 300
"""
import argparse, os, random, string, subprocess, sys, threading, time

try:
    import pymysql
except ImportError:
    sys.exit("缺少 pymysql，请先: pip install -r requirements.txt")

# ---- 与 dim_note / seed_dim.py 保持一致的取值域 ----
NOTE_COUNT   = 5000          # note_id ∈ [1, NOTE_COUNT]，须与 seed_dim.py 一致
USER_COUNT   = 200000
ACTIONS      = ["view", "like", "comment", "collect", "share", "follow"]
REGIONS      = ["beijing","shanghai","guangzhou","shenzhen","chengdu","hangzhou","wuhan","xian"]
DEVICES      = ["ios","android","ipad","web"]
ROW_BYTES    = 1024          # 单行估算字节（用于把 mb/s 换算成 行/s）

_stop = threading.Event()
_counter_lock = threading.Lock()
_rows_total = 0
_bytes_total = 0


def get_secret(name: str) -> str:
    env = os.environ.get(name)
    if env:
        return env
    return subprocess.check_output(
        ["gcloud", "secrets", "versions", "access", "latest",
         "--secret", name, "--project", os.environ.get("PROJECT_ID", "binggang-lab")]
    ).decode().strip()


def rand_payload(n: int) -> str:
    # 用可变长文本把行放大到 ~ROW_BYTES
    return "".join(random.choices(string.ascii_letters + string.digits + " 　好物分享推荐种草", k=n))


def make_row():
    payload = rand_payload(max(16, ROW_BYTES - 120))
    return (
        random.randint(1, USER_COUNT),
        random.randint(1, NOTE_COUNT),
        random.choice(ACTIONS),
        random.choice(REGIONS),
        random.choice(DEVICES),
        payload,
        random.randint(0, 100),
    )


def worker(idx, conn_args, batch_size, rows_per_sec_thread, update_ratio, delete_ratio):
    global _rows_total, _bytes_total
    conn = pymysql.connect(**conn_args, autocommit=True, local_infile=False)
    cur = conn.cursor()
    ins_sql = ("INSERT INTO note_interactions "
               "(user_id,note_id,action_type,region,device,content_payload,score) "
               "VALUES (%s,%s,%s,%s,%s,%s,%s)")
    recent_ids = []  # 本线程最近插入的自增 id，用于 update/delete
    interval = batch_size / rows_per_sec_thread if rows_per_sec_thread > 0 else 0.05

    while not _stop.is_set():
        t0 = time.time()
        rows = [make_row() for _ in range(batch_size)]
        cur.executemany(ins_sql, rows)
        first_id = cur.lastrowid  # executemany 后为首行 id
        if first_id:
            recent_ids.extend(range(first_id, first_id + batch_size))
            recent_ids = recent_ids[-5000:]

        # 制造 UPDATE 事件
        if recent_ids and random.random() < update_ratio:
            for _ in range(max(1, int(batch_size * update_ratio))):
                tid = random.choice(recent_ids)
                cur.execute("UPDATE note_interactions SET score=score+1 WHERE interaction_id=%s", (tid,))
        # 制造 DELETE 事件
        if recent_ids and random.random() < delete_ratio:
            tid = random.choice(recent_ids)
            cur.execute("DELETE FROM note_interactions WHERE interaction_id=%s", (tid,))

        with _counter_lock:
            _rows_total += batch_size
            _bytes_total += batch_size * ROW_BYTES

        dt = time.time() - t0
        if dt < interval:
            time.sleep(interval - dt)
    conn.close()


def reporter(start):
    last_rows, last_t = 0, start
    while not _stop.is_set():
        time.sleep(5)
        with _counter_lock:
            r, b = _rows_total, _bytes_total
        now = time.time()
        drows = r - last_rows
        dsecs = now - last_t
        mbps = (drows * ROW_BYTES) / 1e6 / dsecs if dsecs else 0
        print(f"[{now-start:6.1f}s] 累计 {r:>10,} 行 | 近5s {drows/dsecs:>9,.0f} 行/s "
              f"| ~{mbps:6.2f} MB/s | 累计 {b/1e9:6.3f} GB", flush=True)
        last_rows, last_t = r, now


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mb-per-sec", type=float, default=2.0, help="目标吞吐 MB/s")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--batch-size", type=int, default=500, help="每条 INSERT 的多行行数")
    ap.add_argument("--duration", type=int, default=60, help="运行秒数，0=无限")
    ap.add_argument("--update-ratio", type=float, default=0.15)
    ap.add_argument("--delete-ratio", type=float, default=0.03)
    ap.add_argument("--host", default=os.environ.get("MYSQL_HOST", "10.13.160.3"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("MYSQL_PORT", "3306")))
    ap.add_argument("--db", default=os.environ.get("MYSQL_DB", "rednote"))
    args = ap.parse_args()

    user = get_secret(os.environ.get("DB_USER_SECRET", "DB_USER"))
    pwd = get_secret(os.environ.get("DB_PASSWORD_SECRET", "DB_PASSWORD"))
    conn_args = dict(host=args.host, port=args.port, user=user, password=pwd, database=args.db)

    total_rows_per_sec = args.mb_per_sec * 1e6 / ROW_BYTES
    per_thread = total_rows_per_sec / args.threads
    print(f">>> 目标 {args.mb_per_sec} MB/s ≈ {total_rows_per_sec:,.0f} 行/s | "
          f"{args.threads} 线程 x {per_thread:,.0f} 行/s | batch={args.batch_size} | "
          f"行大小≈{ROW_BYTES}B\n>>> 连接 {args.host}:{args.port}/{args.db} as {user}", flush=True)

    start = time.time()
    threads = [threading.Thread(target=worker, args=(
        i, conn_args, args.batch_size, per_thread, args.update_ratio, args.delete_ratio),
        daemon=True) for i in range(args.threads)]
    rep = threading.Thread(target=reporter, args=(start,), daemon=True)
    for t in threads: t.start()
    rep.start()

    try:
        if args.duration > 0:
            time.sleep(args.duration)
        else:
            while True: time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        _stop.set()
        for t in threads: t.join(timeout=10)
        elapsed = time.time() - start
        print(f"\n>>> 结束：{_rows_total:,} 行 / {elapsed:.1f}s = "
              f"{_rows_total/elapsed:,.0f} 行/s, 平均 {_bytes_total/1e6/elapsed:.2f} MB/s")


if __name__ == "__main__":
    main()
