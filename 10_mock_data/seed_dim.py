#!/usr/bin/env python3
"""灌 rednote.dim_note 维表（供批量链路 JDBC 读取 + DW join）。"""
import os, random, subprocess, sys
try:
    import pymysql
except ImportError:
    sys.exit("缺少 pymysql，请先: pip install -r requirements.txt")

NOTE_COUNT = 5000                     # 与 generate_load.py 的 NOTE_COUNT 一致
AUTHOR_COUNT = 800
CATEGORIES = ["美妆","穿搭","美食","旅行","数码","健身","家居","母婴","读书","摄影"]


def get_secret(name: str) -> str:
    env = os.environ.get(name)
    if env:
        return env
    return subprocess.check_output(
        ["gcloud","secrets","versions","access","latest","--secret",name,
         "--project",os.environ.get("PROJECT_ID","binggang-lab")]).decode().strip()


def main():
    host = os.environ.get("MYSQL_HOST", "10.13.160.3")
    port = int(os.environ.get("MYSQL_PORT", "3306"))
    db   = os.environ.get("MYSQL_DB", "rednote")
    user = get_secret(os.environ.get("DB_USER_SECRET", "DB_USER"))
    pwd  = get_secret(os.environ.get("DB_PASSWORD_SECRET", "DB_PASSWORD"))

    conn = pymysql.connect(host=host, port=port, user=user, password=pwd,
                           database=db, autocommit=True)
    cur = conn.cursor()
    sql = ("INSERT INTO dim_note (note_id,author_id,category,title,tags,is_active) "
           "VALUES (%s,%s,%s,%s,%s,%s) "
           "ON DUPLICATE KEY UPDATE category=VALUES(category)")
    batch = []
    for nid in range(1, NOTE_COUNT + 1):
        cat = random.choice(CATEGORIES)
        batch.append((nid, random.randint(1, AUTHOR_COUNT), cat,
                      f"{cat}好物第{nid}期", f"{cat},种草,推荐",
                      1 if random.random() > 0.05 else 0))
        if len(batch) >= 1000:
            cur.executemany(sql, batch); batch = []
    if batch:
        cur.executemany(sql, batch)
    cur.execute("SELECT COUNT(*) FROM dim_note")
    print(f">>> dim_note 已就绪，共 {cur.fetchone()[0]} 行")
    conn.close()


if __name__ == "__main__":
    main()
