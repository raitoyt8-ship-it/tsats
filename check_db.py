import sqlite3, sys
sys.stdout.reconfigure(encoding='utf-8')
conn = sqlite3.connect('tsats.db')
conn.row_factory = sqlite3.Row

# Schema
cols = conn.execute('PRAGMA table_info(articles)').fetchall()
print('=== ARTICLES TABLE COLUMNS ===')
for c in cols:
    print(f'  {c[1]:25s} {c[2]:15s} default={c[4]}')

print()
# Sample articles
arts = conn.execute('SELECT * FROM articles ORDER BY year DESC, id DESC LIMIT 5').fetchall()
for a in arts:
    print(f'\n=== Article id={a["id"]} | {a["title_mn"][:50]} ===')
    for k in a.keys():
        val = a[k]
        if val and str(val).strip():
            snippet = str(val)[:70]
            print(f'  {k:22s}: {snippet}')
        else:
            print(f'  {k:22s}: [EMPTY]')

# Stats on field fill rates
print('\n=== FIELD FILL RATE (out of', conn.execute('SELECT COUNT(*) FROM articles').fetchone()[0], 'articles) ===')
fields = ['title_mn','title_en','abstract','keywords','category','author_name',
          'author_institution','volume','year','pages','doi','intro',
          'methodology','results_text','conclusion']
total = conn.execute('SELECT COUNT(*) FROM articles').fetchone()[0]
for f in fields:
    cnt = conn.execute(f"SELECT COUNT(*) FROM articles WHERE {f} IS NOT NULL AND {f} != ''").fetchone()[0]
    pct = cnt * 100 // total if total else 0
    bar = '█' * (pct // 5) + '░' * (20 - pct // 5)
    print(f'  {f:22s}: {bar} {pct:3d}% ({cnt}/{total})')

conn.close()
