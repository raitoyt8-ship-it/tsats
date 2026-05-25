"""
Seed script: PDF файлуудаас мэдээлэл задлан мэдээллийн санд оруулна.
- Бүтэн сэтгүүлийн дугаар (Tsats_YEAR.VOL(ISSUE).pdf) → олон өгүүлэл
- Тусдаа өгүүллийн PDF → нэг өгүүлэл
Хэрэглэх: seed_pdfs/ хавтсанд PDF хийгээд python seed_articles.py
"""
import os, re, shutil, sqlite3, sys, datetime
sys.stdout.reconfigure(encoding='utf-8')

BASE          = os.path.dirname(__file__)
DB_PATH       = os.path.join(BASE, "tsats.db")
UPLOAD_FOLDER = os.path.join(BASE, "static", "uploads")
SEED_FOLDER   = os.path.join(BASE, "seed_pdfs")
COVER_IMG     = "journal_cover.png"

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(SEED_FOLDER, exist_ok=True)

try:
    import fitz
except ImportError:
    print("PyMuPDF суулгаагүй: pip install pymupdf")
    sys.exit(1)

# ── МОНГОЛ КОДЧИЛОЛ ЗАСАХ ─────────────────────────────────────────────────────
# Хуучин PDF-д Монгол тусгай үсэг буруу Unicode-оор хадгалагдсан байдаг:
# º → ő (U+04E9), ¿ → ű (U+04AF), ¯ → Ű (U+04AE), ę → Ő (U+04E8)
MN_SPECIAL = {
    0xBF: 'ү',   # ¿ → ü
    0xBA: 'ө',   # º → ő
    0xAF: 'Ү',   # ¯ → Ü (capital)
    0xAA: 'Ө',   # ę → Ő (capital)
    0xB8: 'ё',   # ¸ → ë
    0xB4: 'ь',   # ´ → ь
}

def fix_mn(text: str) -> str:
    result = []
    for ch in text:
        cp = ord(ch)
        if cp in MN_SPECIAL:
            result.append(MN_SPECIAL[cp])
        elif 0xC0 <= cp <= 0xFF:
            try:
                result.append(bytes([cp]).decode('cp1251'))
            except Exception:
                result.append(ch)
        else:
            result.append(ch)
    return ''.join(result)

def clean(t: str) -> str:
    return re.sub(r'\s+', ' ', t).strip()

# ── ФАЙЛЫН НЭРНЭЭС БОТЬ/ОН ЗАДЛАХ ────────────────────────────────────────────
def parse_filename(fname: str):
    """Tsats_2021.20(43).pdf OR Tsats_2023.24_(47).pdf → year, volume, issue"""
    m = re.search(r'(\d{4})\D{0,3}(\d{1,2})\D{0,2}\((\d+)\)', fname)
    if m:
        return int(m.group(1)), int(m.group(2)), int(m.group(3))
    return None, None, None

# ── БҮТЭН СЭТГҮҮЛ МӨРИЙН ТИП ─────────────────────────────────────────────────
def is_full_journal(pages_text: list) -> bool:
    if not pages_text:
        return False
    p1 = pages_text[0]
    return 'ISSN' in p1 and len(pages_text) > 20

# ── TOC ХУУДАСНЫ ДУГААР ───────────────────────────────────────────────────────
def find_toc_page(pages_text: list) -> int:
    for i, txt in enumerate(pages_text[:15]):
        if 'ТОВЧООН' in txt or 'АГУУЛГА' in txt:
            return i
    # Fallback: page with many colon lines
    for i, txt in enumerate(pages_text[:15]):
        if txt.count(':') >= 3:
            return i
    return 1

# ── TOC-ООС ӨГҮҮЛЭЛ ЗАДЛАХ ───────────────────────────────────────────────────
# Format 1: "Т.Мөнх-Оргил: Гарчиг" (colon separator)
AUTHOR_COLON = re.compile(
    r'^([А-ЯA-Z]\.[^\n:]{2,50}(?:\s+[А-ЯA-Z]\.[^\n:]{2,30})*)\s*:(.+)',
    re.DOTALL
)
# Format 2: "Б.Батбаяр. Гарчиг" or "Б.Батбаяр."Гарчиг" (period separator)
AUTHOR_PERIOD = re.compile(
    r'^([А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+(?:\s+[А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+)*)\.\s*["“]?(.{10,})',
    re.DOTALL
)
# Format 3: "1. Б.Батбаяр. Гарчиг" (numbered with period)
AUTHOR_NUMBERED = re.compile(
    r'^\d+[\.\t]\s*([А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+(?:\s+[А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+)*)\.\s*(.{10,})',
    re.DOTALL
)
AUTHOR_LINE = AUTHOR_COLON  # default
SKIP_LINES = {'дугаарын товчоон','агуулга','issn','редакц','editorial',
              'editor','хаяг','address','зөвлөл','board','гишүүн'}

def looks_like_category(line: str) -> bool:
    ll = line.lower()
    if len(line) < 8 or len(line) > 120:
        return False
    if ':' in line:
        return False
    if re.match(r'^\d+$', line):
        return False
    if any(sk in ll for sk in SKIP_LINES):
        return False
    return True

def _match_any_author(line: str):
    """Try all author formats and return (author, title) or None."""
    for pat in (AUTHOR_COLON, AUTHOR_NUMBERED, AUTHOR_PERIOD):
        m = pat.match(line)
        if m:
            return clean(m.group(1)), clean(m.group(2))
    return None

def parse_toc(toc_text: str, year: int, volume: int) -> list:
    articles = []
    current_cat = 'Нийтлэл'
    lines = [l.strip() for l in toc_text.splitlines() if l.strip()]

    # Merge continuation lines
    merged = []
    i = 0
    while i < len(lines):
        line = lines[i]
        hit = _match_any_author(line)
        if hit:
            j = i + 1
            while j < len(lines):
                nxt = lines[j]
                if (_match_any_author(nxt)
                        or looks_like_category(nxt)
                        or re.match(r'^\d+$', nxt)):
                    break
                line = line.rstrip() + ' ' + nxt
                j += 1
            merged.append(line)
            i = j
        else:
            merged.append(line)
            i += 1

    for line in merged:
        hit = _match_any_author(line)
        if hit:
            author, title = hit
            if title and author:
                articles.append({
                    'author_name': author,
                    'title_mn':    title,
                    'category':    current_cat,
                    'year':        year,
                    'volume':      volume,
                    'abstract':    '',
                    'keywords':    '',
                    'pages':       '',
                })
        else:
            if looks_like_category(line):
                current_cat = line

    return articles


def scan_pages_for_articles(pages_text: list, year: int, volume: int, toc_idx: int) -> list:
    """2024/2025 форматт: хуудас бүрийг сканлан 'Хураангуй' ба 'Түлхүүр үг' тэмдэглэгчээр
    өгүүлэл илрүүлнэ. Зохиогчийг ойролцоо хуудаснаас хайна."""
    articles = []
    ABS_MARK = re.compile(r'Хураангуй[\.\s]', re.IGNORECASE)
    KW_MARK  = re.compile(r'Түлхүүр үг\s*[:\-]|Key\s+words?\s*[:\-]', re.IGNORECASE)
    AUTH_PAT = re.compile(r'([А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+(?:[,\s]+[А-ЯA-Z]\.[А-Яа-яөүёA-Za-z\-]+)*)')
    TITLE_PAT = re.compile(r'[А-ЯA-ZҮ][а-яөүёa-z]{3,}')

    i = toc_idx + 1
    while i < len(pages_text):
        page = pages_text[i]
        if ABS_MARK.search(page) or KW_MARK.search(page):
            # Found article page — look for title and author in this page and ±1 page
            ctx = pages_text[max(0, i-1)] + page
            # Keywords
            kw_m = KW_MARK.search(ctx)
            kw = ''
            if kw_m:
                after = ctx[kw_m.end():kw_m.end()+300]
                kw = clean(re.split(r'\n', after)[0])

            # Abstract
            abs_m = ABS_MARK.search(page)
            abstract = ''
            if abs_m:
                abstract = clean(page[abs_m.end():abs_m.end()+600])

            # Author — look for "Б.Нэр" pattern in this page's first half
            authors = AUTH_PAT.findall(page[:600])
            author = ', '.join(dict.fromkeys(
                a for a in authors if len(a) > 3 and '.' in a
            ))[:80]

            # Title from TOC-level context — use first substantial line without author
            title_lines = [l.strip() for l in page.splitlines()
                           if l.strip() and len(l.strip()) > 15
                           and not re.match(r'^\d+$', l.strip())
                           and not ABS_MARK.search(l)
                           and not KW_MARK.search(l)]
            title = clean(title_lines[0]) if title_lines else f"Өгүүлэл ({year} №{volume})"

            pg_m = re.match(r'^(\d+)', page.strip())
            pg = pg_m.group(1) if pg_m else ''

            if abstract or kw:
                articles.append({
                    'author_name': author or 'Тодорхойгүй',
                    'title_mn':    title,
                    'category':    'Нийтлэл',
                    'year':        year,
                    'volume':      volume,
                    'abstract':    abstract,
                    'keywords':    kw,
                    'pages':       pg,
                })
        i += 1

    return articles

# ── ХУРААНГУЙ ЗАДЛАХ БҮТЭН СЭТГҮҮЛИЙН ХУУДАСНААС ────────────────────────────
def extract_abstract_for(pages_text: list, author: str, toc_idx: int) -> tuple:
    """Зохиогчийн нэрийг хайж хуудаснаас хураангуй авна."""
    # Author first part (e.g. "Т.Мөнх" from "Т.Мөнх-Оргил")
    name_key = re.split(r'[\s,]', author)[0] if author else ''
    for i in range(toc_idx + 1, min(toc_idx + 80, len(pages_text))):
        page = pages_text[i]
        if name_key and name_key not in page:
            continue
        # Keywords
        kw = ''
        kw_m = re.search(
            r'(?:Т[¿ü]лх[¿ü][¿ü]р\s+[¿ü]г|Түлхүүр\s+үг|Key\s+words?)\s*[:\-]\s*(.+?)(?:\n|\Z)',
            page, re.IGNORECASE
        )
        if kw_m:
            kw = clean(kw_m.group(1))[:300]

        # Abstract: first long paragraph after page number
        paras = [p.strip() for p in re.split(r'\n{2,}', page) if p.strip()]
        abstract = ''
        for para in paras:
            if len(para) > 80 and not re.match(r'^\d+$', para.split('\n')[0]):
                abstract = clean(para)[:600]
                break

        pg_m = re.match(r'^(\d+)', page.strip())
        pg = pg_m.group(1) if pg_m else ''
        if abstract or kw:
            return abstract, kw, pg
    return '', '', ''

# ── ТУСДАА ӨГҮҮЛЛИЙН PDF (АНГЛИ) ─────────────────────────────────────────────
def extract_single_article(doc) -> dict:
    pages = [page.get_text() for page in doc]
    p1 = pages[0] if pages else ''
    p2 = pages[1] if len(pages) > 1 else ''
    full = '\n'.join(pages)

    meta = {
        'title_en': '', 'title_mn': '',
        'author_name': '', 'author_institution': 'МҮДИС',
        'abstract': '', 'keywords': '',
        'volume': 55, 'year': 2026,
        'doi': '', 'pages': str(len(doc)),
        'category': 'Нийтлэл',
        'intro': '', 'methodology': '', 'results_text': '', 'conclusion': '',
    }

    doi_m = re.search(r'10\.\d{4,}/[^\s\]]+', p1 + p2)
    if doi_m:
        meta['doi'] = doi_m.group(0).rstrip('.,;)')

    vol_m = re.search(r'Vol\.?\s*\d+\s+No\s*\.?\s*(\d+)\s*\((\d{4})\)', p1 + p2, re.IGNORECASE)
    if vol_m:
        meta['volume'] = int(vol_m.group(1))
        meta['year']   = int(vol_m.group(2))

    SKIP = {'creative','commons','copyright','license','open','access','article',
            'journal','mongolia','ulaanbaatar','university','doctor','professor',
            'lecturer','research','science','institute','national','defense',
            'security','introduction','abstract','keyword','received','accepted',
            'published','corresponding','figure','table','ministry','division'}
    name_pat = re.compile(r'^([A-Z][a-z]+(?:\s+[A-Z][a-z]+)+)\d*$')
    skip_words = ['doctor','ph.d','professor','university','ulaanbaatar','mongolia',
                  'lecturer','@','orcid','doi','vol','tsats','received','accepted',
                  'published','license','copyright','abstract','introduction','keyword']
    title_lines, author_names = [], []
    for line in [l.strip() for l in p1.splitlines() if l.strip()]:
        ll = line.lower()
        if any(w in ll for w in skip_words): continue
        if len(line) < 5 or re.match(r'^\d+$', line): continue
        if '@' in line or 'orcid' in ll: continue
        if any(w in ll for w in ['doctor','ph.d','professor','university','ulaanbaatar',
                                   'mongolia','lecturer','specialist','division','senior','sc.d']): continue
        m = name_pat.match(line)
        if m:
            words = set(m.group(1).lower().split())
            if not words.intersection(SKIP) and m.group(1) not in author_names:
                author_names.append(m.group(1))
        else:
            title_lines.append(line)

    meta['title_en']    = clean(' '.join(title_lines[:4]))
    meta['title_mn']    = meta['title_en']
    meta['author_name'] = ', '.join(author_names[:4])

    abs_m = re.search(
        r'AB[SC]TRACT[:\s]*(.*?)(?=KEYWORDS?:|KEY\s*WORDS?:|I\.\s+INTRODUCTION|\Z)',
        p1 + p2, re.IGNORECASE | re.DOTALL
    )
    if abs_m and abs_m.group(1):
        meta['abstract'] = clean(abs_m.group(1))[:2000]

    kw_m = re.search(r'KEY\s*WORDS?[:\s]+(.*?)(?=\n\n|\n[A-Z]{2}|\Z)', p1+p2, re.IGNORECASE|re.DOTALL)
    if kw_m:
        kws = [k.strip() for k in re.split(r'[,\n]', clean(kw_m.group(1))) if k.strip()]
        meta['keywords'] = ', '.join(kws[:8])

    HEADING_MAP = {
        'intro':        ['introduction','оршил','удиртгал'],
        'methodology':  ['methodology','methods','арга зүй'],
        'results_text': ['results','findings','үр дүн'],
        'conclusion':   ['conclusion','дүгнэлт'],
    }
    STOP = ['references','bibliography','ном зүй','лавлагаа','appendix']
    current = None
    buffers  = {k: [] for k in HEADING_MAP}
    for line in [l.strip() for l in full.splitlines()]:
        if not line: continue
        ll = line.lower()
        if len(line) < 80 and any(sw in ll for sw in STOP):
            current = None; continue
        matched = None
        if len(line) < 90:
            for key, kws in HEADING_MAP.items():
                if any(kw in ll for kw in kws): matched = key; break
        if matched: current = matched
        elif current: buffers[current].append(line)
    for key in HEADING_MAP:
        meta[key] = ' '.join(l for l in buffers[key] if l).strip()[:5000]

    for kws, cat in [
        (['national security','аюулгүй байдал'], 'Аюулгүй байдал'),
        (['cyber','digital','мэдээлэл технологи'], 'Мэдээлэл технологи'),
        (['media','television','radio'], 'Сэтгүүл зүй'),
        (['law','хууль','эрх зүй'], 'Эрх зүй'),
        (['education','боловсрол','сургалт'], 'Боловсрол'),
        (['military','цэрэг','батлан хамгаалах','defense'], 'Батлан хамгаалах'),
        (['management','удирдлага'], 'Менежмент'),
    ]:
        if any(k in (meta['title_en']+' '+meta['abstract']).lower() for k in kws):
            meta['category'] = cat; break

    return meta

# ── ҮНДСЭН ФУНКЦ ──────────────────────────────────────────────────────────────
def seed():
    pdfs = sorted(f for f in os.listdir(SEED_FOLDER) if f.lower().endswith('.pdf'))
    if not pdfs:
        print(f"seed_pdfs/ хавтас хоосон байна. PDF файлуудыг {SEED_FOLDER} хавтсанд хийнэ үү.")
        return

    print(f"Олдсон PDF файлууд: {len(pdfs)}")

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    admin = conn.execute("SELECT id FROM users WHERE role='admin' LIMIT 1").fetchone()
    admin_id = admin['id'] if admin else 1

    print("\nОдоо байгаа бүх өгүүллүүдийг устгаж байна...")
    for tbl in ('articles','review_log','user_article_views','user_article_downloads'):
        conn.execute(f"DELETE FROM {tbl}")
    try:
        conn.execute("DELETE FROM sqlite_sequence WHERE name='articles'")
    except Exception:
        pass
    conn.commit()
    print("  ✓ Устгагдлаа")

    now   = datetime.datetime.now().isoformat()
    ok    = 0
    fail  = 0

    def insert(art: dict, dest_name: str):
        nonlocal ok, fail
        conn.execute("""
            INSERT INTO articles (
                title_mn, title_en, abstract, keywords,
                category, author_id, author_name, author_institution,
                volume, year, pages, doi, filename,
                status, views, downloads,
                submitted_at, published_at, cover_image,
                intro, methodology, results_text, conclusion
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            art.get('title_mn',''), art.get('title_en', art.get('title_mn','')),
            art.get('abstract',''), art.get('keywords',''),
            art.get('category','Нийтлэл'), admin_id,
            art.get('author_name',''), art.get('author_institution','МҮДИС'),
            art.get('volume',55), art.get('year',2025),
            art.get('pages',''), art.get('doi',''), dest_name,
            'published', 0, 0,
            now, now, COVER_IMG,
            art.get('intro',''), art.get('methodology',''),
            art.get('results_text',''), art.get('conclusion',''),
        ))
        conn.commit()
        ok += 1

    # ── PDF тус бүрийг боловсруулах ───────────────────────────────────────────
    for fname in pdfs:
        src      = os.path.join(SEED_FOLDER, fname)
        ts       = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        dest_nm  = f"{ts}_{fname}"
        dest_path = os.path.join(UPLOAD_FOLDER, dest_nm)
        shutil.copy2(src, dest_path)

        doc        = fitz.open(src)
        pages_raw  = [p.get_text() for p in doc]
        pages_fix  = [fix_mn(t) for t in pages_raw]
        doc.close()

        year_f, vol_f, issue_f = parse_filename(fname)
        print(f"\n{'─'*55}")
        print(f"Файл: {fname}")

        if is_full_journal(pages_fix):
            yr  = year_f  or 2025
            vol = issue_f or vol_f or 55
            print(f"  Бүтэн сэтгүүл | Он:{yr} | №{vol}")

            toc_idx  = find_toc_page(pages_fix)
            toc_text = '\n'.join(pages_fix[toc_idx : toc_idx + 5])
            arts     = parse_toc(toc_text, yr, vol)

            print(f"  TOC-с олдсон өгүүлэл: {len(arts)}")
            if not arts:
                print("  ⚠ TOC задлалт амжилтгүй — хуудас сканлаж байна...")
                arts = scan_pages_for_articles(pages_fix, yr, vol, toc_idx)
                print(f"  Сканлалтаас олдсон: {len(arts)}")
            if not arts:
                print("  ✗ Өгүүлэл олдсонгүй")
                fail += 1
                continue

            for art in arts:
                abstract, kw, pg = extract_abstract_for(pages_fix, art['author_name'], toc_idx)
                art['abstract'] = abstract
                art['keywords'] = kw
                art['pages']    = pg
                print(f"  + {art['author_name'][:25]}: {art['title_mn'][:45]}")
                try:
                    insert(art, dest_nm)
                except Exception as e:
                    print(f"    ✗ {e}")
                    fail += 1
        else:
            # Single article
            print("  Тусдаа өгүүлэл")
            doc2 = fitz.open(src)
            meta = extract_single_article(doc2)
            doc2.close()
            if year_f: meta['year']   = year_f
            if issue_f: meta['volume'] = issue_f
            meta['title_mn'] = meta.get('title_mn') or meta.get('title_en') or fname.replace('.pdf','')
            print(f"  Зохиогч: {meta['author_name']}")
            print(f"  Гарчиг:  {meta['title_mn'][:65]}")
            try:
                insert(meta, dest_nm)
                print("  ✓ Оруулагдлаа")
            except Exception as e:
                print(f"  ✗ {e}")
                fail += 1

    conn.close()
    print(f"\n{'='*55}")
    print(f"Дууслаа: {ok} өгүүлэл оруулагдсан, {fail} алдаатай")


if __name__ == "__main__":
    seed()
