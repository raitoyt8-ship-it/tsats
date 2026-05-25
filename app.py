"""
ҮБХИС.ЦАЦ — Эрдэм Шинжилгээний Сэтгүүлийн Цахим Систем
FastAPI + SQLite технологи дээр суурилсан веб програм

Үндсэн боломжууд:
  - Нийтлэл үзэх, хайх, архив
  - Зохиогч бүртгүүлж бүтээл илгээх
  - Редактор шинжилж нийтлэх эрхтэй
  - Мэдэгдэл, профайл удирдлага
"""
import os, re, hashlib, sqlite3, datetime, random, time, asyncio, threading
from contextlib import asynccontextmanager
from typing import Annotated, Optional

from fastapi import (
    FastAPI, APIRouter, Request, Form, File, UploadFile,
    Depends, HTTPException, status,
)
from fastapi.responses import RedirectResponse, JSONResponse, FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware
from starlette.middleware.gzip import GZipMiddleware
from pydantic import BaseModel

# ══════════════════════════════════════════════════════════════════════
# ТОХИРГОО — Файлын замууд болон зөвшөөрөгдсөн файлын төрлүүд
# ══════════════════════════════════════════════════════════════════════
_BASE         = os.path.dirname(__file__)                           # Програмын үндсэн хавтас
UPLOAD_FOLDER = os.path.join(_BASE, "static", "uploads")           # Файл байршуулах хавтас
DB_PATH       = os.path.join(_BASE, "tsats.db")                    # SQLite өгөгдлийн сангийн зам
ALLOWED_EXTS  = {"pdf"}                                             # Зөвхөн PDF файл хүлээнэ авна

# ══════════════════════════════════════════════════════════════════════
# ПРОГРАМЫН LIFECYCLE — Эхлэх үед хавтас болон өгөгдлийн санг бэлдэнэ
# ══════════════════════════════════════════════════════════════════════
@asynccontextmanager
async def lifespan(app: FastAPI):
    os.makedirs(UPLOAD_FOLDER, exist_ok=True)   # Байршуулах хавтасыг үүсгэнэ
    init_db()                                    # Өгөгдлийн санг эхлүүлнэ
    yield                                        # Програм ажиллана

# FastAPI програмыг үүсгэнэ
app = FastAPI(title="ҮБХИС.ЦАЦ", lifespan=lifespan)

# Session middleware — хэрэглэгчийн нэвтрэлтийн мэдээллийг хадгалахад хэрэглэнэ
# max_age=86400 — 24 цагийн турш хадгалагдана
app.add_middleware(SessionMiddleware, secret_key="ubkhis-tsats-2025-secret-key", max_age=86400)
app.add_middleware(GZipMiddleware, minimum_size=500)

# Статик файлуудад Cache-Control header нэмнэ (7 хоног)
from starlette.middleware.base import BaseHTTPMiddleware
class StaticCacheMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        response = await call_next(request)
        path = request.url.path
        if path.startswith("/static/") and response.status_code == 200:
            if path.endswith((".css", ".js", ".woff2", ".woff", ".ttf")):
                response.headers["Cache-Control"] = "public, max-age=604800, stale-while-revalidate=86400"
            elif path.endswith((".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico")):
                response.headers["Cache-Control"] = "public, max-age=604800"
        return response
app.add_middleware(StaticCacheMiddleware)

# /static зам руу статик файлуудыг (зураг, CSS, JS) үйлчилнэ
app.mount("/static", StaticFiles(directory=os.path.join(_BASE, "static")), name="static")

# ── Jinja2 template engine тохируулга ──
import json as _json, jinja2 as _jinja2
from markupsafe import Markup as _Markup
_jinja_env = _jinja2.Environment(
    loader=_jinja2.FileSystemLoader(os.path.join(_BASE, "templates")),
    autoescape=_jinja2.select_autoescape(["html"]),   # HTML автоматаар хамгаална
    auto_reload=True,                                  # Template файл өөрчлөгдөхөд автоматаар шинэчилнэ
    cache_size=200,                                    # Template-г санах ойд кэшлэнэ — compile хурдасна
)
# tojson filter — template дотор Python объектыг JSON болгоно
_jinja_env.filters["tojson"] = lambda v: _Markup(_json.dumps(v))
templates = Jinja2Templates(env=_jinja_env)

# ══════════════════════════════════════════════════════════════════════
# ӨГӨГДЛИЙН САНТАЙ ХОЛБОГДОХ — Thread-local connection pool
# ══════════════════════════════════════════════════════════════════════
_db_local = threading.local()

def _open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-8000")
    conn.execute("PRAGMA temp_store=MEMORY")
    return conn

def get_db():
    """Thread-local SQLite холболт — нэг thread дотор холболтыг дахин ашиглана."""
    if not getattr(_db_local, "db", None):
        _db_local.db = _open_db()
    try:
        yield _db_local.db
    except Exception:
        _db_local.db.rollback()
        raise

# FastAPI dependency — route функцийн аргумент дээр DB гэж бичихэд автоматаар холболт авна
DB = Annotated[sqlite3.Connection, Depends(get_db)]

# ══════════════════════════════════════════════════════════════════════
# STATS CACHE — Нүүр хуудасны статистикийг 60 секунд кэшлэнэ
# ══════════════════════════════════════════════════════════════════════
_stats_cache: dict = {"data": None, "ts": 0.0}
_STATS_TTL = 60  # секунд

def get_cached_stats(db: sqlite3.Connection) -> dict:
    now = time.time()
    if _stats_cache["data"] and now - _stats_cache["ts"] < _STATS_TTL:
        return _stats_cache["data"]
    row = db.execute("""
        SELECT
            SUM(status='published')       AS total_articles,
            COALESCE(MAX(volume), 55)     AS total_issues,
            COALESCE(SUM(downloads), 0)   AS total_downloads
        FROM articles
    """).fetchone()
    users_count = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    data = {
        "total_articles":  row["total_articles"] or 0,
        "total_issues":    row["total_issues"],
        "total_users":     users_count,
        "total_downloads": row["total_downloads"],
    }
    _stats_cache["data"] = data
    _stats_cache["ts"] = now
    return data

# ══════════════════════════════════════════════════════════════════════
# SSE — Бодит цагт мэдэгдэл: хэрэглэгч ID → asyncio.Queue жагсаалт
# ══════════════════════════════════════════════════════════════════════
_sse_queues: dict[int, list] = {}

async def _push_event(user_id: int, data: dict) -> None:
    msg = f"data: {_json.dumps(data, ensure_ascii=False)}\n\n"
    for q in list(_sse_queues.get(user_id, [])):
        try:
            q.put_nowait(msg)
        except Exception:
            pass

# ══════════════════════════════════════════════════════════════════════
# PYDANTIC ЗАГВАРУУД — HTTP хүсэлтийн body-г баталгаажуулахад хэрэглэнэ
# ══════════════════════════════════════════════════════════════════════
class LoginBody(BaseModel):
    """Нэвтрэх хүсэлтийн мэдээлэл — имэйл эсвэл утасны дугаар"""
    identifier: str   # email or phone
    password: str

class RegisterBody(BaseModel):
    """Бүртгүүлэх хүсэлтийн мэдээлэл (хуучин — backward compat)"""
    full_name: str
    email: str
    password: str
    institution: str = ""
    is_author: bool = False

class SendCodeBody(BaseModel):
    """Бүртгүүлэхийн өмнө баталгаажуулах код илгээх хүсэлт"""
    full_name: str
    contact: str        # email or phone
    password: str
    institution: str = ""
    is_author: bool = False

class VerifyCodeBody(BaseModel):
    """Бүртгэлийн кодыг баталгаажуулах хүсэлт"""
    contact: str
    code: str

class ResetSendBody(BaseModel):
    """Нууц үг сэргээх кодыг имэйлээр илгээх хүсэлт"""
    email: str

class ResetVerifyBody(BaseModel):
    """Нууц үг сэргээх кодыг баталгаажуулж шинэ нууц үг тохируулах хүсэлт"""
    code: str
    new_password: str
    confirm_password: str

# ══════════════════════════════════════════════════════════════════════
# ТУСЛАХ ФУНКЦҮҮД
# ══════════════════════════════════════════════════════════════════════
def allowed_file(name: str) -> bool:
    """Файлын өргөтгөлийг шалгана — зөвхөн PDF зөвшөөрнө."""
    return "." in name and name.rsplit(".", 1)[1].lower() in ALLOWED_EXTS

def is_phone(contact: str) -> bool:
    """8+ оронтой тоо бол утасны дугаар гэж үзнэ."""
    return re.fullmatch(r"\d{8,}", contact.replace(" ", "").replace("-", "")) is not None

def send_code_email(to_email: str, code: str, full_name: str) -> bool:
    """Баталгаажуулах кодыг имэйлээр илгээнэ. Амжилттай бол True буцаана."""
    smtp = os.environ.get("SMTP_SERVER")
    su, sp = os.environ.get("SMTP_USER"), os.environ.get("SMTP_PASS")
    if not (smtp and su and sp):
        return False
    try:
        import smtplib
        from email.message import EmailMessage
        msg = EmailMessage()
        msg["Subject"] = "ҮБХИС.ЦАЦ — Бүртгэлийн баталгаажуулах код"
        msg["From"], msg["To"] = su, to_email
        msg.set_content(
            f"Сайн байна уу, {full_name}!\n\n"
            f"Таны бүртгэлийн баталгаажуулах код:\n\n  {code}\n\n"
            f"Код 15 минутын дараа хүчингүй болно.\n\nХэрвээ та бүртгүүлэх хүсэлт гаргаагүй бол энэ имэйлийг үл тоомжирно уу."
        )
        with smtplib.SMTP(smtp, int(os.environ.get("SMTP_PORT", 587))) as s:
            s.starttls(); s.login(su, sp); s.send_message(msg)
        return True
    except Exception as e:
        print("Email send error:", e)
        return False

def hash_pw(p: str) -> str:
    """Нууц үгийг SHA-256 алгоритмаар хэшлэнэ — өгөгдлийн санд хэшлэсэн хэлбэрт хадгалагдана."""
    return hashlib.sha256(p.encode()).hexdigest()

def safe_name(name: str) -> str:
    """Файлын нэрнээс аюултай тэмдэгтүүдийг арилгана — зам дамжуулах халдлагаас хамгаална."""
    name = os.path.basename(name)
    return re.sub(r"[^\w.\-]", "_", name) or "file"

def flash(request: Request, msg: str, cat: str = "info") -> None:
    """Session-д Flash мессеж хадгалана — дараагийн хуудсанд нэг удаа харуулагдана."""
    msgs = request.session.get("_flash", [])
    msgs.append({"message": msg, "category": cat})
    request.session["_flash"] = msgs

def pop_flash(request: Request) -> list:
    """Session-аас Flash мессежүүдийг авч, тэдгээрийг устгана."""
    msgs = request.session.get("_flash", [])
    request.session["_flash"] = []
    return msgs

# ══════════════════════════════════════════════════════════════════════
# DEPENDENCY INJECTION — Нэвтрэлт шалгах функцүүд
# ══════════════════════════════════════════════════════════════════════
def get_current_user(request: Request, db: DB) -> Optional[sqlite3.Row]:
    """Session-аас хэрэглэгчийн ID авч, өгөгдлийн сангаас мэдээлэл буцаана."""
    uid = request.session.get("user_id")
    if not uid:
        return None
    return db.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()

# Одоогийн хэрэглэгч (None байж болно)
CurrentUser = Annotated[Optional[sqlite3.Row], Depends(get_current_user)]

def login_required(request: Request, user: CurrentUser) -> sqlite3.Row:
    """Нэвтрээгүй бол нүүр хуудас руу чиглүүлнэ."""
    if user is None:
        flash(request, "Нэвтрэх шаардлагатай.", "error")
        raise HTTPException(status.HTTP_303_SEE_OTHER, headers={"Location": "/"})
    return user

def author_required(
    request: Request,
    user: Annotated[sqlite3.Row, Depends(login_required)],
) -> sqlite3.Row:
    """Зохиогч эсвэл Админ биш бол нүүр хуудас руу чиглүүлнэ."""
    if user["role"] not in ("author", "admin"):
        flash(request, "Зөвхөн зохиогчид бүтээл илгээх боломжтой.", "error")
        raise HTTPException(status.HTTP_303_SEE_OTHER, headers={"Location": "/"})
    return user

def admin_required(
    request: Request,
    user: Annotated[sqlite3.Row, Depends(login_required)],
) -> sqlite3.Row:
    """Админ биш бол нүүр хуудас руу чиглүүлнэ."""
    if user["role"] != "admin":
        flash(request, "Зөвхөн админ хандах боломжтой.", "error")
        raise HTTPException(status.HTTP_303_SEE_OTHER, headers={"Location": "/"})
    return user

# Тохиромжтой тип тэмдэглэгч — route аргументэд ашиглана
LoggedInUser = Annotated[sqlite3.Row, Depends(login_required)]
AuthorUser   = Annotated[sqlite3.Row, Depends(author_required)]
AdminUser    = Annotated[sqlite3.Row, Depends(admin_required)]

# ══════════════════════════════════════════════════════════════════════
# HTTP EXCEPTION HANDLER — Redirect-г HTTPException-р дамжуулах
# ══════════════════════════════════════════════════════════════════════
@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    """3xx redirect кодтой exception-г шууд RedirectResponse болгоно."""
    if exc.status_code in (301, 302, 303, 307, 308) and exc.headers and "Location" in exc.headers:
        return RedirectResponse(url=exc.headers["Location"], status_code=exc.status_code)
    return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)

# ══════════════════════════════════════════════════════════════════════
# RENDER HELPER — Template-г хэрэглэгч болон мэдэгдлийн мэдээллээр дүүргэж буцаана
# ══════════════════════════════════════════════════════════════════════
def render(request: Request, tpl: str, ctx: dict, db: sqlite3.Connection):
    """
    Бүх template-д нийтлэг мэдээллийг нэмж TemplateResponse буцаана:
      - user: одоогийн нэвтэрсэн хэрэглэгч
      - flash_messages: нэг удаагийн мессежүүд
      - unread_count: уншаагүй мэдэгдлийн тоо
      - notifications: сүүлийн 10 мэдэгдэл
    """
    user = get_current_user(request, db)
    unread, notifs = 0, []
    if user:
        unread = db.execute(
            "SELECT COUNT(*) FROM notifications WHERE user_id=? AND read=0", (user["id"],)
        ).fetchone()[0]
        notifs = db.execute(
            "SELECT * FROM notifications WHERE user_id=? ORDER BY created_at DESC LIMIT 10",
            (user["id"],),
        ).fetchall()
    return templates.TemplateResponse(request, tpl, {
        "user": user,
        "flash_messages": pop_flash(request),
        "unread_count": unread,
        "notifications": notifs,
        **ctx,   # Тухайн хуудасны нэмэлт мэдээлэл
    })

# ══════════════════════════════════════════════════════════════════════
# МЭДЭГДЭЛ ИЛГЭЭХ — Өгөгдлийн санд хадгалж, тохируулсан бол имэйлд илгээнэ
# ══════════════════════════════════════════════════════════════════════
def notify_user(uid: int, message: str, db: sqlite3.Connection) -> None:
    """
    Хэрэглэгчид мэдэгдэл үүсгэнэ.
    SMTP_SERVER орчны хувьсагч тохируулсан бол имэйлд мөн илгээнэ.
    """
    db.execute("INSERT INTO notifications (user_id, message) VALUES (?, ?)", (uid, message))
    db.commit()
    # Имэйл тохиргоог орчны хувьсагчаас уншина
    smtp = os.environ.get("SMTP_SERVER")
    su, sp = os.environ.get("SMTP_USER"), os.environ.get("SMTP_PASS")
    if smtp and su and sp:
        try:
            import smtplib
            from email.message import EmailMessage
            row = db.execute("SELECT email FROM users WHERE id=?", (uid,)).fetchone()
            if row:
                msg = EmailMessage()
                msg["Subject"] = "Таны өгүүлэлтэй холбоотой мэдэгдэл"
                msg["From"], msg["To"] = su, row["email"]
                msg.set_content(message)
                with smtplib.SMTP(smtp, int(os.environ.get("SMTP_PORT", 587))) as s:
                    s.starttls(); s.login(su, sp); s.send_message(msg)
        except Exception as e:
            print("Email error:", e)

def log_activity(event_type: str, user_id: int, user_name: str, target_id: int, description: str, db: sqlite3.Connection) -> None:
    """Сайтын идэвхийг site_activity_log хүснэгтэд бичнэ."""
    try:
        db.execute(
            "INSERT INTO site_activity_log(event_type,user_id,user_name,target_id,description) VALUES(?,?,?,?,?)",
            (event_type, user_id, user_name or "", target_id, description),
        )
        db.commit()
    except Exception:
        pass


# ══════════════════════════════════════════════════════════════════════
# PDF -> ХАВТАС ЗУРАГ — PDF-ийн эхний хуудсыг зурагт хөрвүүлнэ
# ══════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════
# PDF ХЭСЭГ ЗАДЛАХ — Оршил, Арга зүй, Үр дүн, Дүгнэлт хэсгүүдийг ялгана
# ══════════════════════════════════════════════════════════════════════
def extract_pdf_sections(pdf_path: str) -> dict:
    """
    PyMuPDF ашиглан PDF-ийн бүтцийн хэсгүүдийг задлан гаргана.
    Монгол болон Англи гарчгийн түлхүүр үгсийг хайна.

    Буцаах утга: {'intro', 'methodology', 'results_text', 'conclusion', 'pages', 'doi'}
    """
    # Гарчгийн түлхүүр үгс → хэсгийн нэр
    HEADING_MAP = {
        "intro":        ["оршил", "удиртгал", "танилцуулга", "introduction"],
        "methodology":  ["арга зүй", "аргазүй", "арга,", "methodology", "methods"],
        "results_text": ["үр дүн", "судалгааны үр", "results", "findings"],
        "conclusion":   ["дүгнэлт", "conclusion"],
    }
    # Эдгээр гарчиг тохиолдвол хэсэг дуусна
    STOP_WORDS = ["ном зүй", "лавлагаа", "references", "bibliography", "хавсралт", "appendix"]

    result = {k: "" for k in HEADING_MAP}
    result["pages"] = ""

    try:
        import fitz
        doc = fitz.open(pdf_path)
        result["pages"] = str(len(doc))

        # Бүх хуудсаас мөрүүдийг цуглуулна
        lines = []
        for page in doc:
            lines.extend(page.get_text().splitlines())
        doc.close()

        current = None
        buffers = {k: [] for k in HEADING_MAP}

        for raw in lines:
            line = raw.strip()
            if not line:
                if current:
                    buffers[current].append("")
                continue

            ll = line.lower()

            # Хоригдсон үг тааралдвал хэсэг дуусав
            if len(line) < 80 and any(w in ll for w in STOP_WORDS):
                current = None
                continue

            # Гарчиг тааралдвал шинэ хэсэг эхлэнэ
            matched = None
            if len(line) < 90:
                for key, kws in HEADING_MAP.items():
                    if any(kw in ll for kw in kws):
                        matched = key
                        break

            if matched:
                current = matched
            elif current:
                buffers[current].append(line)

        # Буфераас текстийг нэгтгэж 5000 тэмдэгтэд хязгаарлана
        for key in HEADING_MAP:
            text = " ".join(l for l in buffers[key] if l).strip()
            result[key] = text[:5000]

        # DOI хайлт — эхний 60 мөрт хайна
        doi_match = re.search(r"\b(10\.\d{4,}/[^\s]+)", " ".join(lines[:60]))
        if doi_match:
            result["doi"] = doi_match.group(1).rstrip(".,;)")

    except Exception as e:
        print(f"[PDF extract error] {e}")

    return result


def extract_pdf_meta(pdf_path: str) -> dict:
    """
    PDF-ийн эхний хуудаснаас мета мэдээллийг задлана:
    гарчиг (том үсгийн дарааллаар), хураангуй, түлхүүр үгс, DOI, хуудасны тоо.
    """
    result = {"title": "", "abstract": "", "keywords": "", "authors": "", "doi": "", "pages": ""}
    ABS_KW  = ["abstract", "хураангуй", "товч агуулга"]
    KEY_KW  = ["keywords", "түлхүүр үгс", "түлхүүр үг", "key words", "index terms"]
    STOP_KW = ["оршил", "удиртгал", "introduction", "ном зүй", "references", "bibliography"]
    # Гарчгаас хасах институтийн нэрүүд
    SKIP_INST = ["их сургууль", "university", "journal", "сэтгүүл", "ubkhis", "үбхис",
                 "issn", "©", "vol.", "volume", "doi:"]
    try:
        import fitz
        doc = fitz.open(pdf_path)
        result["pages"] = str(len(doc))
        page0 = doc[0]
        plain_lines0 = [l.strip() for l in page0.get_text().splitlines() if l.strip()]

        # Гарчиг: эхний хуудасны хамгийн том фонтын текстийг авна
        spans_by_size: dict = {}
        for block in page0.get_text("dict")["blocks"]:
            if block.get("type") != 0:
                continue
            for ln in block.get("lines", []):
                for sp in ln.get("spans", []):
                    txt = sp["text"].strip()
                    if len(txt) < 4:
                        continue
                    sz = round(sp["size"], 1)
                    spans_by_size.setdefault(sz, []).append(txt)
        for sz in sorted(spans_by_size, reverse=True):
            cands = [t for t in spans_by_size[sz]
                     if len(t) > 10 and not any(p in t.lower() for p in SKIP_INST)]
            if cands:
                result["title"] = " ".join(cands[:3])[:300]
                break

        # DOI хайлт
        flat0 = " ".join(plain_lines0[:80])
        doi_m = re.search(r"\b(10\.\d{4,}/[^\s]+)", flat0)
        if doi_m:
            result["doi"] = doi_m.group(1).rstrip(".,;)")

        # Хураангуй болон түлхүүр үгсийг эхний 2 хуудаснаас хайна
        all_lines = plain_lines0[:]
        if len(doc) > 1:
            all_lines += [l.strip() for l in doc[1].get_text().splitlines() if l.strip()]
        doc.close()

        in_abs = False
        abs_parts: list[str] = []
        want_kw = False
        for line in all_lines:
            ll = line.lower()
            # Хураангуй гарчиг тааралдвал цуглуулж эхлэнэ
            if not in_abs and any(kw in ll for kw in ABS_KW):
                in_abs = True
                rest = re.sub(r'^(' + '|'.join(ABS_KW) + r')[:\s—\-–]*', '', line, flags=re.IGNORECASE).strip()
                if len(rest) > 20:
                    abs_parts.append(rest)
                continue
            # Түлхүүр үгсийн гарчиг тааралдвал хураангуй дуусна
            if any(kw in ll for kw in KEY_KW):
                in_abs = False
                rest = re.sub(r'^(' + '|'.join(KEY_KW) + r')[:\s—\-–]*', '', line, flags=re.IGNORECASE).strip()
                if rest and len(rest) > 2:
                    result["keywords"] = rest
                else:
                    want_kw = True
                continue
            if want_kw and not result["keywords"] and len(line) > 3:
                result["keywords"] = line
                want_kw = False
                continue
            if in_abs:
                if any(kw in ll for kw in STOP_KW + KEY_KW):
                    in_abs = False
                    continue
                if len(line) > 5:
                    abs_parts.append(line)
                # 25 мөрөөс хэтэрвэл хураангуй дуусна
                if len(abs_parts) >= 25:
                    in_abs = False
        if abs_parts:
            result["abstract"] = " ".join(abs_parts)[:2000]
    except Exception as e:
        print(f"[PDF meta extract error] {e}")
    return result


# ══════════════════════════════════════════════════════════════════════
# ӨГӨГДЛИЙН САН ЭХЛҮҮЛЭХ — Хүснэгтүүд болон анхны өгөгдлийг үүсгэнэ
# ══════════════════════════════════════════════════════════════════════
def init_db() -> None:
    """
    SQLite өгөгдлийн санг эхлүүлнэ:
      1. Хэрэгтэй хүснэгтүүдийг үүсгэнэ (байгаа бол алгасна)
      2. Шинэ баганууд нэмэгдсэн бол ALTER TABLE ашиглана
      3. Хэрэглэгч байхгүй бол туршилтын данснуудыг нэмнэ
    """
    db = sqlite3.connect(DB_PATH)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")  # Зэрэгцээ унших боломжийг нэмэгдүүлнэ
    db.executescript("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        full_name TEXT NOT NULL,
        email TEXT UNIQUE NOT NULL,
        password_hash TEXT NOT NULL,
        institution TEXT DEFAULT '',
        role TEXT DEFAULT 'reader',
        profile_pic TEXT DEFAULT '',
        created_at TEXT DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS articles (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        title_mn TEXT NOT NULL,
        title_en TEXT DEFAULT '',
        abstract TEXT DEFAULT '',
        keywords TEXT DEFAULT '',
        category TEXT DEFAULT '',
        author_id INTEGER,
        author_name TEXT,
        author_institution TEXT DEFAULT '',
        volume INTEGER DEFAULT 55,
        year INTEGER DEFAULT 2025,
        pages TEXT DEFAULT '',
        doi TEXT DEFAULT '',
        filename TEXT DEFAULT '',
        status TEXT DEFAULT 'pending',
        views INTEGER DEFAULT 0,
        downloads INTEGER DEFAULT 0,
        submitted_at TEXT DEFAULT (datetime('now')),
        published_at TEXT DEFAULT '',
        FOREIGN KEY(author_id) REFERENCES users(id)
    );
    CREATE TABLE IF NOT EXISTS issues (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        number INTEGER UNIQUE,
        title TEXT,
        year INTEGER,
        quarter INTEGER,
        published_at TEXT
    );
    CREATE TABLE IF NOT EXISTS review_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        article_id INTEGER,
        reviewer_id INTEGER,
        status TEXT,
        comment TEXT DEFAULT '',
        created_at TEXT DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS user_article_views (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        article_id INTEGER,
        viewed_at TEXT DEFAULT (datetime('now')),
        FOREIGN KEY(user_id) REFERENCES users(id),
        FOREIGN KEY(article_id) REFERENCES articles(id)
    );
    CREATE TABLE IF NOT EXISTS user_article_downloads (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        article_id INTEGER,
        downloaded_at TEXT DEFAULT (datetime('now')),
        FOREIGN KEY(user_id) REFERENCES users(id),
        FOREIGN KEY(article_id) REFERENCES articles(id)
    );
    CREATE TABLE IF NOT EXISTS notifications (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        message TEXT NOT NULL,
        created_at TEXT DEFAULT (datetime('now')),
        read BOOLEAN DEFAULT 0,
        FOREIGN KEY(user_id) REFERENCES users(id)
    );
    CREATE TABLE IF NOT EXISTS reg_pending (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        contact TEXT NOT NULL,
        contact_type TEXT NOT NULL,
        full_name TEXT NOT NULL,
        password_hash TEXT NOT NULL,
        institution TEXT DEFAULT '',
        role TEXT DEFAULT 'reader',
        is_author INTEGER DEFAULT 0,
        code TEXT NOT NULL,
        created_at TEXT DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS user_bookmarks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL,
        article_id INTEGER NOT NULL,
        created_at TEXT DEFAULT (datetime('now')),
        UNIQUE(user_id, article_id),
        FOREIGN KEY(user_id) REFERENCES users(id),
        FOREIGN KEY(article_id) REFERENCES articles(id)
    );
    CREATE TABLE IF NOT EXISTS site_activity_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        user_id INTEGER,
        user_name TEXT DEFAULT '',
        target_id INTEGER,
        description TEXT NOT NULL,
        created_at TEXT DEFAULT (datetime('now'))
    );
    CREATE INDEX IF NOT EXISTS idx_articles_status      ON articles(status);
    CREATE INDEX IF NOT EXISTS idx_articles_author      ON articles(author_id);
    CREATE INDEX IF NOT EXISTS idx_articles_status_date ON articles(status, submitted_at DESC);
    CREATE INDEX IF NOT EXISTS idx_notif_user_read      ON notifications(user_id, read);
    CREATE INDEX IF NOT EXISTS idx_views_user           ON user_article_views(user_id);
    CREATE INDEX IF NOT EXISTS idx_downloads_user       ON user_article_downloads(user_id);
    CREATE INDEX IF NOT EXISTS idx_bookmarks_user       ON user_bookmarks(user_id);
    CREATE INDEX IF NOT EXISTS idx_users_email          ON users(email);
    CREATE INDEX IF NOT EXISTS idx_users_phone          ON users(phone);
    """)
    db.commit()

    # Шинэ баганууд нэмэгдсэн эсэхийг шалгаж, байхгүй бол нэмнэ (backwards compatibility)
    cols = [r[1] for r in db.execute("PRAGMA table_info(users)").fetchall()]
    if "profile_pic" not in cols:
        db.execute("ALTER TABLE users ADD COLUMN profile_pic TEXT DEFAULT ''")
        db.commit()
    if "is_verified" not in cols:
        db.execute("ALTER TABLE users ADD COLUMN is_verified INTEGER DEFAULT 1")
        db.commit()
    if "phone" not in cols:
        db.execute("ALTER TABLE users ADD COLUMN phone TEXT DEFAULT ''")
        db.commit()
    if "bio" not in cols:
        db.execute("ALTER TABLE users ADD COLUMN bio TEXT DEFAULT ''")
        db.commit()
    if "last_login" not in cols:
        db.execute("ALTER TABLE users ADD COLUMN last_login TEXT DEFAULT ''")
        db.commit()

    art_cols = [r[1] for r in db.execute("PRAGMA table_info(articles)").fetchall()]
    if "cover_image" not in art_cols:
        db.execute("ALTER TABLE articles ADD COLUMN cover_image TEXT DEFAULT ''")
        db.commit()
    for col in ("intro", "methodology", "results_text", "conclusion"):
        if col not in art_cols:
            db.execute(f"ALTER TABLE articles ADD COLUMN {col} TEXT DEFAULT ''")
    if "is_revised" not in art_cols:
        db.execute("ALTER TABLE articles ADD COLUMN is_revised INTEGER DEFAULT 0")
    db.commit()

    _seed(db)
    db.close()


def _seed(db: sqlite3.Connection) -> None:
    """
    Туршилтын анхны данснуудыг нэмнэ.
    Хэрэглэгч байгаа бол алгасна (давхардахаас сэргийлнэ).
    """
    if db.execute("SELECT COUNT(*) FROM users").fetchone()[0] > 0:
        return
    h = lambda p: hashlib.sha256(p.encode()).hexdigest()
    db.executemany(
        "INSERT INTO users(full_name,email,password_hash,institution,role) VALUES(?,?,?,?,?)",
        [
            ("У.Мөнхзул",        "Admin@123",       h("123"),      "ҮБХИС", "author"),
            ("Уншигч Хэрэглэгч", "user@123",         h("123"),      "Гадна", "reader"),
            ("Систем Админ",      "admin@tsats.mn",   h("admin123"), "ҮБХИС", "admin"),
        ],
    )
    db.commit()


# ══════════════════════════════════════════════════════════════════════
# ROUTER ТОДОРХОЙЛОЛТ — Холбогдох маршрутуудыг бүлэглэнэ
# ══════════════════════════════════════════════════════════════════════
auth_router    = APIRouter(tags=["Нэвтрэлт"])               # /login, /register, /logout
page_router    = APIRouter(tags=["Хуудсууд"])               # /, /archive, /article, /submit ...
profile_router = APIRouter(prefix="/profile", tags=["Профайл"])  # /profile/...
admin_router   = APIRouter(prefix="/admin",   tags=["Админ"])    # /admin/...
api_router     = APIRouter(prefix="/api",     tags=["API"])       # /api/...

# ══════════════════════════════════════════════════════════════════════
# НЭВТРЭЛТИЙН МАРШРУТУУД
# ══════════════════════════════════════════════════════════════════════
@auth_router.post("/login")
async def login(request: Request, body: LoginBody, db: DB):
    """
    POST /login — Имэйл/утас + нууц үгийг шалгаж, Session-д хэрэглэгчийн ID хадгална.
    Хэрэглэгч олдоогүй ба нууц үг буруу тохиолдлыг тусад нь ялгана.
    """
    ident = body.identifier.strip()
    user = db.execute(
        "SELECT * FROM users WHERE email=? OR phone=?", (ident, ident)
    ).fetchone()
    if not user:
        return JSONResponse(
            {"success": False, "error": "Ийм хэрэглэгч бүртгэлгүй байна."},
            status_code=status.HTTP_404_NOT_FOUND,
        )
    if user["password_hash"] != hash_pw(body.password):
        return JSONResponse(
            {"success": False, "error": "Нууц үг буруу байна."},
            status_code=status.HTTP_401_UNAUTHORIZED,
        )
    request.session["user_id"] = user["id"]
    db.execute("UPDATE users SET last_login=datetime('now') WHERE id=?", (user["id"],))
    db.commit()
    return JSONResponse({
        "success": True,
        "name": user["full_name"],
        "role": user["role"],
        "email": user["email"],
    })


@auth_router.post("/register")
async def register(request: Request, body: RegisterBody, db: DB):
    """
    POST /register — Шинэ хэрэглэгч бүртгэнэ.
    is_author=True бол role='author', эсвэл role='reader'.
    Бүртгэлтэй имэйл байвал 409 буцаана.
    """
    if not body.full_name or not body.email or not body.password:
        return JSONResponse({"success": False, "error": "Бүх талбарыг бөглөнө үү."}, status_code=400)
    if body.is_author and not body.institution.strip():
        return JSONResponse({"success": False, "error": "Зохиогчоор бүртгүүлэхэд байгууллагын нэр заавал шаардлагатай."}, status_code=400)
    if db.execute("SELECT id FROM users WHERE email=?", (body.email,)).fetchone():
        return JSONResponse({"success": False, "error": "Энэ имэйл хаяг бүртгэлтэй байна."}, status_code=409)
    role = "author" if body.is_author else "reader"
    is_verified = 0 if body.is_author else 1
    db.execute(
        "INSERT INTO users(full_name,email,password_hash,institution,role,is_verified) VALUES(?,?,?,?,?,?)",
        (body.full_name, body.email, hash_pw(body.password), body.institution.strip(), role, is_verified),
    )
    db.commit()
    u = db.execute("SELECT * FROM users WHERE email=?", (body.email,)).fetchone()
    request.session["user_id"] = u["id"]
    if body.is_author:
        event_data = {
            "type": "new_author",
            "user": {
                "id": u["id"],
                "full_name": u["full_name"],
                "email": u["email"],
                "institution": u["institution"] or "",
                "created_at": (u["created_at"] or "")[:10],
            },
            "message": f"Шинэ зохиогч бүртгүүллээ: {u['full_name']}",
        }
        for aid in [r["id"] for r in db.execute("SELECT id FROM users WHERE role='admin'").fetchall()]:
            asyncio.create_task(_push_event(aid, event_data))
    return JSONResponse({"success": True, "name": u["full_name"], "role": u["role"]})


@auth_router.post("/register/send-code")
async def register_send_code(request: Request, body: SendCodeBody, db: DB):
    """
    POST /register/send-code — Бүртгэлийн мэдээллийг хүлээн авч, баталгаажуулах код илгээнэ.
    Код имэйл эсвэл утасаар (симуляц) явуулагдана.
    """
    contact = body.contact.strip()
    if not body.full_name.strip() or not contact or not body.password:
        return JSONResponse({"success": False, "error": "Бүх талбарыг бөглөнө үү."}, status_code=400)
    if body.is_author and not body.institution.strip():
        return JSONResponse({"success": False, "error": "Зохиогчоор бүртгүүлэхэд байгууллага заавал шаардлагатай."}, status_code=400)
    if len(body.password) < 6:
        return JSONResponse({"success": False, "error": "Нууц үг хамгийн багадаа 6 тэмдэгт байна."}, status_code=400)

    phone_contact = is_phone(contact)
    if not phone_contact and "@" not in contact:
        return JSONResponse({"success": False, "error": "Gmail хаяг эсвэл 8 оронтой утасны дугаар оруулна уу."}, status_code=400)

    # Аль хэдийн бүртгэлтэй эсэхийг шалгана
    if phone_contact:
        existing = db.execute("SELECT id FROM users WHERE phone=?", (contact,)).fetchone()
        if existing:
            return JSONResponse({"success": False, "error": "Энэ утасны дугаар бүртгэлтэй байна."}, status_code=409)
    else:
        existing = db.execute("SELECT id FROM users WHERE email=?", (contact,)).fetchone()
        if existing:
            return JSONResponse({"success": False, "error": "Энэ имэйл хаяг бүртгэлтэй байна."}, status_code=409)

    # Өмнөх хүлээгдэж буй бүртгэлийг устгана
    db.execute("DELETE FROM reg_pending WHERE contact=?", (contact,))
    # 15 минутаас хуучин бүх хүлээгдэж буй бүртгэлийг цэвэрлэнэ
    db.execute("DELETE FROM reg_pending WHERE created_at < datetime('now', '-15 minutes')")

    code = str(random.randint(100000, 999999))
    role = "author" if body.is_author else "reader"
    db.execute(
        "INSERT INTO reg_pending(contact,contact_type,full_name,password_hash,institution,role,is_author,code) VALUES(?,?,?,?,?,?,?,?)",
        (contact, "phone" if phone_contact else "email",
         body.full_name.strip(), hash_pw(body.password),
         body.institution.strip(), role, 1 if body.is_author else 0, code),
    )
    db.commit()

    sent_via_email = False
    if not phone_contact:
        sent_via_email = send_code_email(contact, code, body.full_name.strip())

    # Demo горимд (SMTP тохируулаагүй эсвэл утасны дугаар) кодыг response-д буцаана
    demo_code = None if sent_via_email else code

    contact_label = f"...{contact[-4:]}" if phone_contact else contact
    return JSONResponse({
        "success": True,
        "contact_type": "phone" if phone_contact else "email",
        "contact_label": contact_label,
        "demo_code": demo_code,
    })


@auth_router.post("/register/verify-code")
async def register_verify_code(request: Request, body: VerifyCodeBody, db: DB):
    """POST /register/verify-code — Кодыг баталгаажуулж шинэ данс үүсгэнэ."""
    contact = body.contact.strip()
    code    = body.code.strip()
    pending = db.execute(
        "SELECT * FROM reg_pending WHERE contact=? AND code=? AND created_at > datetime('now', '-15 minutes')",
        (contact, code),
    ).fetchone()
    if not pending:
        return JSONResponse({"success": False, "error": "Код буруу эсвэл хугацаа дууссан байна."}, status_code=400)

    # Дансыг үүсгэнэ
    is_verified_flag = 0 if pending["is_author"] else 1
    phone_val  = contact if pending["contact_type"] == "phone" else ""
    email_val  = contact if pending["contact_type"] == "email" else ""

    try:
        db.execute(
            "INSERT INTO users(full_name,email,phone,password_hash,institution,role,is_verified) VALUES(?,?,?,?,?,?,?)",
            (pending["full_name"], email_val, phone_val,
             pending["password_hash"], pending["institution"],
             pending["role"], is_verified_flag),
        )
        db.commit()
    except Exception:
        return JSONResponse({"success": False, "error": "Бүртгэлийг үүсгэхэд алдаа гарлаа. Ижил мэдээлэл бүртгэлтэй байж магадгүй."}, status_code=409)

    u = db.execute(
        "SELECT * FROM users WHERE email=? OR phone=?", (contact, contact)
    ).fetchone()
    db.execute("DELETE FROM reg_pending WHERE contact=?", (contact,))
    db.commit()

    request.session["user_id"] = u["id"]
    db.execute("UPDATE users SET last_login=datetime('now') WHERE id=?", (u["id"],))
    db.commit()

    role_label = "зохиогч" if pending["is_author"] else "уншигч"
    event_data = {
        "type": "new_user",
        "user": {
            "id": u["id"], "full_name": u["full_name"],
            "email": u["email"] or "", "institution": u["institution"] or "",
            "created_at": (u["created_at"] or "")[:10],
        },
        "message": f"Шинэ {role_label} бүртгүүллээ: {u['full_name']}",
    }
    admin_ids = [r["id"] for r in db.execute("SELECT id FROM users WHERE role='admin'").fetchall()]
    for aid in admin_ids:
        asyncio.create_task(_push_event(aid, event_data))
        notify_user(aid, event_data["message"], db)
    log_activity("new_user", u["id"], u["full_name"], u["id"],
                 f"Шинэ {role_label} бүртгүүллээ: {u['full_name']} ({contact})", db)

    return JSONResponse({"success": True, "name": u["full_name"], "role": u["role"]})


@auth_router.get("/logout")
async def logout(request: Request):
    """GET /logout — Session-г бүрэн цэвэрлэж нүүр хуудас руу буцаана."""
    request.session.clear()
    return RedirectResponse(url="/", status_code=status.HTTP_302_FOUND)


# ══════════════════════════════════════════════════════════════════════
# НИЙТИЙН ХУУДСУУД
# ══════════════════════════════════════════════════════════════════════
@page_router.get("/")
async def index(request: Request, db: DB):
    """
    GET / — Нүүр хуудас.
    Сүүлийн 8 нийтлэгдсэн өгүүлэл, дугааруудын жагсаалт, статистик тоог харуулна.
    """
    articles = db.execute(
        "SELECT * FROM articles WHERE status='published' ORDER BY submitted_at DESC LIMIT 8"
    ).fetchall()
    issues = db.execute("""
        SELECT volume AS number, year, COUNT(*) AS art_count
        FROM articles WHERE status='published'
        GROUP BY volume, year ORDER BY volume DESC LIMIT 6
    """).fetchall()
    stats = get_cached_stats(db)
    return render(request, "index.html", {"articles": articles, "issues": issues, "stats": stats}, db)


@page_router.get("/article/{article_id}")
async def article(article_id: int, request: Request, db: DB):
    """
    GET /article/{id} — Өгүүллийн дэлгэрэнгүй хуудас.
    Үзсэн тоог нэмнэ, нэвтэрсэн хэрэглэгчийн үзэлтийг бүртгэнэ.
    """
    a = db.execute(
        "SELECT * FROM articles WHERE id=? AND status='published'", (article_id,)
    ).fetchone()
    if not a:
        flash(request, "Өгүүлэл олдсонгүй.", "error")
        return RedirectResponse(url="/", status_code=status.HTTP_302_FOUND)
    db.execute("UPDATE articles SET views=views+1 WHERE id=?", (article_id,))
    is_bookmarked = False
    if "user_id" in request.session:
        db.execute(
            "INSERT OR IGNORE INTO user_article_views (user_id, article_id) VALUES (?, ?)",
            (request.session["user_id"], article_id),
        )
        bm = db.execute(
            "SELECT id FROM user_bookmarks WHERE user_id=? AND article_id=?",
            (request.session["user_id"], article_id),
        ).fetchone()
        is_bookmarked = bm is not None
    db.commit()
    return render(request, "article.html", {"article": a, "is_bookmarked": is_bookmarked}, db)


@page_router.get("/archive")
async def archive(
    request: Request, db: DB,
    q: str = "", cat: str = "", vol: str = "", page: int = 1,
):
    """
    GET /archive — Архив болон хайлтын хуудас.
    Параметрүүд: q=хайлт, cat=чиглэл, vol=дугаар, page=хуудас
    10 өгүүлэл хуудас бүрт харуулна.
    """
    per = 10
    sql, params = "SELECT * FROM articles WHERE status='published'", []
    if q:
        sql += " AND (title_mn LIKE ? OR title_en LIKE ? OR author_name LIKE ? OR keywords LIKE ?)"
        params += [f"%{q}%"] * 4
    if cat:
        sql += " AND category=?"; params.append(cat)
    if vol:
        sql += " AND volume=?"; params.append(int(vol))
    sql += " ORDER BY submitted_at DESC"
    all_arts = db.execute(sql, params).fetchall()
    # Хуудаслалт: тухайн хуудасны 10 өгүүлэлийг авна
    arts     = all_arts[(page - 1) * per : page * per]
    cats     = [r[0] for r in db.execute(
        "SELECT DISTINCT category FROM articles WHERE status='published'"
    ).fetchall()]
    issues   = db.execute("""
        SELECT volume AS number, year, COUNT(*) AS art_count
        FROM articles WHERE status='published'
        GROUP BY volume, year ORDER BY volume DESC
    """).fetchall()
    return render(request, "archive.html", {
        "articles": arts, "total": len(all_arts),
        "page": page, "per": per,
        "cats": cats, "issues": issues,
        "q": q, "cat": cat, "vol": vol,
    }, db)


@page_router.get("/for-authors")
async def for_authors(request: Request, db: DB):
    """GET /for-authors — Зохиогчдод зориулсан зааварчилгааны хуудас."""
    return render(request, "for_authors.html", {}, db)


@page_router.get("/about")
async def about(request: Request, db: DB):
    """GET /about — Сэтгүүлийн тухай хуудас."""
    return render(request, "about.html", {}, db)


@page_router.get("/events")
async def sse_events(request: Request, db: DB, user: LoggedInUser):
    """GET /events — SSE stream for real-time notifications."""
    uid = user["id"]
    q: asyncio.Queue = asyncio.Queue()
    _sse_queues.setdefault(uid, []).append(q)

    async def generator():
        try:
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=25)
                    yield msg
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        except asyncio.CancelledError:
            raise
        finally:
            qs = _sse_queues.get(uid, [])
            if q in qs:
                qs.remove(q)

    return StreamingResponse(generator(), media_type="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


# ══════════════════════════════════════════════════════════════════════
# БҮТЭЭЛ ИЛГЭЭХ — Зохиогч PDF файл болон мета мэдээллийг илгээнэ
# ══════════════════════════════════════════════════════════════════════
@page_router.get("/submit")
async def submit_get(request: Request, db: DB, user: LoggedInUser):
    """GET /submit — Бүтээл илгээх маягтын хуудас (нэвтэрсэн байх шаардлагатай)."""
    return render(request, "submit.html", {}, db)


@page_router.post("/submit")
async def submit_post(
    request: Request,
    db: DB,
    user: LoggedInUser,
    title_mn:    str        = Form(""),
    title_en:    str        = Form(""),
    abstract:    str        = Form(""),
    keywords:    str        = Form(""),
    category:    str        = Form(""),
    author_name: str        = Form(""),
    doi:         str        = Form(""),
    pages:       str        = Form(""),
    volume:      str        = Form(""),
    year:        str        = Form(""),
    pdf_file:    UploadFile = File(None),
    cover_file:  UploadFile = File(None),
):
    """
    POST /submit — Бүтээлийг хадгална.
    PDF-ийн хэсгүүдийг автоматаар задлана.
    Хавтас зураг оруулаагүй бол өгөгдмөл зурагтай болно.
    """
    errors: list[str] = []
    filename = cover_image = ""

    # Шаардлагатай талбаруудыг шалгана
    if not title_mn.strip():
        errors.append("Монгол гарчиг заавал шаардлагатай.")
    if not category.strip():
        errors.append("Судалгааны чиглэл сонгоно уу.")
    if not pdf_file or not pdf_file.filename:
        errors.append("PDF файл оруулна уу.")
    elif not allowed_file(pdf_file.filename):
        errors.append("Зөвхөн PDF файл зөвшөөрнө.")
    else:
        # Файлын нэрэнд timestamp нэмж давхардахаас сэргийлнэ
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{ts}_{safe_name(pdf_file.filename)}"

    if errors:
        return render(request, "submit.html", {"errors": errors}, db)

    # PDF файлыг серверт хадгална
    os.makedirs(UPLOAD_FOLDER, exist_ok=True)
    pdf_path = os.path.join(UPLOAD_FOLDER, filename)
    with open(pdf_path, "wb") as f:
        f.write(await pdf_file.read())

    # Хавтас зураг шалгана
    has_custom_cover = (
        cover_file and cover_file.filename
        and cover_file.content_type
        and cover_file.content_type.startswith("image/")
    )
    if has_custom_cover:
        cover_ext = os.path.splitext(safe_name(cover_file.filename))[1] or ".jpg"
        cover_image = f"{filename.rsplit('.', 1)[0]}_cover{cover_ext}"
        with open(os.path.join(UPLOAD_FOLDER, cover_image), "wb") as f:
            f.write(await cover_file.read())
    else:
        cover_image = "journal_cover.png"

    # PDF-ийн бүтцийн хэсгүүдийг задлана
    extracted = extract_pdf_sections(pdf_path)

    # Маягтын мэдээллийг эцэслэнэ — хоосон бол хэрэглэгчийн мэдээллийг ашиглана
    final_author = author_name.strip() or user["full_name"]
    final_doi    = doi.strip()    or extracted.get("doi", "")
    final_pages  = pages.strip()  or extracted.get("pages", "")
    final_volume = int(volume) if volume.strip().isdigit() else 55
    final_year   = int(year)   if year.strip().isdigit()   else datetime.datetime.now().year

    # Өгөгдлийн санд хадгална
    db.execute(
        """INSERT INTO articles
           (title_mn,title_en,abstract,keywords,category,author_id,author_name,
            author_institution,volume,year,filename,cover_image,status,
            intro,methodology,results_text,conclusion,pages,doi)
           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'pending',?,?,?,?,?,?)""",
        (
            title_mn.strip(), title_en.strip(), abstract.strip(), keywords.strip(),
            category.strip(), user["id"], final_author, user["institution"],
            final_volume, final_year,
            filename, cover_image,
            extracted.get("intro", ""),
            extracted.get("methodology", ""),
            extracted.get("results_text", ""),
            extracted.get("conclusion", ""),
            final_pages,
            final_doi,
        ),
    )
    db.commit()
    new_art = db.execute(
        "SELECT id,title_mn,author_name,category,submitted_at FROM articles WHERE rowid=last_insert_rowid()"
    ).fetchone()
    if new_art:
        evt = {
            "type": "new_article",
            "article": {
                "id": new_art["id"],
                "title_mn": new_art["title_mn"],
                "author_name": new_art["author_name"],
                "category": new_art["category"],
                "submitted_at": (new_art["submitted_at"] or "")[:10],
            },
            "message": f"Шинэ өгүүлэл ирлээ: {new_art['title_mn']}",
        }
        for aid in [r["id"] for r in db.execute("SELECT id FROM users WHERE role='admin'").fetchall()]:
            asyncio.create_task(_push_event(aid, evt))
            notify_user(aid, f"Шинэ өгүүлэл: '{new_art['title_mn']}' ({new_art['author_name']})", db)
        log_activity("new_article", user["id"], user["full_name"], new_art["id"],
                     f"Шинэ өгүүлэл илгээгдлээ: '{new_art['title_mn']}'", db)
    flash(request, "Бүтээл амжилттай илгээгдлээ! Редакц ажлын 3 хоногт хариу мэдэгдэх болно.", "success")
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


# ══════════════════════════════════════════════════════════════════════
# PDF ТАТАХ / ҮЗЭХ
# ══════════════════════════════════════════════════════════════════════
@page_router.get("/download/{article_id}")
async def download(article_id: int, request: Request, db: DB):
    """
    GET /download/{id} — PDF файлыг татуулна.
    Татсан тоог нэмнэ, нэвтэрсэн хэрэглэгчийн татсанг бүртгэнэ.
    """
    a = db.execute(
        "SELECT * FROM articles WHERE id=? AND status='published'", (article_id,)
    ).fetchone()
    if not a or not a["filename"]:
        flash(request, "Файл олдсонгүй.", "error")
        return RedirectResponse(url="/", status_code=status.HTTP_302_FOUND)
    db.execute("UPDATE articles SET downloads=downloads+1 WHERE id=?", (article_id,))
    uid = request.session.get("user_id")
    if uid:
        db.execute(
            "INSERT INTO user_article_downloads (user_id, article_id) VALUES (?, ?)",
            (uid, article_id),
        )
    db.commit()
    return FileResponse(
        os.path.join(UPLOAD_FOLDER, a["filename"]),
        filename=f"TSATS_{a['volume']}_{a['id']}.pdf",
        media_type="application/pdf",
    )


@page_router.get("/view-pdf/{article_id}")
async def view_pdf(article_id: int, request: Request, db: DB):
    """
    GET /view-pdf/{id} — PDF файлыг хөтөч дотор үзүүлнэ (татахгүй).
    Үзсэн тоог нэмнэ.
    """
    a = db.execute(
        "SELECT * FROM articles WHERE id=? AND status='published'", (article_id,)
    ).fetchone()
    if not a or not a["filename"]:
        flash(request, "Файл олдсонгүй.", "error")
        return RedirectResponse(url="/", status_code=status.HTTP_302_FOUND)
    db.execute("UPDATE articles SET views=views+1 WHERE id=?", (article_id,))
    uid = request.session.get("user_id")
    if uid:
        db.execute(
            "INSERT OR IGNORE INTO user_article_views (user_id, article_id) VALUES (?, ?)",
            (uid, article_id),
        )
    db.commit()
    return FileResponse(os.path.join(UPLOAD_FOLDER, a["filename"]), media_type="application/pdf")


# ══════════════════════════════════════════════════════════════════════
# ПРОФАЙЛ
# ══════════════════════════════════════════════════════════════════════
@profile_router.get("")
async def profile(request: Request, db: DB, user: LoggedInUser):
    """
    GET /profile — Хэрэглэгчийн профайл хуудас.
    Миний нийтлэлүүд, үзсэн түүх, татсан түүх, мэдэгдлүүдийг харуулна.
    """
    my_arts = db.execute(
        "SELECT * FROM articles WHERE author_id=? ORDER BY submitted_at DESC",
        (user["id"],),
    ).fetchall()
    rejected = [a for a in my_arts if a["status"] == "rejected"]
    revision_arts = db.execute("""
        SELECT a.*, (
            SELECT comment FROM review_log r
            WHERE r.article_id=a.id AND r.status='revision'
            ORDER BY r.created_at DESC LIMIT 1
        ) AS revision_comment
        FROM articles a WHERE a.author_id=? AND a.status='revision'
        ORDER BY a.submitted_at DESC
    """, (user["id"],)).fetchall()
    # Үзсэн түүх
    read_hist = db.execute("""
        SELECT a.title_mn, a.id, v.viewed_at FROM user_article_views v
        JOIN articles a ON v.article_id=a.id
        WHERE v.user_id=? AND a.status='published' ORDER BY v.viewed_at DESC LIMIT 20
    """, (user["id"],)).fetchall()
    # Татсан түүх
    dl_hist = db.execute("""
        SELECT a.title_mn, a.id, d.downloaded_at FROM user_article_downloads d
        JOIN articles a ON d.article_id=a.id
        WHERE d.user_id=? AND a.status='published' ORDER BY d.downloaded_at DESC LIMIT 20
    """, (user["id"],)).fetchall()
    total_dl = db.execute(
        "SELECT COUNT(*) FROM user_article_downloads WHERE user_id=?", (user["id"],)
    ).fetchone()[0]
    notifs = db.execute(
        "SELECT * FROM notifications WHERE user_id=? ORDER BY created_at DESC LIMIT 10",
        (user["id"],),
    ).fetchall()
    unread = db.execute(
        "SELECT COUNT(*) FROM notifications WHERE user_id=? AND read=0", (user["id"],)
    ).fetchone()[0]
    bookmarks = db.execute("""
        SELECT a.id, a.title_mn, a.author_name, a.category, a.submitted_at, a.views, a.downloads, b.created_at AS saved_at
        FROM user_bookmarks b JOIN articles a ON b.article_id=a.id
        WHERE b.user_id=? AND a.status='published'
        ORDER BY b.created_at DESC
    """, (user["id"],)).fetchall()
    bookmarked_ids = {b["id"] for b in bookmarks}
    return render(request, "profile.html", {
        "articles": my_arts, "rejected_articles": rejected,
        "revision_articles": revision_arts,
        "read_history": read_hist, "download_history": dl_hist,
        "total_downloads": total_dl,
        "notifications": notifs, "unread_count": unread,
        "bookmarks": bookmarks, "bookmarked_ids": list(bookmarked_ids),
    }, db)


@profile_router.get("/article/{article_id}")
async def my_article_detail(article_id: int, request: Request, db: DB, user: LoggedInUser):
    """GET /profile/article/{id} — Миний бүтээлийн дэлгэрэнгүй + татгалзсан тайлбар."""
    a = db.execute("SELECT * FROM articles WHERE id=? AND author_id=?", (article_id, user["id"])).fetchone()
    if not a:
        flash(request, "Өгүүлэл олдсонгүй.", "error")
        return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)
    reject_log = db.execute(
        "SELECT comment, created_at FROM review_log WHERE article_id=? AND status='rejected' ORDER BY created_at DESC LIMIT 1",
        (article_id,),
    ).fetchone()
    revision_log = db.execute(
        "SELECT comment, created_at FROM review_log WHERE article_id=? AND status='revision' ORDER BY created_at DESC LIMIT 1",
        (article_id,),
    ).fetchone()
    return render(request, "my_article.html", {"article": a, "reject_log": reject_log, "revision_log": revision_log}, db)


@profile_router.post("/article/{article_id}/resubmit")
async def resubmit_article(
    article_id: int, request: Request, db: DB, user: LoggedInUser,
    title_mn:   str = Form(""),
    title_en:   str = Form(""),
    abstract:   str = Form(""),
    keywords:   str = Form(""),
    category:   str = Form(""),
    pdf_file:   UploadFile = File(None),
):
    """
    POST /profile/article/{id}/resubmit — Татгалзсан бүтээлийг засаж дахин илгээнэ.
    Зөвхөн 'rejected' төлөвтэй өгүүлэлд зөвшөөрнө.
    """
    a = db.execute("SELECT * FROM articles WHERE id=? AND author_id=? AND status IN ('rejected','revision')",
                   (article_id, user["id"])).fetchone()
    if not a:
        flash(request, "Өгүүлэл олдсонгүй эсвэл засах боломжгүй.", "error")
        return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)

    new_filename = a["filename"]
    extracted_sections = {}

    # Шинэ PDF файл оруулсан бол хадгална
    if pdf_file and pdf_file.filename and allowed_file(pdf_file.filename):
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        new_filename = f"{ts}_{safe_name(pdf_file.filename)}"
        pdf_path = os.path.join(UPLOAD_FOLDER, new_filename)
        os.makedirs(UPLOAD_FOLDER, exist_ok=True)
        with open(pdf_path, "wb") as f:
            f.write(await pdf_file.read())
        extracted_sections = extract_pdf_sections(pdf_path)
        db.execute("UPDATE articles SET cover_image='journal_cover.png' WHERE id=?", (article_id,))

    # Мэдээллийг шинэчилж 'pending' төлөвт оруулна; засварт байсан бол is_revised=1
    was_revision = a["status"] == "revision"
    db.execute(
        """UPDATE articles SET
           title_mn=?, title_en=?, abstract=?, keywords=?, category=?,
           filename=?, status='pending', submitted_at=datetime('now'),
           is_revised=?
           WHERE id=?""",
        (title_mn.strip() or a["title_mn"], title_en.strip() or a["title_en"],
         abstract.strip() or a["abstract"], keywords.strip() or a["keywords"],
         category.strip() or a["category"], new_filename,
         1 if was_revision else 0, article_id),
    )
    if extracted_sections:
        db.execute(
            "UPDATE articles SET intro=?,methodology=?,results_text=?,conclusion=?,pages=?,doi=? WHERE id=?",
            (extracted_sections.get("intro",""), extracted_sections.get("methodology",""),
             extracted_sections.get("results_text",""), extracted_sections.get("conclusion",""),
             extracted_sections.get("pages",""), extracted_sections.get("doi",""), article_id),
        )
    db.commit()
    resubmit_art = db.execute("SELECT title_mn, author_name FROM articles WHERE id=?", (article_id,)).fetchone()
    if resubmit_art:
        tag = "Дахин засагдан ирсэн" if was_revision else "Дахин илгээсэн"
        evt_msg = f"{tag} өгүүлэл: '{resubmit_art['title_mn']}' ({resubmit_art['author_name']})"
        evt = {"type": "article_resubmit", "article": {"id": article_id, "title_mn": resubmit_art["title_mn"]}, "message": evt_msg}
        for aid in [r["id"] for r in db.execute("SELECT id FROM users WHERE role='admin'").fetchall()]:
            asyncio.create_task(_push_event(aid, evt))
            notify_user(aid, evt_msg, db)
        log_activity("article_resubmit", user["id"], user["full_name"], article_id, evt_msg, db)
    flash(request, "Өгүүлэл дахин илгээгдлээ. Редакц хянах болно.", "success")
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


@profile_router.get("/notifications/read/{notif_id}")
async def mark_read(notif_id: int, db: DB, user: LoggedInUser):
    """GET /profile/notifications/read/{id} — Мэдэгдлийг уншсан гэж тэмдэглэнэ."""
    db.execute("UPDATE notifications SET read=1 WHERE id=? AND user_id=?", (notif_id, user["id"]))
    db.commit()
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


@profile_router.get("/notifications/delete/{notif_id}")
async def delete_notif(notif_id: int, db: DB, user: LoggedInUser):
    """GET /profile/notifications/delete/{id} — Нэг мэдэгдлийг устгана."""
    db.execute("DELETE FROM notifications WHERE id=? AND user_id=?", (notif_id, user["id"]))
    db.commit()
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


@profile_router.get("/notifications/clear")
async def clear_notifs(db: DB, user: LoggedInUser):
    """GET /profile/notifications/clear — Бүх мэдэгдлийг устгана."""
    db.execute("DELETE FROM notifications WHERE user_id=?", (user["id"],))
    db.commit()
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


@profile_router.post("/reset-send")
async def profile_reset_send(request: Request, body: ResetSendBody, db: DB, user: LoggedInUser):
    """
    POST /profile/reset-send — Нууц үг солих нэг удаагийн кодыг имэйлд илгээнэ.
    Код 5 минутын турш хүчинтэй байна.
    """
    email = body.email.strip().lower()
    if user["email"].lower() != email:
        return JSONResponse(
            {"success": False, "error": "Бүртгэлтэй и-мэйл хаяг тохирохгүй байна."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    code = str(random.randint(100000, 999999))
    # Session-д кодыг хадгална — хугацаа дуусах цагийг тооцоолно
    request.session["pw_reset"] = {"code": code, "expires": time.time() + 300}
    smtp_srv = os.environ.get("SMTP_SERVER")
    smtp_usr = os.environ.get("SMTP_USER")
    smtp_pw  = os.environ.get("SMTP_PASS")
    if smtp_srv and smtp_usr and smtp_pw:
        try:
            import smtplib
            from email.message import EmailMessage
            msg = EmailMessage()
            msg["Subject"] = "ҮБХИС.ЦАЦ — Нууц үг солих код"
            msg["From"], msg["To"] = smtp_usr, email
            msg.set_content(
                f"Сайн байна уу!\n\n"
                f"Таны нэг удаагийн баталгаажуулах код:\n\n"
                f"  {code}\n\n"
                f"Код 5 минутын дотор хүчинтэй байна.\n"
                f"Та нууц үгээ солихыг хүсээгүй бол энэ мэйлийг үл тоомсорлоно уу.\n\n"
                f"ҮБХИС.ЦАЦ систем"
            )
            with smtplib.SMTP(smtp_srv, int(os.environ.get("SMTP_PORT", 587))) as s:
                s.starttls(); s.login(smtp_usr, smtp_pw); s.send_message(msg)
        except Exception as e:
            print(f"[Email error] {e}")
    else:
        # SMTP тохируулаагүй бол консолд кодыг хэвлэнэ (хөгжүүлэлтийн горим)
        print(f"[DEV] Нууц үг солих нэг удаагийн код: {code}")
    return JSONResponse({"success": True})


@profile_router.post("/reset-verify")
async def profile_reset_verify(request: Request, body: ResetVerifyBody, db: DB, user: LoggedInUser):
    """
    POST /profile/reset-verify — Кодыг баталгаажуулж шинэ нууц үг тохируулна.
    Код буруу эсвэл хугацаа дуусвал алдаа буцаана.
    """
    reset = request.session.get("pw_reset")
    if not reset:
        return JSONResponse(
            {"success": False, "error": "Код илгээгдээгүй байна. Эхнээс эхэлнэ үү."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    if time.time() > reset["expires"]:
        del request.session["pw_reset"]
        return JSONResponse(
            {"success": False, "error": "Кодын хугацаа дууссан байна. Дахин код авна уу."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    if reset["code"] != body.code:
        return JSONResponse(
            {"success": False, "error": "Код буруу байна. Дахин шалгана уу."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    if len(body.new_password) < 6:
        return JSONResponse(
            {"success": False, "error": "Нууц үг хамгийн багадаа 6 тэмдэгттэй байх ёстой."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    if body.new_password != body.confirm_password:
        return JSONResponse(
            {"success": False, "error": "Нууц үгүүд таарахгүй байна."},
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    db.execute("UPDATE users SET password_hash=? WHERE id=?", (hash_pw(body.new_password), user["id"]))
    db.commit()
    del request.session["pw_reset"]
    return JSONResponse({"success": True})


@profile_router.post("/update")
async def profile_update(
    request: Request,
    db: DB,
    user: LoggedInUser,
    full_name:        str        = Form(""),
    institution:      str        = Form(""),
    bio:              str        = Form(""),
    current_password: str        = Form(""),
    new_password:     str        = Form(""),
    confirm_password: str        = Form(""),
    profile_pic:      UploadFile = File(None),
):
    """
    POST /profile/update — Профайлын мэдээллийг шинэчилнэ.
    Нэр, байгууллага, профайл зураг, нууц үг өөрчлөх боломжтой.
    """
    updates: dict = {}
    if full_name.strip():   updates["full_name"]  = full_name.strip()
    if institution.strip(): updates["institution"] = institution.strip()
    updates["bio"] = bio.strip()

    # Профайл зураг байршуулна
    if profile_pic and profile_pic.filename:
        fn = safe_name(f"{user['id']}_{profile_pic.filename}")
        with open(os.path.join(UPLOAD_FOLDER, fn), "wb") as f:
            f.write(await profile_pic.read())
        updates["profile_pic"] = fn

    # Нууц үг өөрчлөх хэсэг
    if current_password and new_password and confirm_password:
        if hash_pw(current_password) != user["password_hash"]:
            flash(request, "Одоогийн нууц үг буруу байна.", "error")
            return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)
        if new_password != confirm_password:
            flash(request, "Шинэ нууц үгүүд таарахгүй байна.", "error")
            return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)
        updates["password_hash"] = hash_pw(new_password)
        flash(request, "Нууц үг шинэчлэгдлээ.", "success")

    if updates:
        set_clause = ", ".join(f"{k}=?" for k in updates)
        db.execute(
            f"UPDATE users SET {set_clause} WHERE id=?",
            list(updates.values()) + [user["id"]],
        )
        db.commit()
        flash(request, "Мэдээлэл шинэчлэгдлээ.", "success")
    return RedirectResponse(url="/profile", status_code=status.HTTP_302_FOUND)


# ══════════════════════════════════════════════════════════════════════
# УТАСНЫ ДУГААР СОЛИХ — 2 алхамт баталгаажуулалт
# ══════════════════════════════════════════════════════════════════════
class PhoneSendBody(BaseModel):
    phone: str

class PhoneVerifyBody(BaseModel):
    code: str
    phone: str

@profile_router.post("/phone/send-code")
async def profile_phone_send_code(request: Request, body: PhoneSendBody, db: DB, user: LoggedInUser):
    """POST /profile/phone/send-code — Утасны дугаар солихын баталгаажуулах кодыг имэйлд илгээнэ."""
    phone = body.phone.strip().replace(" ", "").replace("-", "")
    if not re.fullmatch(r"\d{8,}", phone):
        return JSONResponse({"success": False, "error": "Зөв утасны дугаар оруулна уу (8 ба түүнээс дээш оронтой тоо)."}, status_code=400)
    existing = db.execute("SELECT id FROM users WHERE phone=? AND id!=?", (phone, user["id"])).fetchone()
    if existing:
        return JSONResponse({"success": False, "error": "Энэ утасны дугаар өөр бүртгэлд ашиглагдаж байна."}, status_code=400)
    code = str(random.randint(100000, 999999))
    request.session["phone_change"] = {"phone": phone, "code": code, "at": datetime.datetime.utcnow().isoformat()}
    sent = False
    if user["email"]:
        sent = send_code_email(user["email"], code, user["full_name"])
    demo_code = code if not sent else None
    return JSONResponse({"success": True, "demo_code": demo_code, "sent_to": user["email"] or ""})


@profile_router.post("/phone/verify")
async def profile_phone_verify(request: Request, body: PhoneVerifyBody, db: DB, user: LoggedInUser):
    """POST /profile/phone/verify — Кодыг шалгаж утасны дугаарыг хадгална."""
    pending = request.session.get("phone_change")
    if not pending:
        return JSONResponse({"success": False, "error": "Код хүсэлт олдсонгүй. Дахин эхлүүлнэ үү."}, status_code=400)
    age = (datetime.datetime.utcnow() - datetime.datetime.fromisoformat(pending["at"])).total_seconds()
    if age > 900:
        return JSONResponse({"success": False, "error": "Кодын хугацаа дууссан. Дахин авна уу."}, status_code=400)
    if body.code.strip() != pending["code"] or body.phone.strip().replace(" ","").replace("-","") != pending["phone"]:
        return JSONResponse({"success": False, "error": "Код буруу байна."}, status_code=400)
    db.execute("UPDATE users SET phone=? WHERE id=?", (pending["phone"], user["id"]))
    db.commit()
    del request.session["phone_change"]
    log_activity("phone_linked", user["id"], user["full_name"], user["id"],
                 f"Утасны дугаар холбогдлоо: {pending['phone']}", db)
    return JSONResponse({"success": True})


@profile_router.post("/phone/remove")
async def profile_phone_remove(request: Request, db: DB, user: LoggedInUser):
    """POST /profile/phone/remove — Утасны дугаарыг профайлаас авна."""
    if not user["email"]:
        return JSONResponse({"success": False, "error": "Имэйлгүй тохиолдолд утас салгах боломжгүй."}, status_code=400)
    db.execute("UPDATE users SET phone='' WHERE id=?", (user["id"],))
    db.commit()
    return JSONResponse({"success": True})


@profile_router.post("/logout-all")
async def profile_logout_all(request: Request):
    """POST /profile/logout-all — Бүх сессээс гарна."""
    request.session.clear()
    return JSONResponse({"success": True})


# ══════════════════════════════════════════════════════════════════════
# ХАДГАЛСАН НИЙТЛЭЛҮҮД (BOOKMARKS)
# ══════════════════════════════════════════════════════════════════════
@api_router.post("/bookmarks/toggle")
async def bookmark_toggle(request: Request, db: DB, user: LoggedInUser):
    """POST /api/bookmarks/toggle — Нийтлэлийг хадгалах/арилгах."""
    data = await request.json()
    article_id = int(data.get("article_id", 0))
    if not article_id:
        return JSONResponse({"success": False}, status_code=400)
    existing = db.execute("SELECT id FROM user_bookmarks WHERE user_id=? AND article_id=?",
                          (user["id"], article_id)).fetchone()
    if existing:
        db.execute("DELETE FROM user_bookmarks WHERE user_id=? AND article_id=?", (user["id"], article_id))
        db.commit()
        return JSONResponse({"success": True, "bookmarked": False})
    else:
        db.execute("INSERT OR IGNORE INTO user_bookmarks(user_id,article_id) VALUES(?,?)",
                   (user["id"], article_id))
        db.commit()
        return JSONResponse({"success": True, "bookmarked": True})


@api_router.get("/bookmarks")
async def bookmark_list(request: Request, db: DB, user: LoggedInUser):
    """GET /api/bookmarks — Хэрэглэгчийн хадгалсан нийтлэлүүдийн жагсаалт."""
    rows = db.execute("""
        SELECT a.id, a.title_mn, a.author_name, a.category, a.submitted_at, a.views, a.downloads, b.created_at AS saved_at
        FROM user_bookmarks b JOIN articles a ON b.article_id=a.id
        WHERE b.user_id=? AND a.status='published'
        ORDER BY b.created_at DESC
    """, (user["id"],)).fetchall()
    return JSONResponse({"items": [dict(r) for r in rows]})


@api_router.get("/admin/activity")
async def admin_activity(request: Request, db: DB, user: AdminUser, offset: int = 0, limit: int = 30):
    """GET /api/admin/activity — Сайтын сүүлийн идэвхийн лог (admin only)."""
    rows = db.execute(
        "SELECT * FROM site_activity_log ORDER BY created_at DESC LIMIT ? OFFSET ?",
        (limit, offset)
    ).fetchall()
    total = db.execute("SELECT COUNT(*) FROM site_activity_log").fetchone()[0]
    return JSONResponse({"items": [dict(r) for r in rows], "total": total})


# ══════════════════════════════════════════════════════════════════════
# АДМИН
# ══════════════════════════════════════════════════════════════════════
@admin_router.get("")
async def admin_page(request: Request, db: DB, user: AdminUser):
    """
    GET /admin — Админы удирдлагын хуудас.
    Хүлээгдэж буй, шинжилгэгдсэн, татгалзсан, нийт нийтлэлүүдийг харуулна.
    Хэрэглэгчид болон сүүлийн идэвхүүдийн мэдээлэл.
    """
    pending  = db.execute("SELECT * FROM articles WHERE status='pending'  ORDER BY submitted_at DESC").fetchall()
    reviewed = db.execute("SELECT * FROM articles WHERE status='reviewed' ORDER BY submitted_at DESC").fetchall()
    rejected = db.execute("""
        SELECT a.*, (
            SELECT comment FROM review_log r
            WHERE r.article_id=a.id AND r.status='rejected'
            ORDER BY r.created_at DESC LIMIT 1
        ) AS reject_reason
        FROM articles a WHERE a.status='rejected' ORDER BY a.submitted_at DESC
    """).fetchall()
    revision = db.execute("""
        SELECT a.*, (
            SELECT comment FROM review_log r
            WHERE r.article_id=a.id AND r.status='revision'
            ORDER BY r.created_at DESC LIMIT 1
        ) AS revision_comment
        FROM articles a WHERE a.status='revision' ORDER BY a.submitted_at DESC
    """).fetchall()
    published = db.execute(
        "SELECT * FROM articles WHERE status='published' ORDER BY published_at DESC, submitted_at DESC LIMIT 100"
    ).fetchall()
    all_arts = db.execute("SELECT * FROM articles ORDER BY year DESC, volume DESC, submitted_at DESC").fetchall()
    users    = db.execute("SELECT * FROM users ORDER BY created_at DESC").fetchall()
    pending_authors = db.execute(
        "SELECT * FROM users WHERE role='author' AND is_verified=0 ORDER BY created_at DESC"
    ).fetchall()
    stats = {
        "pending":   db.execute("SELECT COUNT(*) FROM articles WHERE status='pending'").fetchone()[0],
        "reviewed":  db.execute("SELECT COUNT(*) FROM articles WHERE status='reviewed'").fetchone()[0],
        "published": db.execute("SELECT COUNT(*) FROM articles WHERE status='published'").fetchone()[0],
        "rejected":  db.execute("SELECT COUNT(*) FROM articles WHERE status='rejected'").fetchone()[0],
        "revision":  db.execute("SELECT COUNT(*) FROM articles WHERE status='revision'").fetchone()[0],
        "users":     db.execute("SELECT COUNT(*) FROM users").fetchone()[0],
    }
    # Сүүлийн идэвхүүд
    r_users = db.execute("SELECT full_name, created_at FROM users ORDER BY created_at DESC LIMIT 5").fetchall()
    r_arts  = db.execute("SELECT title_mn, submitted_at FROM articles ORDER BY submitted_at DESC LIMIT 5").fetchall()
    r_dls   = db.execute("""
        SELECT u.full_name, a.title_mn, d.downloaded_at
        FROM user_article_downloads d
        JOIN users u ON d.user_id=u.id
        JOIN articles a ON d.article_id=a.id
        ORDER BY d.downloaded_at DESC LIMIT 5
    """).fetchall()
    r_views = db.execute("""
        SELECT u.full_name, a.title_mn, v.viewed_at
        FROM user_article_views v
        JOIN users u ON v.user_id=u.id
        JOIN articles a ON v.article_id=a.id
        ORDER BY v.viewed_at DESC LIMIT 5
    """).fetchall()
    activity_log = db.execute(
        "SELECT * FROM site_activity_log ORDER BY created_at DESC LIMIT 50"
    ).fetchall()
    return render(request, "admin.html", {
        "pending": pending, "reviewed": reviewed, "rejected": rejected, "revision": revision,
        "published": published,
        "articles": all_arts, "users": users, "pending_authors": pending_authors, "stats": stats,
        "recent_users": r_users, "recent_articles": r_arts,
        "recent_downloads": r_dls, "recent_views": r_views,
        "activity_log": activity_log,
    }, db)


@admin_router.api_route("/article/{article_id}/{action}", methods=["GET", "POST"])
async def admin_action(
    article_id: int, action: str,
    request: Request, db: DB, user: AdminUser,
):
    """
    GET/POST /admin/article/{id}/{action} — Нийтлэлд үйлдэл хийнэ.
    action утгууд:
      - publish: Нийтлэнэ (зохиогчид мэдэгдэл илгээнэ)
      - reject:  Татгалзана (тайлбар оруулж, зохиогчид мэдэгдэнэ)
      - review:  Шинжилгээ хийнэ (шаардлага хангасан эсэхийг тэмдэглэнэ)
      - delete:  Устгана (PDF файлыг ч устгана)
    """
    if action == "publish":
        db.execute(
            "UPDATE articles SET status='published', published_at=datetime('now') WHERE id=?",
            (article_id,),
        )
        a = db.execute("SELECT author_id, title_mn FROM articles WHERE id=?", (article_id,)).fetchone()
        if a and a["author_id"]:
            msg = f"Таны өгүүлэл '{a['title_mn']}' нийтлэгдлээ."
            notify_user(a["author_id"], msg, db)
            asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
        log_activity("article_published", user["id"], user["full_name"], article_id,
                     f"Өгүүлэл нийтлэгдлээ: '{a['title_mn'] if a else article_id}'", db)
        flash(request, "Өгүүлэл нийтлэгдлээ.", "success")

    elif action == "reject":
        if request.method == "POST":
            form    = await request.form()
            comment = form.get("comment", "").strip()
            a = db.execute("SELECT author_id, title_mn FROM articles WHERE id=?", (article_id,)).fetchone()
            db.execute("UPDATE articles SET status='rejected' WHERE id=?", (article_id,))
            db.execute(
                "INSERT INTO review_log (article_id,reviewer_id,status,comment) VALUES(?,?,'rejected',?)",
                (article_id, user["id"], comment),
            )
            if a and a["author_id"]:
                msg = f"Таны өгүүлэл '{a['title_mn']}' татгалзагдлаа. Шалтгаан: {comment}"
                notify_user(a["author_id"], msg, db)
                asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
            log_activity("article_rejected", user["id"], user["full_name"], article_id,
                         f"Өгүүлэл татгалзагдлаа: '{a['title_mn'] if a else article_id}'", db)
            flash(request, "Өгүүлэл татгалзав.", "error")
        else:
            a = db.execute("SELECT * FROM articles WHERE id=?", (article_id,)).fetchone()
            return render(request, "admin_review.html", {"article": a, "action": "reject"}, db)

    elif action == "review":
        if request.method == "POST":
            form    = await request.form()
            verdict = form.get("_verdict", "").strip()   # accept | revise | reject
            comment = form.get("comment", "").strip()
            a = db.execute("SELECT author_id, title_mn FROM articles WHERE id=?", (article_id,)).fetchone()
            title = a["title_mn"][:60] if a else ""

            if verdict == "accept":
                db.execute("UPDATE articles SET status='reviewed' WHERE id=?", (article_id,))
                db.execute(
                    "INSERT INTO review_log (article_id,reviewer_id,status,comment) VALUES(?,?,'reviewed',?)",
                    (article_id, user["id"], comment),
                )
                if a and a["author_id"]:
                    msg = f"Таны '{title}' өгүүлэл шинжилгээгээр зөвшөөрөгдлөө. Удахгүй нийтлэгдэх болно."
                    notify_user(a["author_id"], msg, db)
                    asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
                log_activity("article_reviewed", user["id"], user["full_name"], article_id,
                             f"Өгүүлэл шинжлэгдлээ: '{title}'", db)
                flash(request, "Өгүүлэл зөвшөөрөгдөж шинжлэгдсэн хэсэгт шилжлээ.", "success")
                db.commit()
                return RedirectResponse(url="/admin#reviewed", status_code=status.HTTP_302_FOUND)

            elif verdict == "revise":
                db.execute("UPDATE articles SET status='revision' WHERE id=?", (article_id,))
                db.execute(
                    "INSERT INTO review_log (article_id,reviewer_id,status,comment) VALUES(?,?,'revision',?)",
                    (article_id, user["id"], comment),
                )
                if a and a["author_id"]:
                    msg = f"Таны '{title}' өгүүлэлд засвар хийлгэх хүсэлт ирлээ. Тайлбар: {comment}"
                    notify_user(a["author_id"], msg, db)
                    asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
                flash(request, "Засварлах хүсэлт зохиогчид илгээгдлээ.", "success")
                db.commit()
                return RedirectResponse(url="/admin#revision", status_code=status.HTTP_302_FOUND)

            elif verdict == "reject":
                db.execute("UPDATE articles SET status='rejected' WHERE id=?", (article_id,))
                db.execute(
                    "INSERT INTO review_log (article_id,reviewer_id,status,comment) VALUES(?,?,'rejected',?)",
                    (article_id, user["id"], comment),
                )
                if a and a["author_id"]:
                    msg = f"Таны '{title}' өгүүлэл татгалзагдлаа. Шалтгаан: {comment}"
                    notify_user(a["author_id"], msg, db)
                    asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
                flash(request, "Өгүүлэл татгалзагдлаа.", "error")
                db.commit()
                return RedirectResponse(url="/admin#rejected", status_code=status.HTTP_302_FOUND)

            else:
                flash(request, "Шийдвэр сонгоогүй байна.", "error")
        else:
            a = db.execute("SELECT * FROM articles WHERE id=?", (article_id,)).fetchone()
            return render(request, "admin_review.html", {"article": a, "action": "review"}, db)

    elif action == "revision":
        if request.method == "POST":
            form    = await request.form()
            comment = form.get("comment", "").strip()
            a = db.execute("SELECT author_id, title_mn FROM articles WHERE id=?", (article_id,)).fetchone()
            db.execute("UPDATE articles SET status='revision' WHERE id=?", (article_id,))
            db.execute(
                "INSERT INTO review_log (article_id,reviewer_id,status,comment) VALUES(?,?,'revision',?)",
                (article_id, user["id"], comment),
            )
            if a and a["author_id"]:
                msg = f"Таны өгүүлэл '{a['title_mn']}' засвар шаардлагатай байна. Тайлбар: {comment}"
                notify_user(a["author_id"], msg, db)
                asyncio.create_task(_push_event(a["author_id"], {"type": "notification", "message": msg}))
            log_activity("article_revision", user["id"], user["full_name"], article_id,
                         f"Засвар шаардлагатай: '{a['title_mn'] if a else article_id}'", db)
            flash(request, "Засварлах хүсэлт зохиогчид илгээгдлээ.", "success")

    elif action == "delete":
        # PDF файлыг серверээс устгана
        a = db.execute("SELECT filename FROM articles WHERE id=?", (article_id,)).fetchone()
        if a and a["filename"]:
            fp = os.path.join(UPLOAD_FOLDER, a["filename"])
            if os.path.exists(fp):
                os.remove(fp)
        db.execute("DELETE FROM articles WHERE id=?", (article_id,))
        flash(request, "Өгүүлэл устгагдлаа.", "success")

    db.commit()
    return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)


@admin_router.get("/article/{article_id}/reextract")
async def admin_reextract(article_id: int, request: Request, db: DB, user: AdminUser):
    """GET /admin/article/{id}/reextract — PDF-ийн хэсгүүдийг дахин задлана."""
    a = db.execute("SELECT filename FROM articles WHERE id=?", (article_id,)).fetchone()
    if not a or not a["filename"]:
        flash(request, "PDF файл олдсонгүй.", "error")
        return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)
    pdf_path = os.path.join(UPLOAD_FOLDER, a["filename"])
    extracted = extract_pdf_sections(pdf_path)
    db.execute(
        """UPDATE articles SET intro=?,methodology=?,results_text=?,conclusion=?,pages=?,doi=?
           WHERE id=?""",
        (extracted.get("intro",""), extracted.get("methodology",""),
         extracted.get("results_text",""), extracted.get("conclusion",""),
         extracted.get("pages",""), extracted.get("doi",""), article_id),
    )
    db.commit()
    flash(request, "PDF-ийн агуулга амжилттай задлагдлаа.", "success")
    return RedirectResponse(url=f"/admin", status_code=status.HTTP_302_FOUND)


@admin_router.post("/articles/delete-all")
async def admin_delete_all_articles(request: Request, db: DB, user: AdminUser):
    """POST /admin/articles/delete-all — Бүх нийтлэл болон PDF файлуудыг устгана."""
    rows = db.execute("SELECT filename FROM articles").fetchall()
    for r in rows:
        if r["filename"]:
            fp = os.path.join(UPLOAD_FOLDER, r["filename"])
            if os.path.exists(fp):
                try:
                    os.remove(fp)
                except Exception:
                    pass
    db.execute("DELETE FROM articles")
    db.commit()
    flash(request, "Бүх нийтлэл устгагдлаа.", "success")
    return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)


@admin_router.post("/articles/delete-status/{status_name}")
async def admin_delete_by_status(status_name: str, request: Request, db: DB, user: AdminUser):
    allowed = {'pending', 'reviewed', 'published', 'revision', 'rejected'}
    if status_name not in allowed:
        flash(request, "Буруу хэсэг.", "error")
        return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)
    rows = db.execute("SELECT filename FROM articles WHERE status=?", (status_name,)).fetchall()
    for r in rows:
        if r["filename"]:
            fp = os.path.join(UPLOAD_FOLDER, r["filename"])
            if os.path.exists(fp):
                try:
                    os.remove(fp)
                except Exception:
                    pass
    count = db.execute("SELECT COUNT(*) FROM articles WHERE status=?", (status_name,)).fetchone()[0]
    db.execute("DELETE FROM articles WHERE status=?", (status_name,))
    db.commit()
    labels = {'pending':'хүлээгдэж буй','reviewed':'шинжлэгдсэн','published':'нийтлэгдсэн','revision':'засварт буй','rejected':'татгалзагдсан'}
    flash(request, f"{count} {labels.get(status_name, status_name)} нийтлэл устгагдлаа.", "success")
    return RedirectResponse(url=f"/admin#{status_name}", status_code=status.HTTP_302_FOUND)


@admin_router.get("/article/{article_id}/unpublish")
async def admin_unpublish(article_id: int, request: Request, db: DB, user: AdminUser):
    """GET /admin/article/{id}/unpublish — Нийтлэгдсэн нийтлэлийг 'pending' болгоно."""
    db.execute("UPDATE articles SET status='pending' WHERE id=?", (article_id,))
    db.commit()
    flash(request, "Нийтлэл нийтлэлтээс хасагдлаа.", "success")
    return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)


@admin_router.get("/user/{user_id}")
async def admin_user_profile(user_id: int, request: Request, db: DB, user: AdminUser):
    """GET /admin/user/{id} — Хэрэглэгчийн профайлыг харна."""
    u = db.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
    if not u:
        flash(request, "Хэрэглэгч олдсонгүй.", "error")
        return RedirectResponse(url="/admin#users", status_code=status.HTTP_302_FOUND)
    articles = db.execute(
        "SELECT * FROM articles WHERE author_id=? ORDER BY submitted_at DESC", (user_id,)
    ).fetchall()
    art_stats = {
        "total":     len(articles),
        "published": sum(1 for a in articles if a["status"] == "published"),
        "pending":   sum(1 for a in articles if a["status"] == "pending"),
        "reviewed":  sum(1 for a in articles if a["status"] == "reviewed"),
        "revision":  sum(1 for a in articles if a["status"] == "revision"),
        "rejected":  sum(1 for a in articles if a["status"] == "rejected"),
        "views":     sum(a["views"] or 0 for a in articles),
        "downloads": sum(a["downloads"] or 0 for a in articles),
    }
    read_count = db.execute(
        "SELECT COUNT(*) FROM user_article_views WHERE user_id=?", (user_id,)
    ).fetchone()[0]
    dl_count = db.execute(
        "SELECT COUNT(*) FROM user_article_downloads WHERE user_id=?", (user_id,)
    ).fetchone()[0]
    notif_count = db.execute(
        "SELECT COUNT(*) FROM notifications WHERE user_id=?", (user_id,)
    ).fetchone()[0]
    recent_activity = db.execute("""
        SELECT 'view' AS type, a.title_mn, v.viewed_at AS at
        FROM user_article_views v JOIN articles a ON v.article_id=a.id
        WHERE v.user_id=?
        UNION ALL
        SELECT 'download', a.title_mn, d.downloaded_at
        FROM user_article_downloads d JOIN articles a ON d.article_id=a.id
        WHERE d.user_id=?
        ORDER BY at DESC LIMIT 10
    """, (user_id, user_id)).fetchall()
    return render(request, "admin_user.html", {
        "u": u, "articles": articles, "art_stats": art_stats,
        "read_count": read_count, "dl_count": dl_count,
        "notif_count": notif_count, "recent_activity": recent_activity,
    }, db)


@admin_router.post("/user/{user_id}/change-role")
async def admin_change_role(user_id: int, request: Request, db: DB, user: AdminUser):
    """POST /admin/user/{id}/change-role — Хэрэглэгчийн эрхийг өөрчилнэ."""
    if user_id == user["id"]:
        flash(request, "Өөрийнхөө эрхийг өөрчлөх боломжгүй.", "error")
        return RedirectResponse(url=f"/admin/user/{user_id}", status_code=status.HTTP_302_FOUND)
    form = await request.form()
    new_role = form.get("role", "").strip()
    if new_role not in ("reader", "author", "admin"):
        flash(request, "Буруу эрх.", "error")
        return RedirectResponse(url=f"/admin/user/{user_id}", status_code=status.HTTP_302_FOUND)
    db.execute("UPDATE users SET role=?, is_verified=1 WHERE id=?", (new_role, user_id))
    db.commit()
    u = db.execute("SELECT full_name FROM users WHERE id=?", (user_id,)).fetchone()
    role_mn = {"reader": "Уншигч", "author": "Зохиогч", "admin": "Админ"}.get(new_role, new_role)
    flash(request, f"{u['full_name']}-ийн эрх '{role_mn}' болж өөрчлөгдлөө.", "success")
    return RedirectResponse(url=f"/admin/user/{user_id}", status_code=status.HTTP_302_FOUND)


@admin_router.post("/user/{user_id}/send-notification")
async def admin_send_notification(user_id: int, request: Request, db: DB, user: AdminUser):
    """POST /admin/user/{id}/send-notification — Хэрэглэгчид мэдэгдэл илгээнэ."""
    form = await request.form()
    message = form.get("message", "").strip()
    if not message:
        flash(request, "Мэдэгдлийн текст хоосон байна.", "error")
        return RedirectResponse(url=f"/admin/user/{user_id}", status_code=status.HTTP_302_FOUND)
    notify_user(user_id, message, db)
    asyncio.create_task(_push_event(user_id, {"type": "notification", "message": message}))
    flash(request, "Мэдэгдэл амжилттай илгээгдлээ.", "success")
    return RedirectResponse(url=f"/admin/user/{user_id}", status_code=status.HTTP_302_FOUND)


@admin_router.get("/user/{user_id}/delete")
async def admin_delete_user(user_id: int, request: Request, db: DB, user: AdminUser):
    """GET /admin/user/{id}/delete — Хэрэглэгчийг устгана (өөрийгөө устгах боломжгүй)."""
    if user_id == user["id"]:
        flash(request, "Өөрийгөө устгах боломжгүй.", "error")
        return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)
    db.execute("DELETE FROM users WHERE id=?", (user_id,))
    db.commit()
    flash(request, "Хэрэглэгч устгагдлаа.", "success")
    return RedirectResponse(url="/admin", status_code=status.HTTP_302_FOUND)


@admin_router.post("/user/{user_id}/verify")
async def admin_verify_author(user_id: int, request: Request, db: DB, user: AdminUser):
    """POST /admin/user/{id}/verify — Шинэ зохиогчийг баталгаажуулна."""
    db.execute("UPDATE users SET is_verified=1 WHERE id=?", (user_id,))
    db.commit()
    u = db.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
    if u:
        msg = "Таны зохиогч бүртгэл баталгаажлаа. Одоо бүтээл илгээх боломжтой."
        notify_user(u["id"], msg, db)
        asyncio.create_task(_push_event(u["id"], {"type": "notification", "message": msg}))
    flash(request, "Зохиогч баталгаажлаа.", "success")
    return RedirectResponse(url="/admin#new-authors", status_code=status.HTTP_302_FOUND)


@admin_router.post("/user/{user_id}/reject-author")
async def admin_reject_author(user_id: int, request: Request, db: DB, user: AdminUser):
    """POST /admin/user/{id}/reject-author — Зохиогч болохыг татгалзаж уншигч болгоно."""
    db.execute("UPDATE users SET role='reader', is_verified=1 WHERE id=?", (user_id,))
    db.commit()
    flash(request, "Зохиогч болохыг татгалзлаа. Уншигч болгов.", "success")
    return RedirectResponse(url="/admin#new-authors", status_code=status.HTTP_302_FOUND)


# ══════════════════════════════════════════════════════════════════════
# JSON API — Гадаад системд өгөгдөл дамжуулах
# ══════════════════════════════════════════════════════════════════════
@api_router.get("/search")
async def api_search(db: DB, q: str = ""):
    """
    GET /api/search?q= — JSON хэлбэрт хайлтын үр дүн буцаана.
    q хоосон бол сүүлийн 10 нийтлэгдсэн өгүүлэл буцаана.
    """
    if not q:
        arts = db.execute(
            "SELECT id,title_mn,title_en,author_name,year,volume,category "
            "FROM articles WHERE status='published' ORDER BY submitted_at DESC LIMIT 10"
        ).fetchall()
    else:
        arts = db.execute("""
            SELECT id,title_mn,title_en,author_name,year,volume,category
            FROM articles WHERE status='published' AND
            (title_mn LIKE ? OR title_en LIKE ? OR author_name LIKE ? OR keywords LIKE ?)
            ORDER BY submitted_at DESC LIMIT 20
        """, [f"%{q}%"] * 4).fetchall()
    return [dict(a) for a in arts]


@api_router.get("/stats")
async def api_stats(db: DB):
    """GET /api/stats — Нийт статистик тоог JSON хэлбэрт буцаана."""
    return {
        "articles":  db.execute("SELECT COUNT(*) FROM articles WHERE status='published'").fetchone()[0],
        "issues":    db.execute("SELECT COUNT(*) FROM issues").fetchone()[0],
        "users":     db.execute("SELECT COUNT(*) FROM users").fetchone()[0],
        "downloads": db.execute("SELECT COALESCE(SUM(downloads),0) FROM articles").fetchone()[0],
    }


@api_router.post("/extract-pdf-meta")
async def api_extract_pdf_meta(user: LoggedInUser, pdf_file: UploadFile = File(...)):
    """
    POST /api/extract-pdf-meta — PDF файлын мета мэдээллийг задлана.
    Submit маягтанд автоматаар талбар дүүргэхэд ашиглана.
    """
    if not pdf_file.filename or not allowed_file(pdf_file.filename):
        return JSONResponse({"error": "PDF файл оруулна уу."}, status_code=400)
    import tempfile
    content = await pdf_file.read()
    tmp_fd, tmp_path = tempfile.mkstemp(suffix=".pdf")
    try:
        os.write(tmp_fd, content)
        os.close(tmp_fd)
        meta = extract_pdf_meta(tmp_path)
    except Exception as e:
        print(f"[API extract error] {e}")
        meta = {}
    finally:
        try: os.remove(tmp_path)
        except Exception: pass
    return JSONResponse(meta)


# ══════════════════════════════════════════════════════════════════════
# ROUTER БҮРТГЭЛ — Бүх router-уудыг үндсэн app-д холбоно
# ══════════════════════════════════════════════════════════════════════
app.include_router(auth_router)
app.include_router(page_router)
app.include_router(profile_router)
app.include_router(admin_router)
app.include_router(api_router)


# ══════════════════════════════════════════════════════════════════════
# ШУУД АЖИЛЛУУЛАХ — python app.py
# ══════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import socket, uvicorn
    # Орон нутгийн IP хаягийг тодорхойлно
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
    except Exception:
        local_ip = "127.0.0.1"
    print("\n" + "=" * 60)
    print(f"  UBKHIS.TSATS  ->  http://127.0.0.1:5000")
    print(f"  Сүлжээнд      ->  http://{local_ip}:5000")
    print(f"  Админ:    admin@tsats.mn / admin123")
    print(f"  Зохиогч:  Admin@123 / 123")
    print(f"  Уншигч:   user@123 / 123")
    print("=" * 60 + "\n")
    uvicorn.run("app:app", host="0.0.0.0", port=5000, reload=True)
