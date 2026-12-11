"""Сваля публикуваните съдебни актове на съдилищата от courts.json.

Обхожда сайтовете на съдилищата седмица по седмица, от най-новото назад до 2021 г.
За всеки акт с файл сваля файла от ЕПЕП, извлича текста и го пази заедно с
данните за делото (съд, вид и номер на делото, съдия-докладчик, вид акт, дата).

Данните се пазят в data/<съд>/<година на акта>/*.jsonl.gz (по един файл на пускане),
а до кои седмици е стигнало обхождането - в state/<съд>.json.
"""
import datetime as dt
import gzip
import io
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import requests
from bs4 import BeautifulSoup

# Съдилищата са в courts.json: {"os_sofia": "https://sofia-os.justice.bg/bg/12615", ...}
_CF = Path(__file__).resolve().parent / "courts.json"
COURTS = json.loads(_CF.read_text(encoding="utf-8")) if _CF.exists() else {}
START_LIMIT = dt.date(2021, 1, 1)      # докъде назад (по-старите - от dela.bg, court-archive-dela)
UPDATE_WEEKS = 4                         # след като стигне 2021 г., всеки път преглежда последните 4 седмици
PAUSE = float(os.environ.get("PAUSE", "1.0"))          # секунди между заявките
JITTER = float(os.environ.get("JITTER", "0.0"))        # плюс случайни 0..JITTER секунди
MAX_MINUTES = float(os.environ.get("MAX_MINUTES", "320"))
COMMIT_EVERY = 30 * 60                   # междинно записване в GitHub на всеки 30 минути
FAIL_LIMIT = 10                          # след толкова поредни отказа на сървъра - пауза
RETRY_FIRST = 2 * 60                     # първа пауза 2 минути и проба
RETRY_NEXT = 10 * 60                     # после на 10 минути, докато сървърът тръгне
FAILS = 0
STOP = False                             # сървърът отказва до края на времето - пускането спира
PAUSED_MIN = 0                           # минути пауза в това пускане (>0 -> пускането завършва като неуспешно)
ACT_KINDS = ["5001", "5002", "5003", "5004", "5005", "5006"]

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
STATE = ROOT / "state"
RUN_ID = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
T0 = time.time()
LAST_COMMIT = time.time()

S = requests.Session()
S.headers["User-Agent"] = "court-archive (archive of published court acts)"


def log(*a):
    print(*a, flush=True)


def time_left():
    return MAX_MINUTES * 60 - (time.time() - T0)


def bg(d):
    return d.strftime("%d.%m.%Y")


# ---------- имейл при пауза (Gmail; данните са в secrets на хранилището) ----------
LAST_MAIL = 0.0


def send_alert(subject, body, force=False):
    """Праща имейл; най-много един на час, освен ако force."""
    global LAST_MAIL
    sender = os.environ.get("MAIL_FROM", "")
    to = os.environ.get("MAIL_TO", "")
    pw = os.environ.get("GMAIL_APP_PASSWORD", "")
    if not (sender and to and pw):
        log("  (няма данни за имейл - не пращам)")
        return
    if not force and time.time() - LAST_MAIL < 3600:
        return
    try:
        import smtplib
        from email.mime.text import MIMEText
        repo = os.environ.get("GITHUB_REPOSITORY", "архив")
        run = os.environ.get("GITHUB_RUN_ID", "")
        link = f"https://github.com/{repo}/actions/runs/{run}" if run else ""
        msg = MIMEText(f"{body}\n\nХранилище: {repo}\n{link}\n", "plain", "utf-8")
        msg["Subject"] = subject
        msg["From"] = sender
        msg["To"] = to
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=60) as smtp:
            smtp.login(sender, pw)
            smtp.send_message(msg)
        LAST_MAIL = time.time()
        log("  изпратен имейл:", subject)
    except Exception as e:  # noqa
        log("  имейлът не тръгна:", e)


# ---------- защита: сървърът отказва ----------

def server_ok(ok, url):
    """Брои поредните откази (грешка или мрежов проблем). След FAIL_LIMIT - пауза и проба."""
    global FAILS
    if STOP:
        return
    if ok:
        FAILS = 0
        return
    FAILS += 1
    if FAILS >= FAIL_LIMIT:
        wait_server(url)


def wait_server(url):
    """Пауза 2 минути и проба; ако пак отказва - на 10 минути, докато тръгне или свърши времето."""
    global FAILS, PAUSED_MIN, STOP
    log(f"ПАУЗА: {FAILS} поредни отказа на сървъра")
    send_alert(f"Архив: ПАУЗА - {', '.join(COURTS)} - сървърът отказва",
               f"{FAILS} поредни отказа от {url.split('/')[2]}.\n"
               f"Скриптът чака 2 минути, после пробва на всеки 10 минути, докато сървърът тръгне.")
    try:
        save_all_states()
        git_commit(f"ПАУЗА - сървърът отказва {RUN_ID}")
    except Exception as e:  # noqa
        log("  не успях да запиша:", e)
    wait = RETRY_FIRST
    while time_left() > wait + 300:
        log(f"  пауза {wait // 60} минути и проба")
        time.sleep(wait)
        PAUSED_MIN += wait // 60
        try:
            r = S.get(url, timeout=120)
            good = r.status_code == 200 and bool(r.content)
        except requests.RequestException:
            good = False
        if good:
            log(f"  сървърът пак отговаря (пауза общо {PAUSED_MIN} мин) - продължавам")
            FAILS = 0
            return
        wait = RETRY_NEXT
    log("  сървърът още отказва, а времето свършва - спирам; седмицата остава за следващото пускане")
    STOP = True
    send_alert(f"Архив: СПРЯ - {', '.join(COURTS)} - сървърът още отказва",
               f"Сървърът отказва вече {PAUSED_MIN} минути и времето на пускането свърши.\n"
               f"Следващото пускане по график ще продължи оттам.", force=True)


# ---------- списък с актове ----------

def fetch_list(base, d1, d2, kind=""):
    url = (f"{base}?from={bg(d1)}&to={bg(d2)}&actkindcode={kind}"
           f"&casenumber=&caseyear=&casetype=")
    for attempt in range(3):
        try:
            r = S.get(url, timeout=120)
            time.sleep(PAUSE + random.uniform(0, JITTER))
            if r.status_code == 200 and "Fatal error" not in r.text:
                server_ok(True, url)
                return parse_list(r.text)
            log(f"  грешка {r.status_code} / Fatal: {bg(d1)}-{bg(d2)} вид {kind or 'всички'}")
            if r.status_code != 200:          # Fatal error при голям списък не е отказ - делим по дни
                server_ok(False, url)
            return None
        except requests.RequestException as e:
            log("  мрежова грешка:", e)
            time.sleep(10 * (attempt + 1))
    server_ok(False, url)
    return None


def parse_list(html):
    soup = BeautifulSoup(html, "html.parser")
    out = []
    for tr in soup.select("table tr.table-data"):
        td = tr.find_all("td")
        if len(td) < 9:
            continue
        file_a = td[8].find("a", href=re.compile("getactpublicfile"))
        if not file_a:
            continue
        mot_a = td[9].find("a", href=re.compile("getactpublicfile")) if len(td) > 9 else None
        num = td[2].get_text(" ", strip=True)
        m = re.match(r"(\d+)\s*/\s*(\d{4})", num)
        out.append({
            "case_kind": td[1].get_text(" ", strip=True),
            "case_no": m.group(1) if m else num,
            "case_year": m.group(2) if m else "",
            "claimant": td[3].get_text(" ", strip=True),
            "defendant": td[4].get_text(" ", strip=True),
            "judge": td[5].get_text(" ", strip=True),
            "act_kind": td[6].get_text(" ", strip=True),
            "act_date": td[7].get_text(" ", strip=True),
            "guid": guid_of(file_a["href"]),
            "motives_guid": guid_of(mot_a["href"]) if mot_a else "",
        })
    return out


def guid_of(href):
    m = re.search(r"guid=([0-9a-fA-F-]+)", href)
    return m.group(1).lower() if m else href


def list_period(base, d1, d2):
    """Седмица; ако сървърът гръмне - по дни; ако и денят гръмне - по вид акт."""
    rows = fetch_list(base, d1, d2)
    if rows is not None:
        return rows
    rows = []
    day = d1
    while day <= d2:
        r = fetch_list(base, day, day)
        if r is None:
            for k in ACT_KINDS:
                rk = fetch_list(base, day, day, k)
                if rk is None:
                    note_failed(base, day, k)
                else:
                    rows += rk
        else:
            rows += r
        day += dt.timedelta(days=1)
    return rows


def note_failed(base, day, kind):
    STATE.mkdir(exist_ok=True)
    with open(STATE / "failed.txt", "a", encoding="utf-8") as f:
        f.write(f"{base}\t{bg(day)}\t{kind}\n")


# ---------- сваляне и текст ----------

def is_blank(data):
    """Празен файл: 0 байта или HTML само със скрипта на сървъра (f5_cspm), без текст."""
    if len(data) > 5000:
        return False
    return not re.sub(rb"(?is)<script.*?</script>", b"", data).strip()


def download(guid):
    url = f"https://ecase.justice.bg/act/getactpublicfile?guid={guid}"
    for attempt in range(3):
        try:
            r = S.get(url, timeout=120)
            time.sleep(PAUSE + random.uniform(0, JITTER))
            if r.status_code == 200 and r.content and not is_blank(r.content):
                server_ok(True, url)
                return r.content, r.headers.get("Content-Type", "")
            if r.status_code == 200:          # сървърът отговаря, но файлът е празен - не е отказ
                server_ok(True, url)
                log(f"  файл {guid}: празен")
                return b"", ""
            log(f"  файл {guid}: {r.status_code}")
            server_ok(False, url)
            return None, ""
        except requests.RequestException as e:
            log("  мрежова грешка:", e)
            time.sleep(10 * (attempt + 1))
    server_ok(False, url)
    return None, ""


def decode_bytes(data):
    """Разпознава кодировката: UTF-16 (с или без BOM), UTF-8, иначе cp1251."""
    if data[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return data.decode("utf-16", errors="replace")
    if len(data) > 4 and b"\x00" in data[:400]:
        enc = "utf-16-be" if data[0] == 0 else "utf-16-le"
        return data.decode(enc, errors="replace")
    if data[:3] == b"\xef\xbb\xbf":
        data = data[3:]
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return data.decode("cp1251", errors="replace")


def html_text(txt):
    soup = BeautifulSoup(txt, "html.parser")
    for t in soup(["style", "script", "head"]):
        t.decompose()
    out = soup.get_text("\n")
    out = re.sub(r"[ \t\xa0]+", " ", out)
    return re.sub(r"\n\s*\n+", "\n\n", out).strip()


def to_text(data):
    head = data[:8]
    try:
        if head.startswith(b"%PDF"):
            return "pdf", run_tool(["pdftotext", "-enc", "UTF-8", "{f}", "-"], data, ".pdf")
        if head.startswith(b"PK"):
            return "docx", docx_text(data)
        if head.startswith(b"\xd0\xcf\x11\xe0"):
            return "doc", run_tool(["antiword", "-m", "UTF-8.txt", "{f}"], data, ".doc")
        if head.lstrip().startswith(b"{\\rtf"):
            from striprtf.striprtf import rtf_to_text
            return "rtf", rtf_to_text(data.decode("cp1251", errors="ignore"))
        txt = decode_bytes(data)
        if "<html" in txt[:2000].lower() or "<body" in txt[:5000].lower() or "<style" in txt[:2000].lower():
            return "html", html_text(txt)
        return "txt", txt
    except Exception as e:  # noqa
        return "error", f"[грешка при извличане: {e}]"


def run_tool(cmd, data, suffix):
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as t:
        t.write(data)
        path = t.name
    try:
        p = subprocess.run([c.replace("{f}", path) for c in cmd],
                           capture_output=True, timeout=120)
        return p.stdout.decode("utf-8", errors="ignore")
    finally:
        os.unlink(path)


def docx_text(data):
    z = zipfile.ZipFile(io.BytesIO(data))
    xml = z.read("word/document.xml").decode("utf-8", errors="ignore")
    xml = re.sub(r"</w:p>", "\n", xml)
    xml = re.sub(r"<w:tab/>", "\t", xml)
    txt = re.sub(r"<[^>]+>", "", xml)
    return BeautifulSoup(txt, "html.parser").get_text()


def clean(t):
    t = t.replace("\r", "")
    t = re.sub(r"[ \t]+\n", "\n", t)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t.strip()


# ---------- съхранение ----------

class Store:
    def __init__(self, court):
        self.court = court
        self.dir = DATA / court
        self.done = set()
        for ids in self.dir.glob("*/*.ids"):
            self.done.update(ids.read_text().split())
        self.files = {}
        log(f"{court}: вече свалени {len(self.done)} акта")

    def add(self, rec):
        year = rec["act_date"][-4:] if re.search(r"\d{4}$", rec["act_date"]) else "unknown"
        key = year
        if key not in self.files:
            d = self.dir / year
            d.mkdir(parents=True, exist_ok=True)
            base = d / f"{RUN_ID}"
            self.files[key] = (gzip.open(f"{base}.jsonl.gz", "at", encoding="utf-8"),
                               open(f"{base}.ids", "a"))
        gz, ids = self.files[key]
        gz.write(json.dumps(rec, ensure_ascii=False) + "\n")
        ids.write(rec["guid"] + "\n")
        self.done.add(rec["guid"])

    def flush(self):
        for gz, ids in self.files.values():
            gz.close()
            ids.close()
        self.files = {}


def load_state(court):
    p = STATE / f"{court}.json"
    if p.exists():
        return json.loads(p.read_text())
    today = dt.date.today()
    end = today + dt.timedelta(days=(6 - today.weekday()))   # неделя на текущата седмица
    return {"cursor": end.isoformat(), "backfill_done": False, "text_ver": TEXT_VER}


def save_state(court, st):
    STATE.mkdir(exist_ok=True)
    (STATE / f"{court}.json").write_text(json.dumps(st, ensure_ascii=False, indent=1))


def git_commit(msg):
    global LAST_COMMIT
    for s in STORES.values():
        s.flush()
    push_safe(["data", "state"], msg)
    LAST_COMMIT = time.time()


def push_safe(paths, msg):
    """Записва в GitHub; ако друг скрипт е записал междувременно, първо взима неговите промени."""
    subprocess.run(["git", "add", "-A", *paths], cwd=ROOT)
    if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=ROOT).returncode == 0:
        return
    subprocess.run(["git", "commit", "-q", "-m", msg], cwd=ROOT)
    for i in range(6):
        subprocess.run(["git", "pull", "-q", "--rebase", "-X", "theirs"], cwd=ROOT)
        if subprocess.run(["git", "push", "-q"], cwd=ROOT).returncode == 0:
            return
        time.sleep(10 * (i + 1))
    log("ВНИМАНИЕ: не успях да запиша в GitHub")


# ---------- основен цикъл ----------

def process_week(court, base, store, d1, d2):
    rows = list_period(base, d1, d2)
    new = [r for r in rows if r["guid"] not in store.done]
    log(f"{court} {bg(d1)}-{bg(d2)}: с файл {len(rows)}, нови {len(new)}")
    missed = []
    for r in new:
        if time_left() < 300 or STOP:
            return False
        if not fetch_act(court, store, r):
            missed.append(r)
    if STOP:
        return False
    if missed:                                   # досваляне на неуспелите от седмицата
        got = sum(1 for r in missed if time_left() > 300 and fetch_act(court, store, r))
        log(f"  досвалени {got} от {len(missed)} неуспели")
    return True


def fetch_act(court, store, r):
    data, ctype = download(r["guid"])
    if data is None:
        return False
    if not data:                                 # празен файл в ЕПЕП - в state/empty.txt (досваля се от dela.bg)
        STATE.mkdir(exist_ok=True)
        with open(STATE / "empty.txt", "a", encoding="utf-8") as f:
            f.write(f"{court}\t{r['act_date']}\t{r['case_kind']}\t{r['case_no']}/{r['case_year']}\t{r['guid']}\n")
        return True
    fmt, text = to_text(data)
    rec = dict(r, court=court, fmt=fmt, text=clean(text))
    if r["motives_guid"]:
        mdata, _ = download(r["motives_guid"])
        if mdata:
            mfmt, mtext = to_text(mdata)
            rec["motives_text"] = clean(mtext)
    rec["fetched"] = dt.date.today().isoformat()
    store.add(rec)
    if time.time() - LAST_COMMIT > COMMIT_EVERY:
        save_all_states()
        git_commit(f"Архив: междинно записване {RUN_ID}")
    return True


STATES = {}
STORES = {}


def save_all_states():
    for c, st in STATES.items():
        save_state(c, st)


TEXT_VER = 2   # при промяна в извличането на текста старите данни се изтриват и се свалят наново


def reset_old(c):
    p = STATE / f"{c}.json"
    if p.exists() and json.loads(p.read_text()).get("text_ver") != TEXT_VER:
        shutil.rmtree(DATA / c, ignore_errors=True)
        p.unlink()
        log(f"{c}: старите данни са с грешно извлечен текст - изтрити, започва отначало")


def main():
    for c in COURTS:
        reset_old(c)
    for c in COURTS:
        STATES[c] = load_state(c)
        STORES[c] = Store(c)

    # 1) нови актове: последните седмици, ако обхождането назад е приключило
    for c, base in COURTS.items():
        if STATES[c].get("backfill_done"):
            end = dt.date.today()
            for w in range(UPDATE_WEEKS):
                d2 = end - dt.timedelta(days=7 * w)
                if not process_week(c, base, STORES[c], d2 - dt.timedelta(days=6), d2):
                    break

    # 2) обхождане назад, редувайки съдилищата по седмица
    active = [c for c in COURTS if not STATES[c].get("backfill_done")]
    while active and time_left() > 300 and not STOP:
        for c in list(active):
            st = STATES[c]
            d2 = dt.date.fromisoformat(st["cursor"])
            d1 = d2 - dt.timedelta(days=6)
            if d2 < START_LIMIT:
                st["backfill_done"] = True
                active.remove(c)
                log(f"{c}: обхождането назад приключи")
                continue
            if not process_week(c, COURTS[c], STORES[c], d1, d2):
                break
            st["cursor"] = (d1 - dt.timedelta(days=1)).isoformat()
            if time_left() <= 300:
                break

    save_all_states()
    git_commit(f"Архив: {RUN_ID}" + (f" (паузи {PAUSED_MIN} мин)" if PAUSED_MIN else ""))
    for c, st in STATES.items():
        log(f"{c}: следваща седмица назад до {st['cursor']}, свалени общо {len(STORES[c].done)}")
    if PAUSED_MIN:
        log(f"ВНИМАНИЕ: сървърът отказваше, паузи общо {PAUSED_MIN} мин - пускането се отбелязва като неуспешно")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
