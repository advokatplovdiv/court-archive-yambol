"""Проверява дали текстовете на свалените актове се четат правилно.

Пускане:  python check_texts.py [папка_data ...]   (по подразбиране ./data)
Отчита по източник: нулеви байтове, знаци за заместване, грешна кодировка
(кирилица, прочетена като latin1), остатъци от HTML/CSS/RTF, кратки текстове,
малко кирилица в акт на български. Записва списък с проблемните в check_report.txt.
"""
import collections
import glob
import gzip
import json
import re
import sys

CY = re.compile(r"[А-Яа-я]")
LAT = re.compile(r"[A-Za-z]")
MOJ = re.compile(r"(Ð[\x80-\xbf°-¿]|Ñ[\x80-\x8f]|Ã[\x80-\xbf])")
MARKUP = re.compile(r"<style|\{\\rtf|\.cleanData|<td|<div|</p>")


def problems(d):
    t = d.get("text", "")
    p = []
    if "\x00" in t:
        p.append("нулеви байтове")
    if t.count("�") > 3:
        p.append("знаци за заместване")
    if len(MOJ.findall(t)) > 5:
        p.append("грешна кодировка")
    if MARKUP.search(t[:20000]):
        p.append("HTML/RTF остатъци")
    if len(t.strip()) < 300:
        p.append("кратък текст")
    c, l = len(CY.findall(t)), len(LAT.findall(t))
    if d.get("lang", "bg") == "bg" and c + l > 200 and c / (c + l) < 0.5:
        p.append("малко кирилица")
    return p


def main():
    roots = sys.argv[1:] or ["data"]
    out = open("check_report.txt", "w", encoding="utf-8")
    for root in roots:
        for src in sorted(glob.glob(root + "/*/")):
            n, cnt = 0, collections.Counter()
            for f in glob.glob(src + "*/*.jsonl.gz"):
                for line in gzip.open(f, "rt", encoding="utf-8"):
                    d = json.loads(line)
                    n += 1
                    for x in problems(d):
                        cnt[x] += 1
                        key = d.get("guid") or d.get("id") or d.get("celex")
                        out.write(f"{src}\t{x}\t{key}\t{d.get('act_kind')}\t{d.get('act_date')}\n")
            print(f"{src}: {n} акта, проблеми: {dict(cnt) or 'няма'}")
    out.close()


if __name__ == "__main__":
    main()
