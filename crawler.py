#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WebCrawler - 同一ドメイン変更検知ツール
使い方: python crawler.py
"""

import json
import os
import re
import hashlib
import difflib
from difflib import SequenceMatcher
import time
import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime, timezone, timedelta
from urllib.parse import urljoin, urlparse
from jinja2 import Environment, FileSystemLoader, select_autoescape
from markupsafe import Markup, escape

TEMPLATE_ENV = Environment(
    loader=FileSystemLoader(os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates")),
    autoescape=select_autoescape(["html"]),
)

# 日本標準時
JST = timezone(timedelta(hours=9))

import requests
from bs4 import BeautifulSoup
from jinja2 import Template

# ── ログ設定 ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("crawler.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)

# ── 設定読み込み ──────────────────────────────────────────
def load_config(path="config.json"):
    with open(path, encoding="utf-8") as f:
        return json.load(f)

# ── URLの正規化 ───────────────────────────────────────────
def normalize_url(url):
    parsed = urlparse(url)
    # フラグメント除去、末尾スラッシュ統一
    return parsed._replace(fragment="").geturl().rstrip("/")

# ── 同一ドメイン判定 ──────────────────────────────────────
def is_same_domain(base_url, target_url):
    return urlparse(base_url).netloc == urlparse(target_url).netloc

# ── 除外パターン判定 ──────────────────────────────────────
def is_excluded(url, patterns):
    for pat in patterns:
        if re.search(pat, url):
            return True
    return False

# ── ページ取得 ────────────────────────────────────────────
def fetch_page(url, timeout=10, headers=None):
    """
    戻り値: (html_text, status_code)
      - 正常: (html文字列, 200)
      - 404 : (None, 404)
      - その他エラー: (None, -1)
    """
    try:
        resp = requests.get(url, timeout=timeout, headers=headers or {})
        status = resp.status_code
        if status == 404:
            log.warning(f"404 Not Found: {url}")
            return None, 404
        resp.raise_for_status()
        resp.encoding = resp.apparent_encoding
        return resp.text, status
    except requests.exceptions.HTTPError as e:
        code = e.response.status_code if e.response is not None else -1
        log.warning(f"HTTPエラー({code}): {url} → {e}")
        return None, code
    except Exception as e:
        log.warning(f"取得失敗: {url} → {e}")
        return None, -1

# ── テキスト抽出（ノイズ除去） ────────────────────────────
def extract_text(html):
    soup = BeautifulSoup(html, "html.parser")
    # script/style/nav/footer などノイズ除去
    for tag in soup(["script", "style", "nav", "footer", "header", "noscript"]):
        tag.decompose()
    text = soup.get_text(separator="\n")
    # 空行を整理
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    return "\n".join(lines)

# ── ブロック抽出（実ページ風の差分表示用） ────────────────
HEADING_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6"}

def extract_blocks(html):
    """
    extract_text と同じ行分割で、(種別, テキスト) のリストを返す。
    種別: h=見出し / li=リスト項目 / b=太字 / p=通常
    ※ "\n".join(テキスト) は extract_text(html) と一致する。
    """
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "nav", "footer", "header", "noscript"]):
        tag.decompose()
    blocks = []
    for node in soup.strings:
        names = {p.name for p in node.parents if p.name}
        if names & HEADING_TAGS:
            kind = "h"
        elif "li" in names:
            kind = "li"
        elif names & {"b", "strong"}:
            kind = "b"
        else:
            kind = "p"
        for line in str(node).splitlines():
            line = line.strip()
            if line:
                blocks.append((kind, line))
    return blocks

# ── リンク収集 ────────────────────────────────────────────
def collect_links(html, base_url, exclude_patterns):
    soup = BeautifulSoup(html, "html.parser")
    links = set()
    for tag in soup.find_all("a", href=True):
        href = tag["href"]
        full_url = normalize_url(urljoin(base_url, href))
        parsed = urlparse(full_url)
        # http/httpsのみ、同一ドメイン、除外パターン外
        if parsed.scheme not in ("http", "https"):
            continue
        if not is_same_domain(base_url, full_url):
            continue
        if is_excluded(full_url, exclude_patterns):
            continue
        links.add(full_url)
    return links

# ── スナップショット保存・読み込み ────────────────────────
def snapshot_path(url, snapshot_dir):
    url_hash = hashlib.md5(url.encode()).hexdigest()
    return os.path.join(snapshot_dir, f"{url_hash}.txt")

def load_snapshot(url, snapshot_dir):
    path = snapshot_path(url, snapshot_dir)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return f.read()
    return None

def save_snapshot(url, text, snapshot_dir):
    os.makedirs(snapshot_dir, exist_ok=True)
    path = snapshot_path(url, snapshot_dir)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)

def blocks_path(url, snapshot_dir):
    return os.path.join(snapshot_dir, f"{hashlib.md5(url.encode()).hexdigest()}.json")

def load_blocks(url, snapshot_dir, old_text=None):
    """前回のブロック。JSONが無い（旧形式の）場合は、テキストの各行を通常ブロックとして復元する。"""
    path = blocks_path(url, snapshot_dir)
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                return [(k, t) for k, t in json.load(f)]
        except Exception as e:
            log.warning(f"ブロック読み込み失敗: {path} → {e}")
    if old_text is None:
        return None
    return [("p", l) for l in old_text.splitlines() if l.strip()]

def save_blocks(url, blocks, snapshot_dir):
    os.makedirs(snapshot_dir, exist_ok=True)
    with open(blocks_path(url, snapshot_dir), "w", encoding="utf-8") as f:
        json.dump(blocks, f, ensure_ascii=False, separators=(",", ":"))

# ── 404URLをconfig.jsonの除外リストに自動追記 ────────────
def append_404_to_exclude(url, config_path="config.json"):
    """
    404になったURLを正規表現エスケープして exclude_patterns に追加する。
    同じパターンが既にあれば追記しない。
    """
    try:
        with open(config_path, encoding="utf-8") as f:
            cfg = json.load(f)

        pattern = re.escape(url)   # URLの特殊文字をエスケープ
        if pattern not in cfg.get("exclude_patterns", []):
            cfg.setdefault("exclude_patterns", []).append(pattern)
            with open(config_path, "w", encoding="utf-8") as f:
                json.dump(cfg, f, ensure_ascii=False, indent=2)
            log.info(f"除外リストに追加: {url}")
    except Exception as e:
        log.warning(f"除外リスト更新失敗: {e}")


# ── 実ページ風の差分ビュー ────────────────────────────────
_TOKEN = re.compile(r"[A-Za-z0-9_]+|\s+|.", re.S)
KIND_LABEL = {"add": "追加", "del": "削除", "mod": "変更"}


def inline_diff(old, new):
    """1行内の変更を <del>/<ins> で表した HTML（Markup）を返す。"""
    a, b = _TOKEN.findall(old), _TOKEN.findall(new)
    ops = SequenceMatcher(None, a, b, autojunk=False).get_opcodes()
    # 変更に挟まれた1文字だけの一致は、細切れになって読みにくいので変更側に含める
    for k in range(1, len(ops) - 1):
        op, i1, i2, j1, j2 = ops[k]
        if op == "equal" and (i2 - i1) <= 1 and ops[k - 1][0] != "equal" and ops[k + 1][0] != "equal":
            ops[k] = ("replace", i1, i2, j1, j2)
    out = []
    for op, i1, i2, j1, j2 in ops:
        if op == "equal":
            out.append(escape("".join(a[i1:i2])))
            continue
        if i2 > i1:
            out.append(Markup("<del>") + escape("".join(a[i1:i2])) + Markup("</del>"))
        if j2 > j1:
            out.append(Markup("<ins>") + escape("".join(b[j1:j2])) + Markup("</ins>"))
    return Markup("").join(out)


def _pair_lines(olds, news):
    """置換された範囲で、よく似た行同士を対応付ける（順序を保つ）。戻り値: [(i or None, j or None)]"""
    pairs = []
    if len(olds) * len(news) <= 400:
        j0 = 0
        for i, o in enumerate(olds):
            best = None
            for j in range(j0, len(news)):
                m = SequenceMatcher(None, o, news[j], autojunk=False)
                if m.real_quick_ratio() < 0.6 or m.quick_ratio() < 0.6:
                    continue
                r = m.ratio()
                if r >= 0.6 and (best is None or r > best[0]):
                    best = (r, j)
            if best:
                pairs.append((i, best[1]))
                j0 = best[1] + 1
    result, i, j = [], 0, 0
    for pi, pj in pairs + [(len(olds), len(news))]:
        result += [(k, None) for k in range(i, pi)]
        result += [(None, k) for k in range(j, pj)]
        if pi < len(olds):
            result.append((pi, pj))
        i, j = pi + 1, pj + 1
    return result


def build_diff_lines(old_blocks, new_blocks):
    """新旧のブロックを突き合わせ、[{kind, tag, html, text}] を表示順に返す。kind: same/add/del/mod"""
    old_t = [t for _, t in old_blocks]
    new_t = [t for _, t in new_blocks]
    lines = []
    for op, i1, i2, j1, j2 in SequenceMatcher(None, old_t, new_t, autojunk=False).get_opcodes():
        if op == "equal":
            for k in range(j1, j2):
                lines.append({"kind": "same", "tag": new_blocks[k][0], "html": escape(new_t[k]), "text": new_t[k]})
        elif op == "insert":
            for k in range(j1, j2):
                lines.append({"kind": "add", "tag": new_blocks[k][0], "html": escape(new_t[k]), "text": new_t[k]})
        elif op == "delete":
            for k in range(i1, i2):
                lines.append({"kind": "del", "tag": old_blocks[k][0], "html": escape(old_t[k]), "text": old_t[k]})
        else:  # replace
            for i, j in _pair_lines(old_t[i1:i2], new_t[j1:j2]):
                if i is not None and j is not None:
                    o, n = old_t[i1 + i], new_t[j1 + j]
                    lines.append({"kind": "mod", "tag": new_blocks[j1 + j][0], "html": inline_diff(o, n), "text": n})
                elif i is not None:
                    lines.append({"kind": "del", "tag": old_blocks[i1 + i][0], "html": escape(old_t[i1 + i]), "text": old_t[i1 + i]})
                else:
                    lines.append({"kind": "add", "tag": new_blocks[j1 + j][0], "html": escape(new_t[j1 + j]), "text": new_t[j1 + j]})
    return lines


def build_view(lines, page_id, context=3, min_fold=3):
    """
    表示用に整形する。
      segs  : 変更なし(same) と 変更のまとまり(chg) の並び。変更なしが長い所は折りたたみ（前後 context 行は見せる）
      groups: 変更のまとまりの一覧（ジャンプ用）
    """
    runs = []  # [(is_change, [line...])]
    for ln in lines:
        is_chg = ln["kind"] != "same"
        if runs and runs[-1][0] == is_chg:
            runs[-1][1].append(ln)
        else:
            runs.append((is_chg, [ln]))

    segs, groups = [], []
    for idx, (is_chg, items) in enumerate(runs):
        if is_chg:
            kinds = {x["kind"] for x in items}
            kind = next(iter(kinds)) if len(kinds) == 1 else "mod"
            gid = f"{page_id}-{len(groups) + 1}"
            snippet = next((x["text"] for x in items if x["text"]), "")
            groups.append({"id": gid, "kind": kind, "label": KIND_LABEL[kind], "snippet": snippet[:24]})
            segs.append({"seg": "chg", "id": gid, "kind": kind, "label": KIND_LABEL[kind], "lines": items})
            continue
        head_n = context if idx > 0 else 0                 # 直前に変更がある
        tail_n = context if idx < len(runs) - 1 else 0     # 直後に変更がある
        if len(items) - head_n - tail_n >= min_fold:
            segs.append({
                "seg": "same",
                "head": items[:head_n],
                "hidden": items[head_n:len(items) - tail_n],
                "tail": items[len(items) - tail_n:],
            })
        else:
            segs.append({"seg": "same", "head": items, "hidden": [], "tail": []})
    return segs, groups


def compute_diff(old_text, new_text, url, old_blocks=None, new_blocks=None, page_id="p0"):
    if old_text is None:
        return {"url": url, "status": "new", "diff_html": "", "old_lines": 0, "new_lines": len(new_text.splitlines())}

    old_lines = old_text.splitlines(keepends=True)
    new_lines = new_text.splitlines(keepends=True)

    diff = list(difflib.unified_diff(old_lines, new_lines, lineterm=""))

    if not diff:
        return {"url": url, "status": "unchanged", "diff_html": "", "old_lines": len(old_lines), "new_lines": len(new_lines)}

    # 旧データ（ブロック情報なし）や取得失敗時は、テキストの各行から復元する
    if new_blocks is None:
        new_blocks = [("p", l) for l in new_text.splitlines() if l.strip()]
    if old_blocks is None:
        old_blocks = [("p", l) for l in old_text.splitlines() if l.strip()]

    lines = build_diff_lines(old_blocks, new_blocks)
    segs, groups = build_view(lines, page_id)

    return {
        "url": url,
        "status": "changed",
        "segs": segs,
        "groups": groups,
        "old_lines": len(old_lines),
        "new_lines": len(new_lines),
        "added": sum(1 for x in lines if x["kind"] == "add"),
        "deleted": sum(1 for x in lines if x["kind"] == "del"),
        "modified": sum(1 for x in lines if x["kind"] == "mod"),
    }

# ── BFS クロール ──────────────────────────────────────────
def crawl(config, config_path="config.json"):
    start_url = normalize_url(config["start_url"])
    max_depth = config.get("max_depth", 2)
    delay = config.get("delay_seconds", 1)
    exclude = config.get("exclude_patterns", [])
    snapshot_dir = config.get("snapshot_dir", "snapshots")
    headers = config.get("headers", {"User-Agent": "Mozilla/5.0 WebCrawler-Monitor/1.0"})

    visited = set()
    # queue の要素: (url, depth, referrer_url)
    queue = [(start_url, 0, None)]
    results = []

    while queue:
        url, depth, referrer = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)

        log.info(f"[depth={depth}] クロール中: {url}")
        html, status_code = fetch_page(url, headers=headers)

        if status_code == 404:
            log.warning(f"404検出: {url}  ← リンク元: {referrer or '(起点URL)'}")
            results.append({
                "url": url,
                "status": "error_404",
                "referrer": referrer or start_url,
                "diff_html": "",
            })
            # config.json の除外リストに自動追記
            append_404_to_exclude(url, config_path)
            # 実行中の除外リストにも即時反映
            pattern = re.escape(url)
            if pattern not in exclude:
                exclude.append(pattern)
            continue

        if html is None:
            results.append({
                "url": url,
                "status": "error",
                "referrer": referrer or start_url,
                "diff_html": "",
            })
            continue

        new_blocks = extract_blocks(html)
        new_text = "\n".join(t for _, t in new_blocks)   # = extract_text(html)
        old_text = load_snapshot(url, snapshot_dir)
        old_blocks = load_blocks(url, snapshot_dir, old_text) if old_text is not None else None
        diff_result = compute_diff(old_text, new_text, url, old_blocks, new_blocks, page_id=f"p{len(results)}")
        diff_result["referrer"] = referrer or start_url
        results.append(diff_result)
        save_snapshot(url, new_text, snapshot_dir)
        save_blocks(url, new_blocks, snapshot_dir)

        # 深さ制限内ならリンクを追加（リファラとして現在URLを渡す）
        if depth < max_depth:
            for link in collect_links(html, start_url, exclude):
                if link not in visited:
                    queue.append((link, depth + 1, url))

        time.sleep(delay)

    return results

# ── HTMLレポート生成 ───────────────────────────────────────

def generate_report(results, config, report_dir="reports"):
    os.makedirs(report_dir, exist_ok=True)
    now_jst = datetime.now(JST)
    timestamp = now_jst.strftime("%Y%m%d_%H%M%S")
    filename = os.path.join(report_dir, f"report_{timestamp}.html")

    changed_pages  = [r for r in results if r["status"] in ("changed", "new", "error")]
    unchanged_pages = [r for r in results if r["status"] == "unchanged"]
    pages_404       = [r for r in results if r["status"] == "error_404"]

    counts = {
        "changed":   sum(1 for r in results if r["status"] == "changed"),
        "new":       sum(1 for r in results if r["status"] == "new"),
        "error":     sum(1 for r in results if r["status"] == "error"),
        "error_404": sum(1 for r in results if r["status"] == "error_404"),
        "unchanged": sum(1 for r in results if r["status"] == "unchanged"),
    }

    html = TEMPLATE_ENV.get_template("report.html").render(
        timestamp=now_jst.strftime("%Y年%m月%d日 %H:%M:%S(JST)"),
        start_url=config["start_url"],
        changed_pages=changed_pages,
        unchanged_pages=unchanged_pages,
        pages_404=pages_404,
        counts=counts,
    )

    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)

    # サマリーJSONを reports/ に保存（index.html生成用）
    summary = {
        "filename": os.path.basename(filename),
        # "timestamp": datetime.now().strftime("%Y%m%d_%H%M%S"),
        "timestamp": timestamp,
        "counts": counts,
        "has_change": (counts["changed"] + counts["new"] + counts["error_404"]) > 0,
    }
    summary_path = os.path.join(report_dir, f"summary_{timestamp}.json")
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False)

    log.info(f"レポート生成完了: {filename}")
    return filename

# ── メール送信 ────────────────────────────────────────────
def send_mail(config, results, report_url, index_url=""):
    """
    定時実行通知メールを送信する。
    変更があった場合はレポートのURLをメール本文に記載する。
    Gmail の認証情報は環境変数 GMAIL_USER / GMAIL_APP_PASSWORD から取得。
    """
    mail_cfg = config.get("mail", {})
    to_addresses = mail_cfg.get("to", [])
    if not to_addresses:
        log.info("mail.to が未設定のためメール送信をスキップ")
        return

    gmail_user = os.environ.get("GMAIL_USER", "")
    gmail_pass = os.environ.get("GMAIL_APP_PASSWORD", "")
    if not gmail_user or not gmail_pass:
        log.warning("GMAIL_USER / GMAIL_APP_PASSWORD が未設定のためメール送信をスキップ")
        return

    # 集計
    changed  = sum(1 for r in results if r["status"] == "changed")
    new_page = sum(1 for r in results if r["status"] == "new")
    err_404  = sum(1 for r in results if r["status"] == "error_404")
    total    = len(results)
    now_str  = datetime.now(JST).strftime("%Y年%m月%d日 %H:%M")

    has_change = (changed + new_page + err_404) > 0

    # 件名
    if has_change:
        subject = f"【WebCrawler】変更検知あり ({changed}件変更 / {new_page}件新規 / {err_404}件404) {now_str}"
    else:
        subject = f"【WebCrawler】定時巡回完了・変更なし {now_str}"

    # 本文（HTML）
    # 変更あり時は該当レポートへの直リンク、常にレポート一覧URLも表示
    report_link = (
        f'<p>📊 <a href="{report_url}">今回の変更レポートを開く</a></p>'
        if has_change else ""
    )
    index_link = (
        f'<p>📋 <a href="{index_url}">レポート一覧を開く</a></p>'
        if index_url else ""
    )

    changed_list = ""
    if has_change:
        items = []
        for r in results:
            if r["status"] == "changed":
                items.append(f'<li>📝 変更: <a href="{r["url"]}">{r["url"]}</a></li>')
            elif r["status"] == "new":
                items.append(f'<li>🆕 新規: <a href="{r["url"]}">{r["url"]}</a></li>')
            elif r["status"] == "error_404":
                items.append(f'<li>🚫 404: <a href="{r["url"]}">{r["url"]}</a>　← リンク元: {r["referrer"]}</li>')
        changed_list = "<ul>" + "".join(items) + "</ul>"

    html_body = f"""
<html><body style="font-family:sans-serif; color:#1e293b;">
<h2>🔍 WebCrawler 定時巡回レポート</h2>
<p>実行日時: {now_str}</p>
<p>監視対象: <a href="{config['start_url']}">{config['start_url']}</a></p>
<hr>
<table style="border-collapse:collapse;">
  <tr><td style="padding:4px 12px;">巡回ページ数</td><td><b>{total}</b></td></tr>
  <tr><td style="padding:4px 12px;">📝 変更</td><td><b>{changed} 件</b></td></tr>
  <tr><td style="padding:4px 12px;">🆕 新規</td><td><b>{new_page} 件</b></td></tr>
  <tr><td style="padding:4px 12px;">🚫 404エラー</td><td><b>{err_404} 件</b></td></tr>
</table>
<hr>
{report_link}
{index_link}
{changed_list}
<p style="color:#64748b; font-size:0.85em;">このメールはWebCrawler Monitorにより自動送信されています。</p>
</body></html>
"""

    # メール組み立て
    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = gmail_user
    msg["To"]      = ", ".join(to_addresses)
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    # 送信
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(gmail_user, gmail_pass)
            smtp.sendmail(gmail_user, to_addresses, msg.as_string())
        log.info(f"メール送信完了 → {to_addresses}")
    except Exception as e:
        log.error(f"メール送信失敗: {e}")


# ── メイン ────────────────────────────────────────────────
def main():
    config = load_config("config.json")
    log.info(f"=== クロール開始: {config['start_url']} ===")
    results = crawl(config, config_path="config.json")
    report_file = generate_report(results, config)

    changed = sum(1 for r in results if r["status"] in ("changed", "new"))
    log.info(f"=== 完了: {len(results)}ページ確認、{changed}件の変更を検出 ===")

    # GitHub Pages のレポートURL（環境変数から取得、なければローカルパス）
    pages_url  = os.environ.get("PAGES_URL", "").rstrip("/")
    index_url  = f"{pages_url}/index.html" if pages_url else ""
    report_url = f"{pages_url}/{os.path.basename(report_file)}" if pages_url else os.path.abspath(report_file)

    # メール送信（定時実行通知・変更時はレポートリンク付き、常にレポート一覧URL）
    send_mail(config, results, report_url, index_url)

    # 変更があればブラウザで自動表示（ローカル実行時のみ）
    if changed > 0 and config.get("auto_open_browser", True) and not pages_url:
        import webbrowser
        webbrowser.open(os.path.abspath(report_file))

if __name__ == "__main__":
    main()