#!/usr/bin/env python3
"""
رابط کاربری گرافیکی (PyQt6) فارسی و مدرن برای دریافت کانفیگ‌های V2Ray
از مخازن اختصاصی جمینای، مخازن آپدیت‌شده گیت‌هاب و کانال‌های تلگرام.
"""

from __future__ import annotations

import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

from PyQt6.QtCore import Qt, QThread, pyqtSignal
from PyQt6.QtGui import QFont, QFontDatabase
from PyQt6.QtWidgets import (
    QApplication,
    QCheckBox,
    QFileDialog,
    QFrame,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMenu,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QSpinBox,
    QTextBrowser,
    QVBoxLayout,
    QWidget,
)

import fetch_configs as fc


def pick_persian_font_family() -> str:
    available = set(QFontDatabase.families())
    for candidate in ("Vazirmatn", "Vazir", "IRANSans", "Segoe UI", "Tahoma"):
        if candidate in available:
            return candidate
    return "Tahoma"


class FetchWorker(QThread):
    log_signal = pyqtSignal(str, str)  # (html_message, level)
    progress_signal = pyqtSignal(int, int, str)  # (current, total, status_text)
    stats_signal = pyqtSignal(int, int, int, int, int)  # (gemini, github, telegram, working, total)
    finished_signal = pyqtSignal(bool, str)  # (success, summary)

    def __init__(self, options: dict, parent=None) -> None:
        super().__init__(parent)
        self.options = options
        self._cancelled = False

    def cancel(self) -> None:
        self._cancelled = True

    def _log(self, text: str, level: str = "info") -> None:
        self.log_signal.emit(text, level)

    def run(self) -> None:
        try:
            self._execute()
        except Exception as exc:
            self._log(f"خطای غیرمنتظره: {exc}", "error")
            self.finished_signal.emit(False, f"خطا: {exc}")

    def _execute(self) -> None:
        app_dir = fc.get_app_dir()
        fc.ensure_default_files(app_dir)

        output_dir = Path(self.options["output_dir"])
        user_proxy = self.options.get("proxy") or None
        effective_proxy = fc.normalize_proxy_url(user_proxy) if user_proxy else fc.detect_local_proxy()
        do_gemini = bool(self.options.get("do_gemini", True))
        do_github = bool(self.options.get("do_github", True))
        do_github_search = bool(self.options.get("do_github_search", True))
        do_telegram = bool(self.options.get("do_telegram", True))
        days = int(self.options.get("days", 7))
        search_limit = int(self.options.get("github_search_limit", 8))
        pages = int(self.options.get("pages", 1))
        workers = 8
        timeout = 15
        token = os.environ.get("GITHUB_TOKEN")

        if effective_proxy:
            self._log(f"اتصال از طریق پروکسی: {effective_proxy}", "info")
        else:
            self._log("اتصال مستقیم (بدون پروکسی) — در صورت خطای SSL، فیلترشکن را روشن یا پروکسی را وارد کنید.", "warn")

        opener = fc.build_opener(effective_proxy)
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        report_lines = [
            f"تاریخ اجرا: {now_str}",
            f"پوشه خروجی: {output_dir}",
        ]
        gemini_report_lines = [
            f"تاریخ اجرا: {now_str}",
            f"پوشه خروجی جمینای: {output_dir / 'gemini'}",
            "\n[مخازن و لینک‌های اختصاصی جمینای]",
        ]

        # 1) آماده‌سازی لیست منابع و محاسبه تعداد کل تسک‌ها برای پروگرس‌بار دقیق
        gem_repos, gem_urls = ([], [])
        if do_gemini:
            gem_repos, gem_urls = fc.load_github_sources(app_dir / "gemini_sources.txt")

        repo_meta: dict[str, dict] = {}
        raw_urls: list[str] = []
        if do_github:
            manual_repos, raw_urls = fc.load_github_sources(app_dir / "github_sources.txt")
            for r in manual_repos:
                repo_meta[r.lower()] = {"full_name": r, "default_branch": None, "pushed_at": ""}

            if do_github_search and search_limit > 0 and not self._cancelled:
                self.progress_signal.emit(0, 0, f"در حال جستجوی مخازن V2Ray آپدیت‌شده در {days} روز اخیر...")
                self._log(f"در حال جستجوی خودکار مخازن V2Ray آپدیت‌شده در {days} روز اخیر در گیت‌هاب...", "section")
                discovered = fc.discover_updated_github_repos(
                    opener, token, days=days, limit=search_limit, timeout=timeout
                )
                self._log(f"{len(discovered)} مخزن جدید و به‌روز در گیت‌هاب پیدا شد.", "info")
                for info in discovered:
                    key = info["full_name"].lower()
                    if key not in repo_meta:
                        repo_meta[key] = info

        channels: list[str] = []
        if do_telegram:
            channels = fc.load_channels(app_dir / "channels.csv")

        total_tasks = len(gem_repos) + len(gem_urls) + len(repo_meta) + len(raw_urls) + len(channels)
        if total_tasks == 0:
            self._log("هیچ منبعی برای دریافت انتخاب یا پیدا نشد.", "warn")
            self.finished_signal.emit(False, "هیچ منبعی انتخاب نشده است.")
            return

        done_tasks = 0
        gemini_configs: list[str] = []
        github_configs: list[str] = []
        telegram_configs: list[str] = []
        seen_gemini: set[str] = set()
        seen_github: set[str] = set()
        seen_telegram: set[str] = set()
        per_source: dict[str, list[str]] = {}
        gemini_per_source: dict[str, list[str]] = {}

        working_count = 0

        def _emit_stats(working_override: int | None = None) -> None:
            nonlocal working_count
            if working_override is not None:
                working_count = working_override
            total_unique = len(seen_gemini | seen_github | seen_telegram)
            self.stats_signal.emit(
                len(gemini_configs),
                len(github_configs),
                len(telegram_configs),
                working_count,
                total_unique,
            )

        self.progress_signal.emit(0, total_tasks, "شروع دریافت کانفیگ‌ها...")

        # --- بخش ۱: مخازن اختصاصی جمینای ---
        if do_gemini and (gem_repos or gem_urls) and not self._cancelled:
            self._log(
                f"شروع دریافت از مخازن اختصاصی جمینای ({len(gem_repos)} مخزن و {len(gem_urls)} لینک)...",
                "section",
            )
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futs_repo = {
                    pool.submit(fc.fetch_github_repo, slug, opener, token, None, "", 5, timeout): ("repo", slug)
                    for slug in gem_repos
                }
                futs_url = {
                    pool.submit(fc.fetch_raw_url, u, opener, timeout): ("url", u)
                    for u in gem_urls
                }
                all_futs = {**futs_repo, **futs_url}

                for fut in as_completed(all_futs):
                    if self._cancelled:
                        break
                    kind, _ = all_futs[fut]
                    done_tasks += 1
                    if kind == "repo":
                        slug, cfgs, pushed_at, err = fut.result()
                        label = slug
                        date_tag = f" ({pushed_at[:10]})" if pushed_at else ""
                    else:
                        url, cfgs, err = fut.result()
                        label = fc.label_for_raw_url(url)
                        date_tag = ""

                    if err:
                        msg = f"[ناموفق] {label} ← {err}"
                        self._log(msg, "error")
                        gemini_report_lines.append("  " + msg)
                    else:
                        msg = f"[موفق] {label}{date_tag} ← {len(cfgs)} کانفیگ"
                        self._log(msg, "success" if cfgs else "muted")
                        gemini_report_lines.append("  " + msg)
                        if cfgs:
                            gemini_per_source[f"gemini_{label}"] = cfgs
                            for c in cfgs:
                                if c not in seen_gemini:
                                    seen_gemini.add(c)
                                    gemini_configs.append(c)
                    _emit_stats()
                    self.progress_signal.emit(done_tasks, total_tasks, f"جمینای: {label}")

            if not self._cancelled:
                fc.save_gemini_outputs(
                    output_dir / "gemini", gemini_configs, gemini_per_source, gemini_report_lines
                )

        # --- بخش ۲: مخازن گیت‌هاب عمومی ---
        if do_github and (repo_meta or raw_urls) and not self._cancelled:
            self._log(
                f"شروع دریافت از مخازن گیت‌هاب ({len(repo_meta)} مخزن و {len(raw_urls)} لینک مستقیم)...",
                "section",
            )
            report_lines.append("\n[منابع گیت‌هاب]")
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futs_repo = {
                    pool.submit(
                        fc.fetch_github_repo,
                        info["full_name"],
                        opener,
                        token,
                        info.get("default_branch"),
                        info.get("pushed_at", ""),
                        5,
                        timeout,
                    ): ("repo", info["full_name"])
                    for info in repo_meta.values()
                }
                futs_url = {
                    pool.submit(fc.fetch_raw_url, u, opener, timeout): ("url", u)
                    for u in raw_urls
                }
                all_futs = {**futs_repo, **futs_url}

                for fut in as_completed(all_futs):
                    if self._cancelled:
                        break
                    kind, _ = all_futs[fut]
                    done_tasks += 1
                    if kind == "repo":
                        slug, cfgs, pushed_at, err = fut.result()
                        label = slug
                        date_tag = f" (آپدیت: {pushed_at[:10]})" if pushed_at else ""
                        src_key = f"github_{slug}"
                    else:
                        url, cfgs, err = fut.result()
                        label = fc.label_for_raw_url(url)
                        date_tag = ""
                        src_key = f"url_{label}"

                    if err:
                        msg = f"[ناموفق] {label} ← {err}"
                        self._log(msg, "error")
                        report_lines.append("  " + msg)
                    else:
                        msg = f"[موفق] {label}{date_tag} ← {len(cfgs)} کانفیگ"
                        self._log(msg, "success" if cfgs else "muted")
                        report_lines.append("  " + msg)
                        if cfgs:
                            per_source[src_key] = cfgs
                            for c in cfgs:
                                if c not in seen_github:
                                    seen_github.add(c)
                                    github_configs.append(c)
                    _emit_stats()
                    self.progress_signal.emit(done_tasks, total_tasks, f"گیت‌هاب: {label}")

        # --- بخش ۳: کانال‌های تلگرام ---
        if do_telegram and channels and not self._cancelled:
            self._log(f"شروع دریافت از {len(channels)} کانال تلگرام...", "section")
            report_lines.append("\n[کانال‌های تلگرام]")
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futs_tg = {
                    pool.submit(fc.fetch_telegram_channel, ch, opener, pages, timeout): ch
                    for ch in channels
                }
                for fut in as_completed(futs_tg):
                    if self._cancelled:
                        break
                    done_tasks += 1
                    ch, cfgs, err = fut.result()
                    if err:
                        msg = f"[ناموفق] @{ch} ← {err}"
                        self._log(msg, "error")
                        report_lines.append("  " + msg)
                    else:
                        msg = f"[موفق] @{ch} ← {len(cfgs)} کانفیگ"
                        self._log(msg, "success" if cfgs else "muted")
                        report_lines.append("  " + msg)
                        if cfgs:
                            per_source[f"tg_{ch}"] = cfgs
                            for c in cfgs:
                                if c not in seen_telegram:
                                    seen_telegram.add(c)
                                    telegram_configs.append(c)
                    _emit_stats()
                    self.progress_signal.emit(done_tasks, total_tasks, f"تلگرام: @{ch}")

        if self._cancelled:
            self._log("عملیات توسط کاربر متوقف شد.", "warn")
            self.finished_signal.emit(False, "عملیات متوقف شد.")
            return

        # ذخیره‌سازی خروجی عمومی (در صورت انتخاب گیت‌هاب یا تلگرام)
        all_configs: list[str] = []
        if do_github or do_telegram:
            seen_all: set[str] = set()
            for cfg in telegram_configs + github_configs:
                if cfg not in seen_all:
                    seen_all.add(cfg)
                    all_configs.append(cfg)
            fc.save_outputs(
                output_dir, all_configs, github_configs, telegram_configs, per_source, report_lines
            )

        # --- بخش ۴: تست سالم بودن کانفیگ‌ها (پینگ TCP مستقیم با اینترنت کاربر) ---
        do_health_test = bool(self.options.get("do_health_test", True))
        max_test_general = int(self.options.get("max_test_general", 400))
        test_timeout = float(self.options.get("test_timeout", 2.0))

        gemini_working: list[tuple[int, str]] = []
        all_working: list[tuple[int, str]] = []

        if do_health_test and not self._cancelled:
            if gemini_configs:
                self._log(
                    f"شروع تست سالم بودن {len(gemini_configs):,} کانفیگ جمینای با اینترنت مستقیم...",
                    "section",
                )

                def _gem_cb(tested: int, tot: int, ok: int) -> None:
                    _emit_stats(ok)
                    self.progress_signal.emit(
                        tested, tot, f"تست سالم بودن جمینای... ({tested}/{tot}) | سالم: {ok}"
                    )

                gemini_working = fc.test_configs_batch(
                    gemini_configs,
                    timeout=test_timeout,
                    max_workers=50,
                    progress_cb=_gem_cb,
                    cancel_check=lambda: self._cancelled,
                )
                if not self._cancelled:
                    fc.save_working_outputs(output_dir / "gemini", "gemini", gemini_working)
                    best_ms = f" (بهترین پینگ: {gemini_working[0][0]}ms)" if gemini_working else ""
                    self._log(
                        f"تست جمینای تمام شد ← {len(gemini_working):,} کانفیگ سالم از {len(gemini_configs):,}{best_ms}",
                        "success" if gemini_working else "warn",
                    )

            if all_configs and not self._cancelled:
                subset = all_configs[:max_test_general] if max_test_general > 0 else all_configs
                self._log(
                    f"شروع تست سالم بودن {len(subset):,} کانفیگ عمومی (از {len(all_configs):,}) با اینترنت مستقیم...",
                    "section",
                )
                base_ok = len(gemini_working)

                def _all_cb(tested: int, tot: int, ok: int) -> None:
                    _emit_stats(base_ok + ok)
                    self.progress_signal.emit(
                        tested, tot, f"تست سالم بودن عمومی... ({tested}/{tot}) | سالم: {ok}"
                    )

                all_working = fc.test_configs_batch(
                    subset,
                    timeout=test_timeout,
                    max_workers=60,
                    progress_cb=_all_cb,
                    cancel_check=lambda: self._cancelled,
                )
                if not self._cancelled:
                    fc.save_working_outputs(output_dir, "all", all_working)
                    best_ms = f" (بهترین پینگ: {all_working[0][0]}ms)" if all_working else ""
                    self._log(
                        f"تست عمومی تمام شد ← {len(all_working):,} کانفیگ سالم از {len(subset):,}{best_ms}",
                        "success" if all_working else "warn",
                    )

            if self._cancelled:
                self._log("تست سالم بودن توسط کاربر متوقف شد.", "warn")
                self.finished_signal.emit(False, "عملیات متوقف شد.")
                return

        total_working = len(gemini_working) + len(all_working)
        _emit_stats(total_working)
        self.progress_signal.emit(100, 100, "با موفقیت انجام شد!")
        summary = (
            f"عملیات با موفقیت پایان یافت | "
            f"جمینای: {len(gemini_configs):,} (سالم: {len(gemini_working):,}) | "
            f"عمومی: {len(all_configs):,} (سالم: {len(all_working):,})"
        )
        self._log(summary, "done")
        self.finished_signal.emit(True, summary)


class StatCard(QFrame):
    def __init__(self, title: str, accent: str, parent=None) -> None:
        super().__init__(parent)
        self.setObjectName("StatCard")
        self.setStyleSheet(
            f"""
            QFrame#StatCard {{
                background-color: #162033;
                border: 1px solid #26354d;
                border-top: 3px solid {accent};
                border-radius: 12px;
                padding: 10px 12px;
            }}
            """
        )
        lay = QVBoxLayout(self)
        lay.setContentsMargins(10, 8, 10, 8)
        lay.setSpacing(4)

        self.title_lbl = QLabel(title)
        self.title_lbl.setStyleSheet("color: #94a3b8; font-size: 11px; font-weight: 500;")
        self.title_lbl.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)

        self.value_lbl = QLabel("0")
        self.value_lbl.setStyleSheet(f"color: {accent}; font-size: 22px; font-weight: 700;")
        self.value_lbl.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)

        lay.addWidget(self.title_lbl)
        lay.addWidget(self.value_lbl)

    def set_value(self, val: int) -> None:
        self.value_lbl.setText(f"{val:,}")


class MainWindow(QMainWindow):
    def __init__(self, font_family: str) -> None:
        super().__init__()
        self.font_family = font_family
        self.app_dir = fc.get_app_dir()
        fc.ensure_default_files(self.app_dir)
        self.worker: FetchWorker | None = None

        self.setWindowTitle("دریافت‌کننده خودکار کانفیگ‌های V2Ray (جمینای + گیت‌هاب + تلگرام)")
        self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.resize(900, 720)
        self.setMinimumSize(780, 620)

        self._apply_styles()
        self._build_ui()

    def _apply_styles(self) -> None:
        self.setStyleSheet(
            f"""
            QMainWindow, QWidget {{
                background-color: #0b1120;
                color: #e2e8f0;
                font-family: "{self.font_family}", "Segoe UI", "Tahoma";
                font-size: 13px;
            }}
            QFrame#Card {{
                background-color: #111a2e;
                border: 1px solid #1e293b;
                border-radius: 14px;
            }}
            QLabel#HeaderTitle {{
                font-size: 20px;
                font-weight: 700;
                color: #f8fafc;
            }}
            QLabel#HeaderSub {{
                font-size: 12px;
                color: #94a3b8;
            }}
            QLabel#SectionTitle {{
                font-size: 13px;
                font-weight: 700;
                color: #cbd5e1;
            }}
            QLineEdit, QSpinBox {{
                background-color: #0b1222;
                border: 1px solid #293852;
                border-radius: 8px;
                padding: 7px 10px;
                color: #f1f5f9;
                selection-background-color: #38bdf8;
            }}
            QLineEdit:focus, QSpinBox:focus {{
                border: 1px solid #38bdf8;
            }}
            QCheckBox {{
                spacing: 8px;
                color: #e2e8f0;
                padding: 3px 4px;
            }}
            QCheckBox::indicator {{
                width: 18px;
                height: 18px;
                border-radius: 5px;
                border: 1.5px solid #475569;
                background-color: #0b1222;
            }}
            QCheckBox::indicator:checked {{
                background-color: #38bdf8;
                border-color: #38bdf8;
            }}
            QPushButton {{
                background-color: #1e293b;
                border: 1px solid #334155;
                border-radius: 10px;
                padding: 9px 16px;
                color: #f1f5f9;
                font-weight: 600;
            }}
            QPushButton:hover {{
                background-color: #273549;
                border-color: #475569;
            }}
            QPushButton:pressed {{
                background-color: #0f172a;
            }}
            QPushButton:disabled {{
                background-color: #131c2e;
                color: #64748b;
                border-color: #1e293b;
            }}
            QPushButton#PrimaryBtn {{
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #0284c7, stop:1 #4f46e5);
                border: none;
                color: #ffffff;
                font-size: 14px;
                padding: 11px 22px;
            }}
            QPushButton#PrimaryBtn:hover {{
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #0ea5e9, stop:1 #6366f1);
            }}
            QPushButton#GeminiBtn {{
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #7c3aed, stop:1 #ec4899);
                border: none;
                color: #ffffff;
                font-size: 13px;
                padding: 11px 18px;
            }}
            QPushButton#GeminiBtn:hover {{
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #8b5cf6, stop:1 #f43f5e);
            }}
            QPushButton#StopBtn {{
                background-color: #991b1b;
                border: 1px solid #ef4444;
                color: #ffffff;
                padding: 11px 18px;
            }}
            QPushButton#StopBtn:hover {{
                background-color: #b91c1c;
            }}
            QProgressBar {{
                background-color: #0f172a;
                border: 1px solid #26354d;
                border-radius: 11px;
                height: 24px;
                text-align: center;
                color: #ffffff;
                font-weight: 700;
                font-size: 12px;
            }}
            QProgressBar::chunk {{
                border-radius: 10px;
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #38bdf8, stop:0.5 #818cf8, stop:1 #10b981);
            }}
            QTextBrowser {{
                background-color: #090f1d;
                border: 1px solid #1e293b;
                border-radius: 10px;
                padding: 10px;
                font-size: 12px;
                color: #cbd5e1;
            }}
            QMenu {{
                background-color: #162033;
                border: 1px solid #334155;
                border-radius: 8px;
                padding: 4px;
            }}
            QMenu::item {{
                padding: 7px 18px;
                border-radius: 6px;
            }}
            QMenu::item:selected {{
                background-color: #2563eb;
                color: #ffffff;
            }}
            """
        )

    def _build_ui(self) -> None:
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(20, 18, 20, 18)
        root.setSpacing(14)

        # --- هدر ---
        header_row = QHBoxLayout()
        title_col = QVBoxLayout()
        title_col.setSpacing(2)
        title_lbl = QLabel("دریافت خودکار کانفیگ‌های V2Ray")
        title_lbl.setObjectName("HeaderTitle")
        sub_lbl = QLabel("استخراج هوشمند از مخازن اختصاصی جمینای، مخازن به‌روز گیت‌هاب و کانال‌های تلگرام")
        sub_lbl.setObjectName("HeaderSub")
        title_col.addWidget(title_lbl)
        title_col.addWidget(sub_lbl)
        header_row.addLayout(title_col)
        header_row.addStretch()

        self.edit_sources_btn = QPushButton("ویرایش فایل‌های منبع ▾")
        menu = QMenu(self)
        menu.addAction("ویرایش مخازن جمینای (gemini_sources.txt)", lambda: self._open_file(self.app_dir / "gemini_sources.txt"))
        menu.addAction("ویرایش مخازن گیت‌هاب (github_sources.txt)", lambda: self._open_file(self.app_dir / "github_sources.txt"))
        menu.addAction("ویرایش کانال‌های تلگرام (channels.csv)", lambda: self._open_file(self.app_dir / "channels.csv"))
        self.edit_sources_btn.setMenu(menu)
        header_row.addWidget(self.edit_sources_btn)
        root.addLayout(header_row)

        # --- کارت‌های آمار زنده ---
        stats_row = QHBoxLayout()
        stats_row.setSpacing(10)
        self.card_gemini = StatCard("کانفیگ‌های جمینای", "#c084fc")
        self.card_github = StatCard("مخازن گیت‌هاب", "#38bdf8")
        self.card_telegram = StatCard("کانال‌های تلگرام", "#34d399")
        self.card_working = StatCard("کانفیگ‌های سالم", "#10b981")
        self.card_total = StatCard("مجموع کل یکتا", "#fbbf24")
        for c in (self.card_gemini, self.card_github, self.card_telegram, self.card_working, self.card_total):
            stats_row.addWidget(c)
        root.addLayout(stats_row)

        # --- کارت تنظیمات ---
        settings_card = QFrame()
        settings_card.setObjectName("Card")
        s_lay = QVBoxLayout(settings_card)
        s_lay.setContentsMargins(16, 14, 16, 14)
        s_lay.setSpacing(12)

        # ردیف انتخاب منابع
        src_title = QLabel("منابع دریافت:")
        src_title.setObjectName("SectionTitle")
        s_lay.addWidget(src_title)

        chk_row = QHBoxLayout()
        chk_row.setSpacing(18)
        self.chk_gemini = QCheckBox("مخازن اختصاصی جمینای (پوشه جدا)")
        self.chk_gemini.setChecked(True)
        self.chk_github = QCheckBox("مخازن گیت‌هاب")
        self.chk_github.setChecked(True)
        self.chk_github_search = QCheckBox("جستجوی خودکار مخازن جدید گیت‌هاب")
        self.chk_github_search.setChecked(True)
        self.chk_telegram = QCheckBox("کانال‌های تلگرام")
        self.chk_telegram.setChecked(True)

        self.chk_github.toggled.connect(self.chk_github_search.setEnabled)

        for w in (self.chk_gemini, self.chk_github, self.chk_github_search, self.chk_telegram):
            chk_row.addWidget(w)
        chk_row.addStretch()
        s_lay.addLayout(chk_row)

        # ردیف پوشه خروجی
        out_row = QHBoxLayout()
        out_row.setSpacing(10)
        out_lbl = QLabel("پوشه ذخیره:")
        out_lbl.setFixedWidth(92)
        self.output_edit = QLineEdit(str(self.app_dir / "configs"))
        self.output_edit.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        browse_btn = QPushButton("انتخاب پوشه...")
        browse_btn.clicked.connect(self._choose_output_dir)
        out_row.addWidget(out_lbl)
        out_row.addWidget(self.output_edit, 1)
        out_row.addWidget(browse_btn)
        s_lay.addLayout(out_row)

        # ردیف پروکسی + تنظیمات عددی
        extra_row = QHBoxLayout()
        extra_row.setSpacing(12)

        proxy_lbl = QLabel("پروکسی (اختیاری):")
        proxy_lbl.setFixedWidth(92)
        self.proxy_edit = QLineEdit()
        self.proxy_edit.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        self.proxy_edit.setPlaceholderText("خودکار یا مثال: http://127.0.0.1:10808")
        detected_proxy = fc.detect_local_proxy()
        if detected_proxy:
            self.proxy_edit.setText(detected_proxy)

        self.detect_proxy_btn = QPushButton("تشخیص پروکسی")
        self.detect_proxy_btn.clicked.connect(self._detect_proxy_clicked)

        days_lbl = QLabel("بازه آپدیت گیت‌هاب (روز):")
        self.days_spin = QSpinBox()
        self.days_spin.setRange(1, 60)
        self.days_spin.setValue(7)
        self.days_spin.setFixedWidth(68)

        limit_lbl = QLabel("تعداد مخزن خودکار:")
        self.limit_spin = QSpinBox()
        self.limit_spin.setRange(1, 20)
        self.limit_spin.setValue(8)
        self.limit_spin.setFixedWidth(68)

        extra_row.addWidget(proxy_lbl)
        extra_row.addWidget(self.proxy_edit, 1)
        extra_row.addWidget(self.detect_proxy_btn)
        extra_row.addWidget(days_lbl)
        extra_row.addWidget(self.days_spin)
        extra_row.addWidget(limit_lbl)
        extra_row.addWidget(self.limit_spin)
        s_lay.addLayout(extra_row)

        # ردیف تست سالم بودن کانفیگ‌ها
        health_row = QHBoxLayout()
        health_row.setSpacing(14)
        self.chk_health_test = QCheckBox("تست سالم بودن کانفیگ‌ها با اینترنت (پینگ TCP و مرتب‌سازی از سریع‌ترین)")
        self.chk_health_test.setChecked(True)

        max_test_lbl = QLabel("سقف تست عمومی:")
        self.max_test_spin = QSpinBox()
        self.max_test_spin.setRange(50, 5000)
        self.max_test_spin.setSingleStep(50)
        self.max_test_spin.setValue(400)
        self.max_test_spin.setFixedWidth(80)
        self.chk_health_test.toggled.connect(self.max_test_spin.setEnabled)

        health_row.addWidget(self.chk_health_test)
        health_row.addStretch()
        health_row.addWidget(max_test_lbl)
        health_row.addWidget(self.max_test_spin)
        s_lay.addLayout(health_row)

        root.addWidget(settings_card)

        # --- دکمه‌های اصلی عملیات ---
        btn_row = QHBoxLayout()
        btn_row.setSpacing(10)

        self.start_btn = QPushButton("شروع دریافت کانفیگ‌ها")
        self.start_btn.setObjectName("PrimaryBtn")
        self.start_btn.clicked.connect(lambda: self._start_fetch(gemini_only=False))

        self.gemini_only_btn = QPushButton("فقط جمینای (سریع)")
        self.gemini_only_btn.setObjectName("GeminiBtn")
        self.gemini_only_btn.clicked.connect(lambda: self._start_fetch(gemini_only=True))

        self.stop_btn = QPushButton("توقف")
        self.stop_btn.setObjectName("StopBtn")
        self.stop_btn.setEnabled(False)
        self.stop_btn.clicked.connect(self._stop_fetch)

        btn_row.addWidget(self.start_btn, 2)
        btn_row.addWidget(self.gemini_only_btn, 1)
        btn_row.addWidget(self.stop_btn)
        root.addLayout(btn_row)

        # --- بخش پروگرس بار زیبا ---
        prog_card = QFrame()
        prog_card.setObjectName("Card")
        p_lay = QVBoxLayout(prog_card)
        p_lay.setContentsMargins(16, 12, 16, 12)
        p_lay.setSpacing(8)

        status_row = QHBoxLayout()
        self.status_lbl = QLabel("آماده برای شروع...")
        self.status_lbl.setStyleSheet("color: #cbd5e1; font-weight: 600;")
        self.count_lbl = QLabel("0 / 0")
        self.count_lbl.setStyleSheet("color: #94a3b8; font-size: 12px;")
        status_row.addWidget(self.status_lbl)
        status_row.addStretch()
        status_row.addWidget(self.count_lbl)

        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)
        self.progress_bar.setFormat("%p%")
        # جهت پروگرس بار چپ به راست برای پر شدن نرم و خوانا
        self.progress_bar.setLayoutDirection(Qt.LayoutDirection.LeftToRight)

        p_lay.addLayout(status_row)
        p_lay.addWidget(self.progress_bar)
        root.addWidget(prog_card)

        # --- لاگ زنده ---
        log_title = QLabel("گزارش لحظه‌ای:")
        log_title.setObjectName("SectionTitle")
        root.addWidget(log_title)

        self.log_box = QTextBrowser()
        self.log_box.setOpenExternalLinks(False)
        self.log_box.setMinimumHeight(180)
        root.addWidget(self.log_box, 1)

        # --- نوار ابزار پایین (دسترسی سریع به خروجی‌ها) ---
        footer_row = QHBoxLayout()
        footer_row.setSpacing(10)

        self.open_out_btn = QPushButton("باز کردن پوشه خروجی")
        self.open_out_btn.clicked.connect(lambda: self._open_folder(Path(self.output_edit.text().strip())))

        self.open_gemini_btn = QPushButton("باز کردن پوشه جمینای")
        self.open_gemini_btn.clicked.connect(lambda: self._open_folder(Path(self.output_edit.text().strip()) / "gemini"))

        self.copy_gemini_btn = QPushButton("کپی Base64 سالم جمینای")
        self.copy_gemini_btn.clicked.connect(self._copy_gemini_best)

        self.copy_all_btn = QPushButton("کپی Base64 سالم کل")
        self.copy_all_btn.clicked.connect(self._copy_all_best)

        for b in (self.open_out_btn, self.open_gemini_btn, self.copy_gemini_btn, self.copy_all_btn):
            footer_row.addWidget(b)
        root.addLayout(footer_row)

        # --- امضای برنامه‌نویس ---
        credit_lbl = QLabel("برنامه نویس: علی اصغر حسینی پور")
        credit_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        credit_lbl.setStyleSheet(
            "color: #94a3b8; font-size: 12px; font-weight: 600; padding-top: 4px;"
        )
        root.addWidget(credit_lbl)

    def _copy_gemini_best(self) -> None:
        base = Path(self.output_edit.text().strip()) / "gemini"
        working = base / "gemini_working_base64.txt"
        if working.exists() and working.read_text(encoding="utf-8").strip():
            self._copy_file_to_clipboard(working, "Base64 سالم جمینای")
        else:
            self._copy_file_to_clipboard(base / "gemini_base64.txt", "Base64 جمینای")

    def _copy_all_best(self) -> None:
        base = Path(self.output_edit.text().strip())
        working = base / "all_working_base64.txt"
        if working.exists() and working.read_text(encoding="utf-8").strip():
            self._copy_file_to_clipboard(working, "Base64 سالم کل")
        else:
            self._copy_file_to_clipboard(base / "sub_base64.txt", "Base64 کل")

    def _choose_output_dir(self) -> None:
        chosen = QFileDialog.getExistingDirectory(self, "انتخاب پوشه ذخیره کانفیگ‌ها", self.output_edit.text())
        if chosen:
            self.output_edit.setText(chosen)

    def _detect_proxy_clicked(self) -> None:
        found = fc.detect_local_proxy()
        if found:
            self.proxy_edit.setText(found)
            self.status_lbl.setText(f"پروکسی محلی شناسایی شد: {found}")
        else:
            self.status_lbl.setText("پروکسی فعالی روی پورت‌های رایج پیدا نشد (فیلترشکن را روشن کنید یا دستی وارد نمایید).")

    def _open_folder(self, path: Path) -> None:
        if not path.exists():
            QMessageBox.information(self, "اطلاع", f"پوشه هنوز ساخته نشده است:\n{path}")
            return
        os.startfile(str(path))

    def _open_file(self, path: Path) -> None:
        fc.ensure_default_files(self.app_dir)
        if path.exists():
            os.startfile(str(path))

    def _copy_file_to_clipboard(self, path: Path, title: str) -> None:
        if not path.exists():
            QMessageBox.information(self, "اطلاع", f"فایل {title} هنوز ساخته نشده است. ابتدا دریافت را اجرا کنید.")
            return
        content = path.read_text(encoding="utf-8").strip()
        if not content:
            QMessageBox.warning(self, "هشدار", f"فایل {title} خالی است.")
            return
        QApplication.clipboard().setText(content)
        self.status_lbl.setText(f"{title} در کلیپ‌بورد کپی شد!")

    def _append_log(self, text: str, level: str) -> None:
        colors = {
            "section": "#38bdf8",
            "success": "#34d399",
            "error": "#f87171",
            "warn": "#fbbf24",
            "muted": "#64748b",
            "done": "#a78bfa",
            "info": "#e2e8f0",
        }
        color = colors.get(level, "#e2e8f0")
        weight = "700" if level in {"section", "done"} else "400"
        safe_txt = (
            text.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
        )
        html_line = f'<div dir="rtl" style="color:{color}; font-weight:{weight}; margin:2px 0;">{safe_txt}</div>'
        self.log_box.append(html_line)

    def _set_running_state(self, running: bool) -> None:
        self.start_btn.setEnabled(not running)
        self.gemini_only_btn.setEnabled(not running)
        self.stop_btn.setEnabled(running)
        self.chk_gemini.setEnabled(not running)
        self.chk_github.setEnabled(not running)
        self.chk_github_search.setEnabled(not running and self.chk_github.isChecked())
        self.chk_telegram.setEnabled(not running)
        self.chk_health_test.setEnabled(not running)
        self.max_test_spin.setEnabled(not running and self.chk_health_test.isChecked())
        self.detect_proxy_btn.setEnabled(not running)
        self.output_edit.setEnabled(not running)
        self.proxy_edit.setEnabled(not running)
        self.days_spin.setEnabled(not running)
        self.limit_spin.setEnabled(not running)

    def _start_fetch(self, gemini_only: bool = False) -> None:
        output_dir = self.output_edit.text().strip()
        if not output_dir:
            QMessageBox.warning(self, "هشدار", "لطفاً مسیر پوشه ذخیره را وارد کنید.")
            return

        do_gemini = True if gemini_only else self.chk_gemini.isChecked()
        do_github = False if gemini_only else self.chk_github.isChecked()
        do_telegram = False if gemini_only else self.chk_telegram.isChecked()

        if not (do_gemini or do_github or do_telegram):
            QMessageBox.warning(self, "هشدار", "حداقل یکی از منابع دریافت را انتخاب کنید.")
            return

        self.log_box.clear()
        self.card_gemini.set_value(0)
        self.card_github.set_value(0)
        self.card_telegram.set_value(0)
        self.card_working.set_value(0)
        self.card_total.set_value(0)
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)
        self.count_lbl.setText("0 / 0")
        self.status_lbl.setText("در حال آماده‌سازی...")

        options = {
            "output_dir": output_dir,
            "proxy": self.proxy_edit.text().strip(),
            "do_gemini": do_gemini,
            "do_github": do_github,
            "do_github_search": self.chk_github_search.isChecked(),
            "do_telegram": do_telegram,
            "days": self.days_spin.value(),
            "github_search_limit": self.limit_spin.value(),
            "do_health_test": self.chk_health_test.isChecked(),
            "max_test_general": self.max_test_spin.value(),
            "test_timeout": 2.0,
            "pages": 1,
        }

        self._set_running_state(True)
        self.worker = FetchWorker(options, self)
        self.worker.log_signal.connect(self._append_log)
        self.worker.progress_signal.connect(self._on_progress)
        self.worker.stats_signal.connect(self._on_stats)
        self.worker.finished_signal.connect(self._on_finished)
        self.worker.start()

    def _stop_fetch(self) -> None:
        if self.worker and self.worker.isRunning():
            self.worker.cancel()
            self.status_lbl.setText("در حال توقف...")
            self.stop_btn.setEnabled(False)

    def _on_progress(self, current: int, total: int, status_text: str) -> None:
        self.status_lbl.setText(status_text)
        if total <= 0:
            self.progress_bar.setRange(0, 0)  # حالت انیمیشن در حال جستجو
            self.count_lbl.setText("در حال جستجو...")
        else:
            if self.progress_bar.maximum() == 0:
                self.progress_bar.setRange(0, 100)
            pct = int((current / total) * 100)
            self.progress_bar.setValue(pct)
            self.count_lbl.setText(f"{current} / {total}")

    def _on_stats(self, gemini: int, github: int, telegram: int, working: int, total: int) -> None:
        self.card_gemini.set_value(gemini)
        self.card_github.set_value(github)
        self.card_telegram.set_value(telegram)
        self.card_working.set_value(working)
        self.card_total.set_value(total)

    def _on_finished(self, success: bool, summary: str) -> None:
        self._set_running_state(False)
        if self.progress_bar.maximum() == 0:
            self.progress_bar.setRange(0, 100)
            self.progress_bar.setValue(100 if success else 0)
        self.status_lbl.setText(summary)


def main() -> int:
    app = QApplication(sys.argv)
    font_family = pick_persian_font_family()
    app.setFont(QFont(font_family, 10))
    app.setLayoutDirection(Qt.LayoutDirection.RightToLeft)

    win = MainWindow(font_family)
    win.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())
