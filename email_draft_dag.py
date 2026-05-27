#Author-astha (as1671)

from __future__ import annotations

import base64
import io
import json
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import psycopg2.extras
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

#config
PG_CONN_ID = "pg_conn"

MINIO_CONN_ID = "minio_conn"
S3_BUCKET     = "retrievaldata"
DRAFT_PREFIX  = "raw/email_drafts"

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


BULL  = "#22c55e"
BEAR  = "#ef4444"
NEUT  = "#64748b"
BLUE  = "#3b82f6"
AMBER = "#f59e0b"
PURP  = "#a78bfa"
CYAN  = "#06b6d4"
ROSE  = "#f43f5e"
BG    = "#0f172a"
PANEL = "#1e293b"
BORD  = "#334155"
TEXT  = "#f1f5f9"
MUTED = "#94a3b8"

TICKER_COLORS = [BLUE, AMBER, BULL, PURP, CYAN, ROSE,
                 "#fb923c", "#34d399", "#e879f9", "#38bdf8"]


def _chart_libs():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mticker
    import numpy as np
    return plt, mticker, np

#db
def _conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def _load_subscriptions(cur):
    cur.execute("SELECT email, ticker FROM email_ticker_subscription ORDER BY email, ticker")
    out = defaultdict(list)
    for email, ticker in cur.fetchall():
        out[email].append(ticker)
    return dict(out)


def _daily_history(cur, ticker, days=30):
    cur.execute("""
        SELECT calc_date, avg_sentiment, sentiment_momentum,
               num_articles, bullish_count, bearish_count,
               mean_return, min_return, max_return,
               divergence_flag, composite_score
        FROM   daily_sentiment_summary
        WHERE  ticker = %s AND calc_date >= CURRENT_DATE - %s
        ORDER  BY calc_date
    """, (ticker, days))
    return [dict(r) for r in cur.fetchall()]


def _weekly_row(cur, ticker):
    cur.execute("""
        SELECT * FROM weekly_sentiment_summary
        WHERE ticker = %s ORDER BY week_start DESC LIMIT 1
    """, (ticker,))
    row = cur.fetchone()
    return dict(row) if row else None


def _headlines(cur, ticker, n=6):
    cur.execute("""
        SELECT
            a.canonical_url,
            a.source_name,
            v.title,
            v.time_published,
            v.overall_sentiment_label,
            v.overall_sentiment_score
        FROM   news_article_versions       v
        JOIN   news_articles               a  ON a.news_article_id = v.news_article_id
        JOIN   news_article_requested_tickers rt ON rt.news_article_version_id = v.news_article_version_id
        JOIN   companies                   c  ON c.company_id = rt.company_id
        WHERE  c.ticker = %s
          AND  v.time_published >= NOW() - INTERVAL '48 hours'
        ORDER  BY v.time_published DESC
        LIMIT  %s
    """, (ticker, n))
    return [dict(r) for r in cur.fetchall()]


def _latest_summaries(cur, tickers):
    if not tickers:
        return []
    cur.execute("""
        SELECT DISTINCT ON (ticker)
            ticker, calc_date, avg_sentiment, composite_score,
            num_articles, bullish_count, bearish_count,
            mean_return, divergence_flag, sentiment_momentum
        FROM   daily_sentiment_summary
        WHERE  ticker = ANY(%s)
        ORDER  BY ticker, calc_date DESC
    """, (tickers,))
    return [dict(r) for r in cur.fetchall()]

#chart helper
def _fig_to_b64(fig):
    plt, _, _ = _chart_libs()
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=140, bbox_inches="tight",
                facecolor=fig.get_facecolor())
    buf.seek(0)
    b64 = base64.b64encode(buf.read()).decode()
    plt.close(fig)
    return b64


def _style(ax, fig=None):
    if fig:
        fig.patch.set_facecolor(BG)
    ax.set_facecolor(PANEL)
    ax.tick_params(colors=TEXT, labelsize=8)
    for lbl in ax.get_xticklabels() + ax.get_yticklabels():
        lbl.set_color(TEXT)
    ax.xaxis.label.set_color(TEXT)
    ax.yaxis.label.set_color(TEXT)
    ax.title.set_color(TEXT)
    for sp in ax.spines.values():
        sp.set_edgecolor(BORD)
    ax.grid(color=BORD, linestyle="--", linewidth=0.4, alpha=0.6)


def _xticks(ax, dates, step=7):
    picks = dates[::step] if len(dates) > step else dates
    ax.set_xticks(picks)
    ax.set_xticklabels([d.strftime("%b %d") for d in picks],
                       rotation=30, ha="right", fontsize=7, color=TEXT)

#charts- for common stonks
def chart_ranking(summaries):
    if not summaries:
        return ""
    plt, _, _ = _chart_libs()
    ranked  = sorted(summaries, key=lambda r: float(r.get("composite_score") or 0), reverse=True)
    tickers = [r["ticker"] for r in ranked]
    scores  = [float(r.get("composite_score") or 0) for r in ranked]
    colors  = [AMBER if i < 5 else NEUT for i in range(len(ranked))]

    fig, ax = plt.subplots(figsize=(7, max(2.8, len(tickers) * 0.4)))
    _style(ax, fig)
    bars = ax.barh(tickers[::-1], scores[::-1], color=colors[::-1],
                   edgecolor=BORD, linewidth=0.4, height=0.62)
    for bar, score in zip(bars, scores[::-1]):
        ax.text(bar.get_width() + 0.003, bar.get_y() + bar.get_height() / 2,
                f"{score:+.4f}", va="center", ha="left", fontsize=7.5,
                color=BULL if score >= 0 else BEAR, fontweight="600")
    ax.axvline(0, color=BORD, linewidth=0.8)
    ax.set_xlabel("Composite Score", color=MUTED, fontsize=8)
    ax.set_xlim(min(min(scores) - 0.06, -0.01), max(scores) + 0.10)
    ax.set_title("All Tracked Tickers — Composite Score Ranking",
                 color=TEXT, fontsize=10, pad=10, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)


def chart_heatmap(summaries):
    if not summaries:
        return ""
    plt, _, np = _chart_libs()
    ranked  = sorted(summaries, key=lambda r: r.get("composite_score") or 0, reverse=True)[:12]
    tickers = [r["ticker"] for r in ranked]
    metrics = [
        ("Composite",  "composite_score"),
        ("Avg Sent",   "avg_sentiment"),
        ("Momentum",   "sentiment_momentum"),
        ("Mean Ret",   "mean_return"),
        ("Articles",   "num_articles"),
    ]
    labels, keys = zip(*metrics)
    data      = np.array([[float(r.get(k) or 0) for k in keys] for r in ranked], dtype=float)
    norm_data = np.zeros_like(data)
    for col in range(data.shape[1]):
        mx = np.abs(data[:, col]).max() or 1
        norm_data[:, col] = data[:, col] / mx

    fig, ax = plt.subplots(figsize=(7, max(2.5, len(tickers) * 0.44)))
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)

    for ri, ticker in enumerate(tickers):
        for ci in range(len(keys)):
            val, nv = data[ri, ci], norm_data[ri, ci]
            if nv >= 0:
                cell = (int(30 + 4*nv),   int(41 + 156*nv), int(59 + 35*nv))
            else:
                cell = (int(30 + 209*abs(nv)), int(41 + 27*abs(nv)), int(59 + 9*abs(nv)))
            ax.add_patch(plt.Rectangle([ci-.5, ri-.5], 1, 1,
                                       color=f"#{cell[0]:02x}{cell[1]:02x}{cell[2]:02x}", zorder=1))
            fmt = str(int(val)) if keys[ci] == "num_articles" else \
                  f"{val*100:+.1f}%" if keys[ci] == "mean_return" else f"{val:+.3f}"
            bright = 0.299*cell[0] + 0.587*cell[1] + 0.114*cell[2]
            ax.text(ci, ri, fmt, ha="center", va="center", fontsize=8,
                    fontweight="600", color="#0f172a" if bright > 110 else TEXT, zorder=2)

    ax.set_xlim(-0.5, len(labels)-.5); ax.set_ylim(-0.5, len(tickers)-.5)
    ax.set_xticks(range(len(labels))); ax.set_xticklabels(labels, fontsize=8.5, color=TEXT, fontweight="600")
    ax.set_yticks(range(len(tickers))); ax.set_yticklabels(tickers, fontsize=8.5, color=TEXT, fontweight="700")
    ax.tick_params(length=0)
    for sp in ax.spines.values(): sp.set_visible(False)
    ax.set_title("Signal Heatmap — Key Metrics Across All Tracked Tickers",
                 color=TEXT, fontsize=10, pad=10, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)


def chart_trend_overlay(histories):
    if not histories:
        return ""
    plt, _, _ = _chart_libs()
    fig, ax = plt.subplots(figsize=(7, 3.2))
    _style(ax, fig)
    ax.axhline(0, color=BORD, linewidth=0.9, zorder=1)
    first_dates = None
    for i, (ticker, history) in enumerate(histories.items()):
        if not history:
            continue
        color  = TICKER_COLORS[i % len(TICKER_COLORS)]
        dates  = [r["calc_date"] for r in history]
        values = [float(r.get("avg_sentiment") or 0) for r in history]
        if first_dates is None:
            first_dates = dates
        ax.plot(dates, values, color=color, linewidth=1.8,
                label=ticker, marker="o", markersize=2.5, zorder=3)
        ax.fill_between(dates, values, alpha=0.08, color=color, zorder=2)
    if first_dates:
        _xticks(ax, first_dates)
    ax.set_ylabel("Avg Sentiment", color=MUTED, fontsize=8)
    ax.legend(fontsize=8, facecolor=PANEL, edgecolor=BORD, labelcolor=TEXT,
              loc="upper left", ncol=min(5, len(histories)))
    ax.set_title("Top 5 Tickers — 30-Day Sentiment Trend Overlay",
                 color=TEXT, fontsize=10, pad=10, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)

#charts for ind stonks
def chart_sentiment_composite(history, ticker):
    if not history:
        return ""
    plt, _, _ = _chart_libs()
    dates  = [r["calc_date"]       for r in history]
    sent   = [float(r["avg_sentiment"] or 0)   for r in history]
    comp   = [float(r["composite_score"] or 0) for r in history]

    fig, ax1 = plt.subplots(figsize=(7, 3))
    _style(ax1, fig)
    ax1.bar(dates, sent, color=[BULL if s >= 0 else BEAR for s in sent],
            alpha=0.75, width=0.7, label="Avg Sentiment")
    ax1.axhline(0, color=BORD, linewidth=0.8)
    ax1.set_ylabel("Avg Sentiment", color=MUTED, fontsize=9)
    ax2 = ax1.twinx()
    ax2.plot(dates, comp, color=BLUE, linewidth=2, marker="o", markersize=3,
             label="Composite Score")
    ax2.set_ylabel("Composite Score", color=BLUE, fontsize=9)
    ax2.tick_params(colors=BLUE, labelsize=8)
    for sp in ax2.spines.values(): sp.set_edgecolor(BORD)
    _xticks(ax1, dates)
    l1, lb1 = ax1.get_legend_handles_labels()
    l2, lb2 = ax2.get_legend_handles_labels()
    ax1.legend(l1+l2, lb1+lb2, fontsize=7, facecolor=PANEL,
               edgecolor=BORD, labelcolor=TEXT, loc="upper left")
    ax1.set_title(f"{ticker} — Sentiment & Composite Score",
                  color=TEXT, fontsize=10, pad=8, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)


def chart_bull_bear(history, ticker):
    if not history:
        return ""
    plt, _, _ = _chart_libs()
    dates   = [r["calc_date"]     for r in history]
    bullish = [float(r["bullish_count"] or 0) for r in history]
    bearish = [float(r["bearish_count"] or 0) for r in history]

    fig, ax = plt.subplots(figsize=(7, 2.4))
    _style(ax, fig)
    ax.fill_between(dates, bullish,               alpha=0.55, color=BULL, label="Bullish")
    ax.fill_between(dates, [-b for b in bearish], alpha=0.55, color=BEAR, label="Bearish")
    ax.axhline(0, color=BORD, linewidth=0.8)
    ax.set_ylabel("Article Count", color=MUTED, fontsize=9)
    _xticks(ax, dates)
    ax.yaxis.set_major_formatter(
        __import__("matplotlib.ticker", fromlist=["FuncFormatter"])
        .FuncFormatter(lambda v, _: str(abs(int(v))))
    )
    ax.legend(fontsize=7, facecolor=PANEL, edgecolor=BORD, labelcolor=TEXT)
    ax.set_title(f"{ticker} — Bullish vs Bearish Article Volume",
                 color=TEXT, fontsize=10, pad=8, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)




def chart_momentum(history, ticker):
    if not history:
        return ""
    plt, _, _ = _chart_libs()
    dates    = [r["calc_date"]          for r in history]
    momentum = [float(r["sentiment_momentum"] or 0) for r in history]

    fig, ax = plt.subplots(figsize=(7, 2))
    _style(ax, fig)
    ax.bar(dates, momentum, color=[BULL if m >= 0 else BEAR for m in momentum],
           alpha=0.85, width=0.7)
    ax.axhline(0, color=BORD, linewidth=0.8)
    ax.set_ylabel("Δ Sentiment", color=MUTED, fontsize=9)
    _xticks(ax, dates)
    ax.set_title(f"{ticker} — Sentiment Momentum",
                 color=TEXT, fontsize=10, pad=8, fontweight="700")
    fig.tight_layout()
    return _fig_to_b64(fig)

#html helpers
BADGE_CFG = {
    "Bullish":          (BULL,        "▲ Bullish"),
    "Somewhat-Bullish": ("#86efac",   "▲ Somewhat Bullish"),
    "Neutral":          (MUTED,       "● Neutral"),
    "Somewhat-Bearish": ("#fca5a5",   "▼ Somewhat Bearish"),
    "Bearish":          (BEAR,        "▼ Bearish"),
}

def _sent_label(s):
    if s >  0.35: return "Bullish"
    if s >  0.10: return "Somewhat-Bullish"
    if s < -0.35: return "Bearish"
    if s < -0.10: return "Somewhat-Bearish"
    return "Neutral"

def _badge(label):
    c, t = BADGE_CFG.get(label or "Neutral", (NEUT, label or "—"))
    return (f'<span style="background:{c}22;color:{c};border:1px solid {c}60;'
            f'padding:2px 8px;border-radius:12px;font-size:11px;font-weight:600;">{t}</span>')

def _kpi(label, value, sub=""):
    return (f'<div style="background:{PANEL};border:1px solid {BORD};border-radius:10px;'
            f'padding:13px 16px;text-align:center;flex:1;min-width:100px;">'
            f'<div style="font-size:10px;color:{MUTED};text-transform:uppercase;letter-spacing:.06em;">{label}</div>'
            f'<div style="font-size:20px;font-weight:700;color:{TEXT};margin:4px 0;">{value}</div>'
            f'<div style="font-size:10px;color:{NEUT};">{sub}</div></div>')

def _img(b64, alt=""):
    if not b64:
        return ""
    return (f'<img src="data:image/png;base64,{b64}" alt="{alt}" '
            f'style="width:100%;max-width:700px;border-radius:8px;margin:6px 0;display:block;"/>')

def _headline_row(h):
    ts    = h.get("time_published")
    ts_s  = ts.strftime("%b %d %H:%M") if isinstance(ts, datetime) else str(ts)[:16]
    score = h.get("overall_sentiment_score") or 0
    sc    = BULL if score > 0.1 else (BEAR if score < -0.1 else NEUT)
    url   = h.get("canonical_url") or "#"
    return (f'<tr>'
            f'<td style="padding:8px 6px;border-bottom:1px solid {PANEL};font-size:11px;color:{MUTED};width:85px;">{ts_s}</td>'
            f'<td style="padding:8px 6px;border-bottom:1px solid {PANEL};">'
            f'<a href="{url}" style="color:#93c5fd;text-decoration:none;font-size:12.5px;font-weight:500;">{h.get("title","—")}</a>'
            f'<div style="font-size:10px;color:{NEUT};margin-top:2px;">{h.get("source_name","")}</div></td>'
            f'<td style="padding:8px 6px;border-bottom:1px solid {PANEL};text-align:right;width:145px;">'
            f'{_badge(h.get("overall_sentiment_label"))}'
            f'<div style="font-size:10px;color:{sc};margin-top:3px;">{score:+.3f}</div></td>'
            f'</tr>')

#html section builder
def build_common_html(top5_tickers, summaries, charts, run_date):
    ranked   = sorted(summaries, key=lambda r: r.get("composite_score") or 0, reverse=True)
    top5rows = [r for r in ranked if r.get("ticker") in top5_tickers]

    stat_cards = "".join(
        f'<div style="background:{PANEL};border:1px solid {BORD};border-radius:10px;'
        f'padding:12px 14px;text-align:center;flex:1;min-width:100px;">'
        f'<div style="font-size:15px;font-weight:800;color:{TEXT};">{r["ticker"]}</div>'
        f'<div style="margin:4px 0;">{_badge(_sent_label(r.get("avg_sentiment") or 0))}</div>'
        f'<div style="font-size:10px;color:{MUTED};">Score <strong style="color:{TEXT};">'
        f'{(r.get("composite_score") or 0):+.4f}</strong></div></div>'
        for r in top5rows[:5]
    )

    def _chart_card(title, b64, alt):
        return (f'<div style="background:{PANEL};border:1px solid {BORD};border-radius:12px;'
                f'padding:16px 18px;margin-bottom:12px;">'
                f'<div style="font-size:10px;color:{MUTED};text-transform:uppercase;'
                f'letter-spacing:.08em;margin-bottom:10px;font-weight:600;">{title}</div>'
                f'{_img(b64, alt)}</div>')

    return (
        f'<div style="margin:0 0 28px;">'
        f'<div style="text-align:center;margin-bottom:18px;">'
        f'<div style="font-size:18px;font-weight:700;color:{TEXT};">Today\'s Top Performers</div>'
        f'</div>'
        f'<div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px;">{stat_cards}</div>'
        + _chart_card("Composite Score Ranking", charts["ranking"], "ranking")
        + _chart_card("Signal Heatmap", charts["heatmap"], "heatmap")
        + _chart_card("Top 5 — 30-Day Sentiment Trend", charts["trends"], "trends")
        + '</div>'
    )


def build_ticker_html(ticker, payload):
    history   = payload.get("history", [])
    weekly    = payload.get("weekly")
    headlines = payload.get("headlines", [])
    today     = history[-1] if history else {}

    avg_s = today.get("avg_sentiment")      or 0
    comp  = today.get("composite_score")    or 0
    mom   = today.get("sentiment_momentum") or 0
    arts  = today.get("num_articles")       or 0
    div_f = today.get("divergence_flag")    or 0
    mret  = today.get("mean_return")        or 0
    wkly  = f"{(weekly.get('avg_sentiment') or 0):+.3f}" if weekly else "—"

    div_banner = (
        f'<div style="background:#7c2d1230;border:1px solid {BEAR};border-radius:8px;'
        f'padding:10px 14px;margin:12px 0;font-size:12px;color:#fca5a5;">'
        f'<strong>Signal Divergence</strong> — Sentiment and return are pointing in '
        f'opposite directions. Monitor closely.</div>'
    ) if div_f else ""

    hdl_rows = "".join(_headline_row(h) for h in headlines) or (
        f'<tr><td colspan="3" style="padding:14px;color:{NEUT};text-align:center;">'
        f'No headlines in the past 48 hours.</td></tr>'
    )

    hdr_div = (
        f'<div style="margin-left:auto;background:#7c2d1240;border:1px solid {BEAR};'
        f'border-radius:6px;padding:3px 9px;font-size:10px;color:#fca5a5;">DIVERGENCE</div>'
    ) if div_f else ""

    charts = (
        _img(chart_sentiment_composite(history, ticker), f"{ticker} sentiment")
        + _img(chart_bull_bear(history, ticker),         f"{ticker} bull/bear")
        + _img(chart_momentum(history, ticker),          f"{ticker} momentum")
    )

    return (
        f'<div style="margin:0 0 22px;border:1px solid {BORD};border-radius:14px;overflow:hidden;">'
        f'<div style="background:{PANEL};padding:14px 20px;display:flex;align-items:center;gap:12px;">'
        f'<div style="font-size:22px;font-weight:800;color:{TEXT};">{ticker}</div>'
        f'{_badge(_sent_label(avg_s))}{hdr_div}</div>'
        f'<div style="padding:18px 20px;background:{BG};">'
        f'<div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px;">'
        + _kpi("Avg Sentiment",  f"{avg_s:+.3f}",      _sent_label(avg_s))
        + _kpi("Composite",      f"{comp:+.4f}",        "today")
        + _kpi("Momentum Δ",     f"{mom:+.3f}",         "vs yesterday")
        + _kpi("Mean Return",    f"{mret*100:+.2f}%",   "daily close")
        + _kpi("Articles",       str(arts),             "today")
        + _kpi("Weekly Avg",     wkly,                  "7-day sentiment")
        + f'</div>{div_banner}{charts}'
        f'<div style="margin-top:18px;">'
        f'<div style="font-size:10px;font-weight:600;color:{MUTED};text-transform:uppercase;'
        f'letter-spacing:.08em;margin-bottom:8px;">Recent Headlines (last 48 h)</div>'
        f'<table style="width:100%;border-collapse:collapse;">'
        f'<colgroup><col style="width:85px;"/><col/><col style="width:145px;"/></colgroup>'
        f'{hdl_rows}</table></div></div></div>'
    )


def build_email_html(email, tickers, common_html, ticker_payloads):
    run_date = datetime.now(timezone.utc).strftime("%A, %B %-d, %Y")
    run_ts   = datetime.now(timezone.utc).strftime("%H:%M UTC")
    name     = email.split("@")[0].replace(".", " ").replace("_", " ").title()

    ticker_sections = "".join(
        build_ticker_html(t, ticker_payloads[t])
        for t in tickers if t in ticker_payloads
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"/>
<title>Pre-Market Briefing — {run_date}</title></head>
<body style="margin:0;padding:0;background:{BG};font-family:'Segoe UI',Arial,sans-serif;color:{TEXT};">
<div style="max-width:740px;margin:0 auto;padding:24px 16px;">

  <div style="background:{PANEL};border:1px solid {BORD};border-radius:12px;padding:20px 24px;margin-bottom:24px;">
    <p style="margin:0 0 8px;font-size:14px;">Dear {name},</p>
    <p style="margin:0 0 8px;font-size:13px;color:{NEUT};">
      Please find below your personalised pre-market intelligence report for
      <strong style="color:#93c5fd;">{', '.join(tickers)}</strong>.
      This briefing summarises the latest sentiment signals, composite scores, and news headlines
      to help you start the trading day informed.
    </p>
    <p style="margin:0;font-size:13px;color:{NEUT};">
      Signals are derived from Alpha Vantage news sentiment data. All figures are indicative only
      and do not constitute financial advice.
    </p>
  </div>

  {common_html}

  <div style="border-top:1px solid {BORD};margin:4px 0 20px;"></div>
  <div style="font-size:12px;font-weight:700;color:{MUTED};text-transform:uppercase;
              letter-spacing:.1em;margin-bottom:16px;">Your Watchlist — Detailed Analysis</div>

  {ticker_sections}

  <div style="background:{PANEL};border:1px solid {BORD};border-radius:10px;padding:16px 20px;margin-top:16px;">
    <p style="margin:0 0 6px;font-size:12px;color:{NEUT};">Kind regards,</p>
    <p style="margin:0 0 12px;font-size:13px;font-weight:600;color:{TEXT};">Market Intelligence Pipeline</p>
    <p style="margin:0;font-size:10px;color:{BORD};">
      Automatically generated · Alpha Vantage data · Not financial advice ·
      © {datetime.now().year} Market Intelligence Pipeline
    </p>
  </div>

</div></body></html>"""

#serealisation
def _serialize(obj):
    return obj.isoformat() if hasattr(obj, "isoformat") else obj


def _fix_dates(obj):
    if isinstance(obj, dict):
        return {k: _fix_dates(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_fix_dates(i) for i in obj]
    if isinstance(obj, str):
        if len(obj) == 10 and obj[4] == "-":
            try: return date.fromisoformat(obj)
            except ValueError: pass
        try: return datetime.fromisoformat(obj)
        except ValueError: pass
    return obj

#task func
def task_create_tables(**_):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conn = PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS email_ticker_subscription (
                    id         SERIAL PRIMARY KEY,
                    email      TEXT NOT NULL,
                    ticker     TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE (email, ticker)
                );
                CREATE INDEX IF NOT EXISTS idx_ets_email
                    ON email_ticker_subscription (email);
                CREATE INDEX IF NOT EXISTS idx_ets_ticker
                    ON email_ticker_subscription (ticker);
            """)

            cur.executemany(
                """INSERT INTO email_ticker_subscription (email, ticker)
                   VALUES (%s, %s) ON CONFLICT DO NOTHING""",
                [
                    ('tim.force@duke.edu',            'AAPL'),
                ]
            )
            logging.info("Synced default subscriptions")

        conn.commit()
        logging.info("create_tables complete")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def task_load_subscribers(ti, **_):
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM email_ticker_subscription")
            total_rows = cur.fetchone()[0]
            logging.info("DEBUG email_ticker_subscription total rows: %d", total_rows)

            cur.execute("SELECT email, ticker FROM email_ticker_subscription ORDER BY email, ticker")
            rows = cur.fetchall()
            logging.info("DEBUG raw subscription rows: %s", rows)

            subs = defaultdict(list)
            for email, ticker in rows:
                subs[email].append(ticker)
            subs = dict(subs)
    finally:
        conn.close()
    logging.info("DEBUG loaded subscriptions: %s", subs)
    logging.info("Loaded %d subscriber(s)", len(subs))
    ti.xcom_push(key="subscriptions", value=subs)


def task_build_ticker_payloads(ti, **_):
    subs        = ti.xcom_pull(task_ids="load_subscribers", key="subscriptions") or {}
    all_tickers = sorted({t for tickers in subs.values() for t in tickers})

    logging.info("DEBUG all_tickers to process: %s", all_tickers)

    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM daily_sentiment_summary")
            total = cur.fetchone()[0]
            logging.info("DEBUG daily_sentiment_summary total rows: %d", total)

            if total > 0:
                cur.execute("""
                    SELECT ticker, COUNT(*), MIN(calc_date), MAX(calc_date)
                    FROM daily_sentiment_summary
                    GROUP BY ticker ORDER BY ticker
                """)
                rows = cur.fetchall()
                logging.info("DEBUG daily_sentiment_summary per ticker: %s", rows)
            else:
                logging.warning("DEBUG daily_sentiment_summary is EMPTY — calculations DAG has not run or produced no rows")

            cur.execute("SELECT COUNT(*) FROM news_article_versions")
            nav = cur.fetchone()[0]
            logging.info("DEBUG news_article_versions total rows: %d", nav)

            cur.execute("SELECT COUNT(*) FROM analytics_metric_values")
            amv = cur.fetchone()[0]
            logging.info("DEBUG analytics_metric_values total rows: %d", amv)

            cur.execute("SELECT ticker, company_id FROM companies ORDER BY ticker")
            companies = cur.fetchall()
            logging.info("DEBUG companies table: %s", companies)
    finally:
        conn.close()

    payloads = {}
    conn = _conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            for ticker in all_tickers:
                history   = [dict(r) for r in _daily_history(cur, ticker)]
                weekly    = dict(_weekly_row(cur, ticker) or {}) or None
                headlines = [dict(r) for r in _headlines(cur, ticker)]
                logging.info(
                    "DEBUG ticker=%s history_rows=%d weekly=%s headlines=%d",
                    ticker, len(history), "yes" if weekly else "no", len(headlines)
                )
                payloads[ticker] = {
                    "history":   history,
                    "weekly":    weekly,
                    "headlines": headlines,
                }
    finally:
        conn.close()

    ti.xcom_push(key="ticker_payloads",
                 value=json.loads(json.dumps(payloads, default=_serialize)))
    logging.info("Payloads built for: %s", all_tickers)


def task_build_common_section(ti, **_):
    subs         = ti.xcom_pull(task_ids="load_subscribers",     key="subscriptions")   or {}
    raw_payloads = ti.xcom_pull(task_ids="build_ticker_payloads",key="ticker_payloads") or {}
    all_tickers  = sorted({t for tickers in subs.values() for t in tickers})

    logging.info("DEBUG build_common_section all_tickers: %s", all_tickers)

    conn = _conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            summaries = [dict(r) for r in _latest_summaries(cur, all_tickers)]
    finally:
        conn.close()

    logging.info("DEBUG summaries count: %d", len(summaries))
    if summaries:
        for s in summaries:
            logging.info("DEBUG summary row: ticker=%s calc_date=%s avg_sentiment=%s composite=%s",
                         s.get('ticker'), s.get('calc_date'), s.get('avg_sentiment'), s.get('composite_score'))
    else:
        logging.warning("DEBUG summaries is EMPTY — no data in daily_sentiment_summary for these tickers")

    if not summaries:
        ti.xcom_push(key="common_html", value="")
        return

    ranked = sorted(summaries, key=lambda r: r.get("composite_score") or 0, reverse=True)
    top5   = [r["ticker"] for r in ranked[:5]]

    top5_histories = {
        t: _fix_dates(raw_payloads.get(t, {}).get("history", []))
        for t in top5
    }

    charts = {
        "ranking": chart_ranking(_fix_dates(ranked)),
        "heatmap": chart_heatmap(_fix_dates(ranked)),
        "trends":  chart_trend_overlay(top5_histories),
    }

    run_date   = datetime.now(timezone.utc).strftime("%A, %B %-d, %Y")
    common_html = build_common_html(top5, summaries, charts, run_date)
    ti.xcom_push(key="common_html", value=common_html)
    logging.info("Common section built (%d chars)", len(common_html))


def task_draft_subscriber_emails(ti, **_):
    subs         = ti.xcom_pull(task_ids="load_subscribers",     key="subscriptions")   or {}
    raw_payloads = ti.xcom_pull(task_ids="build_ticker_payloads",key="ticker_payloads") or {}
    common_html  = ti.xcom_pull(task_ids="build_common_section", key="common_html")     or ""

    ticker_payloads = _fix_dates(raw_payloads)
    run_date        = datetime.now(timezone.utc).strftime("%b %-d, %Y")
    drafts          = []

    for email, tickers in subs.items():
        drafts.append({
            "to":         email,
            "subject":    f"Pre-Market Briefing | {', '.join(tickers)} | {run_date}",
            "html":       build_email_html(email, tickers, common_html, ticker_payloads),
            "tickers":    tickers,
            "drafted_at": datetime.now(timezone.utc).isoformat(),
        })
        logging.info("Drafted email for %s", email)

    ti.xcom_push(key="drafts", value=drafts)
    logging.info("Total drafts: %d", len(drafts))


def task_store_drafts_to_minio(ti, **_):
    drafts   = ti.xcom_pull(task_ids="draft_subscriber_emails", key="drafts") or []
    hook     = S3Hook(aws_conn_id=MINIO_CONN_ID)
    date_str = datetime.now(timezone.utc).strftime("%Y%m%d")

    for draft in drafts:
        safe = draft["to"].replace("@", "_at_").replace(".", "_")
        key  = f"{DRAFT_PREFIX}/{date_str}/{safe}.json"
        hook.load_string(string_data=json.dumps(draft, ensure_ascii=False),
                         key=key, bucket_name=S3_BUCKET, replace=True)
        logging.info("Stored → s3://%s/%s", S3_BUCKET, key)

#dag
with DAG(
    dag_id="email_draft_dag",
    default_args=DEFAULT_ARGS,
    description="Personalised pre-market emails with charts; stores drafts in MinIO.",
    schedule=None,
    start_date=datetime(2026, 4, 21),
    catchup=False,
    tags=["email", "market", "sentiment", "draft"],
) as dag:

    t0 = PythonOperator(task_id="create_tables",           python_callable=task_create_tables)
    t1 = PythonOperator(task_id="load_subscribers",        python_callable=task_load_subscribers)
    t2 = PythonOperator(task_id="build_ticker_payloads",   python_callable=task_build_ticker_payloads)
    t3 = PythonOperator(task_id="build_common_section",    python_callable=task_build_common_section)
    t4 = PythonOperator(task_id="draft_subscriber_emails", python_callable=task_draft_subscriber_emails)
    t5 = PythonOperator(task_id="store_drafts_to_minio",   python_callable=task_store_drafts_to_minio)

    t0 >> t1 >> t2 >> t3 >> t4 >> t5