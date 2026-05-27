#Aurthor: Astha
import os
import io
import base64
import psycopg2
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import matplotlib.dates as mdates
import matplotlib.ticker as mticker
from datetime import datetime

# postgres config
PG = dict(host="localhost", port=5432, dbname="market_sentiments", user="astha", password="")

OUTPUT_DIR = "email_drafts"
os.makedirs(OUTPUT_DIR, exist_ok=True)

C = dict(
    bg      = "#0d1117",
    card    = "#161b22",
    border  = "#30363d",
    accent  = "#58a6ff",
    green   = "#3fb950",
    red     = "#f85149",
    yellow  = "#d29922",
    muted   = "#8b949e",
    white   = "#e6edf3",
)


# db
def get_conn():
    return psycopg2.connect(**PG)


def fetch_subscribers() -> list[dict]:
    """Rreturn email and ticker"""
    with get_conn() as c, c.cursor() as cur:
        cur.execute("""
            SELECT email, ARRAY_AGG(ticker ORDER BY ticker)
            FROM   email_ticker_subscription
            GROUP  BY email
            ORDER  BY email
        """)
        return [{"email": r[0], "tickers": list(r[1])} for r in cur.fetchall()]


def fetch_sentiment_trend(ticker: str, days: int = 7) -> list[tuple]:
    with get_conn() as c, c.cursor() as cur:
        cur.execute("""
            SELECT
                DATE(na.time_published)          AS pub_date,
                AVG(ats.ticker_sentiment_score)  AS avg_score,
                COUNT(*)                         AS articles
            FROM   article_ticker_sentiment ats
            JOIN   news_articles na ON na.id = ats.article_id
            WHERE  ats.ticker = %s
              AND  na.time_published >= NOW() - INTERVAL '%s days'
            GROUP  BY DATE(na.time_published)
            ORDER  BY pub_date
        """, (ticker, days))
        return cur.fetchall()


def fetch_headlines(ticker: str, limit: int = 4) -> list[tuple]:
    """
    highest absolute sentiment score from last 24 h.
    """
    with get_conn() as c, c.cursor() as cur:
        cur.execute("""
            SELECT
                na.article_title,
                na.source,
                na.overall_sentiment_label,
                ats.ticker_sentiment_score,
                na.url
            FROM   article_ticker_sentiment ats
            JOIN   news_articles na ON na.id = ats.article_id
            WHERE  ats.ticker = %s
              AND  na.time_published >= NOW() - INTERVAL '1 days'
            ORDER  BY ABS(ats.ticker_sentiment_score) DESC
            LIMIT  %s
        """, (ticker, limit))
        return cur.fetchall()


def fetch_inst_summary(ticker: str) -> tuple | None:
    """
    latest row from institutional_summary:
    """
    with get_conn() as c, c.cursor() as cur:
        cur.execute("""
            SELECT
                holders_with_increased_holdings,
                shares_with_increased_holdings,
                holders_with_decreased_holdings,
                shares_with_decreased_holdings,
                holders_with_unchanged_holdings,
                shares_with_unchanged_holdings,
                total_institutional_ownership_percentage
            FROM   institutional_summary
            WHERE  symbol = %s
            ORDER  BY id DESC
            LIMIT  1
        """, (ticker,))
        return cur.fetchone()


def fetch_top_holders(ticker: str, limit: int = 5) -> list[tuple]:
    """
    from institutional_holder_details, sorted by shares_held desc.
    """
    with get_conn() as c, c.cursor() as cur:
        cur.execute("""
            SELECT
                holder_name,
                shares_held,
                shares_changed,
                change_type
            FROM   institutional_holder_details
            WHERE  symbol = %s
            ORDER  BY shares_held DESC
            LIMIT  %s
        """, (ticker, limit))
        return cur.fetchall()

def _fig_to_b64(fig) -> str:
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", dpi=130,
                facecolor=fig.get_facecolor())
    buf.seek(0)
    b64 = base64.b64encode(buf.read()).decode()
    plt.close(fig)
    return b64


def chart_sentiment_trend(ticker: str, rows: list[tuple]) -> str | None:
    """
    Dual-axis dark chart:
      Bars  → avg sentiment score per day (green = positive, red = negative)
      Line  → article count per day (blue)
    """
    if not rows:
        return None

    dates      = [r[0] for r in rows]
    scores     = [float(r[1]) for r in rows]
    counts     = [int(r[2])   for r in rows]
    bar_colors = [C["green"] if s >= 0 else C["red"] for s in scores]

    fig, ax1 = plt.subplots(figsize=(7.5, 3.2), facecolor=C["bg"])
    ax1.set_facecolor(C["bg"])

    ax1.bar(dates, scores, color=bar_colors, alpha=0.85, width=0.6, zorder=2)
    ax1.axhline(0, color=C["muted"], linewidth=0.8, linestyle="--", zorder=1)
    ax1.set_ylim(-1, 1)
    ax1.set_ylabel("Sentiment Score", color=C["muted"], fontsize=9)
    ax1.tick_params(colors=C["muted"], labelsize=8)
    for spine in ax1.spines.values():
        spine.set_color(C["border"])
    ax1.yaxis.set_major_formatter(mticker.FormatStrFormatter("%.1f"))

    ax2 = ax1.twinx()
    ax2.set_facecolor(C["bg"])
    ax2.plot(dates, counts, color=C["accent"], marker="o",
             linewidth=1.8, markersize=5, zorder=3)
    ax2.set_ylabel("Article Count", color=C["accent"], fontsize=9)
    ax2.tick_params(colors=C["accent"], labelsize=8)
    for spine in ax2.spines.values():
        spine.set_color(C["border"])

    ax1.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    fig.autofmt_xdate(rotation=25)
    ax1.tick_params(axis="x", colors=C["muted"])

    ax1.set_title(f"{ticker}  ·  7-Day Sentiment Trend",
                  color=C["white"], fontsize=11, fontweight="bold", pad=10)

    patches = [
        mpatches.Patch(color=C["green"],  label="Positive"),
        mpatches.Patch(color=C["red"],    label="Negative"),
        mpatches.Patch(color=C["accent"], label="Article count"),
    ]
    ax1.legend(handles=patches, fontsize=8, facecolor=C["card"],
               labelcolor=C["muted"], loc="upper left", framealpha=0.9,
               edgecolor=C["border"])

    fig.tight_layout(pad=1.2)
    return _fig_to_b64(fig)


def chart_inst_donut(ticker: str, row: tuple | None) -> str | None:
    """
    Donut chart: proportion of holders that increased / decreased / unchanged.
    Centre label shows total institutional ownership %.
    """
    if not row:
        return None

    inc, inc_sh, dec, dec_sh, unch, unch_sh, own_pct = row
    raw = [(inc, f"Increased\n{inc:,}", C["green"]),
           (dec, f"Decreased\n{dec:,}", C["red"]),
           (unch, f"Unchanged\n{unch:,}", C["yellow"])]
    filtered = [(v, l, c) for v, l, c in raw if v > 0]
    if not filtered:
        return None

    values, labels, colors = zip(*filtered)

    fig, ax = plt.subplots(figsize=(4.2, 3.4), facecolor=C["bg"])
    ax.set_facecolor(C["bg"])

    wedges, _, autotexts = ax.pie(
        values, colors=colors, autopct="%1.0f%%", startangle=90,
        wedgeprops=dict(width=0.52, edgecolor=C["bg"], linewidth=2),
        pctdistance=0.76,
    )
    for at in autotexts:
        at.set(color=C["bg"], fontsize=9, fontweight="bold")

    ax.text(0,  0.08, own_pct,         ha="center", va="center",
            color=C["white"], fontsize=11, fontweight="bold")
    ax.text(0, -0.18, "inst. owned",   ha="center", va="center",
            color=C["muted"], fontsize=8)

    ax.set_title(f"{ticker}  ·  Holder Activity",
                 color=C["white"], fontsize=11, fontweight="bold", pad=10)

    patches = [mpatches.Patch(color=c, label=l) for _, l, c in filtered]
    ax.legend(handles=patches, fontsize=7.5, facecolor=C["card"],
              labelcolor=C["muted"], loc="lower center",
              bbox_to_anchor=(0.5, -0.14), ncol=3, framealpha=0.9,
              edgecolor=C["border"])

    fig.tight_layout(pad=1.0)
    return _fig_to_b64(fig)


def chart_top_holders(ticker: str, rows: list[tuple]) -> str | None:
    """
    Horizontal bar chart of top institutional holders by shares held.
    Bar colour = green (increased) / red (decreased) / yellow (unchanged) / blue (new).
    Delta labels printed beside each bar.
    """
    if not rows:
        return None

    change_color = {
        "Increased":    C["green"],
        "Decreased":    C["red"],
        "Unchanged":    C["yellow"],
        "New Position": C["accent"],
    }

    names      = [r[0].split("/")[0].strip()[:26] for r in rows]
    shares     = [r[1] for r in rows]
    changes    = [r[2] for r in rows]
    bar_colors = [change_color.get(r[3], C["muted"]) for r in rows]

    # Reverse so largest is at top
    names, shares, changes, bar_colors = (
        list(reversed(x)) for x in (names, shares, changes, bar_colors)
    )

    fig, ax = plt.subplots(figsize=(7.5, 3.2), facecolor=C["bg"])
    ax.set_facecolor(C["bg"])

    bars = ax.barh(names, shares, color=bar_colors, alpha=0.85,
                   height=0.55, zorder=2)
    ax.set_xlabel("Shares Held", color=C["muted"], fontsize=9)
    ax.tick_params(colors=C["muted"], labelsize=8)
    for spine in ax.spines.values():
        spine.set_color(C["border"])
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(
        lambda x, _: f"{x/1e6:.1f}M" if x >= 1e6 else f"{x/1e3:.0f}K"))

    for bar, chg in zip(bars, changes):
        sign  = "+" if chg >= 0 else ""
        label = (f"  {sign}{chg/1e6:.2f}M" if abs(chg) >= 1e6
                 else f"  {sign}{chg/1e3:.1f}K")
        ax.text(bar.get_width(), bar.get_y() + bar.get_height() / 2,
                label, va="center", color=C["muted"], fontsize=7.5)

    ax.set_title(f"{ticker}  ·  Top Institutional Holders",
                 color=C["white"], fontsize=11, fontweight="bold", pad=10)

    patches = [
        mpatches.Patch(color=C["green"],  label="Increased"),
        mpatches.Patch(color=C["red"],    label="Decreased"),
        mpatches.Patch(color=C["yellow"], label="Unchanged"),
        mpatches.Patch(color=C["accent"], label="New Position"),
    ]
    ax.legend(handles=patches, fontsize=8, facecolor=C["card"],
              labelcolor=C["muted"], loc="lower right", framealpha=0.9,
              edgecolor=C["border"])

    fig.tight_layout(pad=1.2)
    return _fig_to_b64(fig)



# HTML 
LABEL_COLOR = {
    "Bullish":          "#3fb950",
    "Somewhat-Bullish": "#82e0aa",
    "Neutral":          "#8b949e",
    "Somewhat-Bearish": "#f1948a",
    "Bearish":          "#f85149",
}


def img_tag(b64: str | None, extra_style: str = "") -> str:
    if not b64:
        return ("<p style='color:#8b949e;font-size:12px;padding:8px 0;'>"
                "⏳ No data available yet — will populate once ingestion runs.</p>")
    return (f'<img src="data:image/png;base64,{b64}" '
            f'style="width:100%;border-radius:8px;margin-top:6px;{extra_style}"/>')


def section_label(text: str) -> str:
    return (f'<p style="margin:18px 0 6px;font-size:10px;font-weight:700;'
            f'letter-spacing:1.2px;text-transform:uppercase;color:#8b949e;">'
            f'{text}</p>')


def headlines_block(rows: list[tuple]) -> str:
    if not rows:
        return ("<p style='color:#8b949e;font-size:12px;'>"
                "No headlines in the last 24 hours.</p>")
    out = ""
    for title, source, sent_label, score, url in rows:
        color  = LABEL_COLOR.get(sent_label, "#8b949e")
        arrow  = "▲" if score >= 0 else "▼"
        out += f"""
        <div style="border-left:3px solid {color};padding:8px 12px;
                    margin-bottom:8px;background:#0d1117;border-radius:0 6px 6px 0;">
          <a href="{url}"
             style="color:#e6edf3;font-size:13px;font-weight:500;
                    text-decoration:none;line-height:1.45;">
            {title}
          </a>
          <div style="margin-top:3px;font-size:11px;color:#8b949e;">
            {source}
            &nbsp;·&nbsp;
            <span style="color:{color};">{arrow} {sent_label}</span>
            &nbsp;·&nbsp;score {score:+.3f}
          </div>
        </div>"""
    return out


def ticker_section(ticker: str) -> str:
    """Build the full HTML block for one ticker."""
    sent_rows    = fetch_sentiment_trend(ticker)
    head_rows    = fetch_headlines(ticker)
    inst_summary = fetch_inst_summary(ticker)
    top_holders  = fetch_top_holders(ticker)

    sent_b64    = chart_sentiment_trend(ticker, sent_rows)
    donut_b64   = chart_inst_donut(ticker, inst_summary)
    holders_b64 = chart_top_holders(ticker, top_holders)

    return f"""
    <div style="background:#161b22;border:1px solid #30363d;border-radius:10px;
                padding:22px 22px 18px;margin-bottom:22px;">

      <h2 style="margin:0 0 2px;font-size:20px;color:#e6edf3;font-family:monospace;
                 letter-spacing:.5px;">
        {ticker}
      </h2>
      <p style="margin:0 0 10px;font-size:12px;color:#8b949e;">
        Institutional &amp; sentiment signals
      </p>

      {section_label("7-Day Sentiment Trend")}
      {img_tag(sent_b64)}

      {section_label("Today's Headlines")}
      {headlines_block(head_rows)}

      {section_label("Institutional Activity")}
      <div style="display:flex;gap:14px;flex-wrap:wrap;align-items:flex-start;">
        <div style="flex:1;min-width:220px;">{img_tag(donut_b64)}</div>
        <div style="flex:2;min-width:280px;">{img_tag(holders_b64)}</div>
      </div>

    </div>"""


def build_email_html(email: str, tickers: list[str]) -> str:
    today  = datetime.now().strftime("%A, %B %d %Y")
    pills  = "".join(
        f'<span style="display:inline-block;background:#21262d;color:#58a6ff;'
        f'padding:3px 10px;border-radius:20px;font-size:12px;margin:3px 4px 0 0;">'
        f'{t}</span>'
        for t in tickers
    )
    blocks = "".join(ticker_section(t) for t in tickers)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1.0">
  <title>Pre-Market Briefing · {today}</title>
</head>
<body style="margin:0;padding:0;background:#0d1117;
             font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Arial,sans-serif;">
<div style="max-width:700px;margin:0 auto;padding:24px 16px;">

  <!-- ── Header ── -->
  <div style="background:linear-gradient(135deg,#1f2937 0%,#111827 100%);
              border:1px solid #30363d;border-radius:12px;
              padding:28px 30px;margin-bottom:22px;">
    <p style="margin:0 0 6px;font-size:10px;font-weight:700;letter-spacing:1.5px;
              text-transform:uppercase;color:#58a6ff;">
      Pre-Market Briefing
    </p>
    <h1 style="margin:0 0 4px;font-size:24px;color:#e6edf3;font-weight:700;">
      Good Morning 👋
    </h1>
    <p style="margin:0 0 16px;font-size:13px;color:#8b949e;">{today}</p>
    <div>{pills}</div>
  </div>

  <!-- ── Ticker Sections ── -->
  {blocks}

  <!-- ── Footer ── -->
  <div style="text-align:center;padding:18px 0 6px;font-size:11px;color:#484f58;
              border-top:1px solid #21262d;">
    Market Sentiments Pipeline · Data via Alpha Vantage · Pre-market delivery
  </div>

</div>
</body>
</html>"""


def generate_all_drafts():
    subscribers = fetch_subscribers()
    print(f"Generating drafts for {len(subscribers)} subscribers …\n")

    for sub in subscribers:
        email, tickers = sub["email"], sub["tickers"]
        print(f"  [{email}]  →  {', '.join(tickers)}")

        html = build_email_html(email, tickers)

        # One HTML file per subscriber — teammate reads & sends
        safe = email.replace("@", "_at_").replace(".", "_")
        path = os.path.join(OUTPUT_DIR, f"{safe}.html")
        with open(path, "w", encoding="utf-8") as f:
            f.write(html)
        print(f"    ✅  {path}")

    print(f"\nAll done — {len(subscribers)} drafts saved to /{OUTPUT_DIR}/")


if __name__ == "__main__":
    generate_all_drafts()