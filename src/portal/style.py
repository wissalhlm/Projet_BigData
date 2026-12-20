"""Elements visuels communs du portail - theme clair 'aviation'
(ciel, trajectoires en pointilles, cartes d'embarquement, feux de piste)."""
from __future__ import annotations

import html

import altair as alt
import streamlit as st

NAVY, SKY, SKY_LIGHT, ORANGE, GREEN, RED, GREY = (
    "#0F2A47", "#0A6FD6", "#5AB0F5", "#F28C28", "#12A37A", "#D64545", "#6B7F99")

# Silhouette d'avion vue de dessus (dessin original, nez vers le haut)
PLANE_PATH = ("M12 1.5c.9 0 1.4 1.1 1.4 2.4V9l7.6 4.4v2l-7.6-2.3v4.6l2.2 1.6v1.6L12 20l-3.6.9"
              "v-1.6l2.2-1.6v-4.6L3 15.4v-2L10.6 9V3.9c0-1.3.5-2.4 1.4-2.4z")


def plane_svg(size: int = 22, color: str = SKY, rotate: int = 90) -> str:
    return (f'<svg width="{size}" height="{size}" viewBox="0 0 24 24" '
            f'style="transform:rotate({rotate}deg)"><path fill="{color}" d="{PLANE_PATH}"/></svg>')


CSS = f"""
<style>
.block-container {{padding-top: 1.6rem; max-width: 1240px;}}
section[data-testid="stSidebar"] {{
  background: linear-gradient(180deg, #DDEBFA 0%, #EEF5FD 55%, #F7FAFE 100%);}}
h2, h3 {{color: {NAVY};}}

/* ---- bandeau d'accueil : ciel + trajectoire ---- */
.fd-hero {{position: relative; overflow: hidden; padding: 2rem 2.2rem 2.2rem; border-radius: 22px;
  background: linear-gradient(115deg, #0A6FD6 0%, #3B95E8 45%, #8CCBF7 100%);
  box-shadow: 0 10px 30px rgba(10,111,214,.18); margin-bottom: 1.6rem;}}
.fd-hero h1 {{margin: 0; font-size: 2.3rem; color: #fff; letter-spacing: -.01em;}}
.fd-hero p {{margin: .5rem 0 0; color: #EAF4FF; font-size: 1.05rem; max-width: 640px;}}
.fd-hero .sky {{position: absolute; right: 0; top: 0; height: 100%; width: 55%; pointer-events: none;}}
.fd-tag {{display: inline-block; margin: .9rem .45rem 0 0; padding: .2rem .75rem; border-radius: 999px;
  font-size: .8rem; color: #fff; background: rgba(255,255,255,.18); border: 1px solid rgba(255,255,255,.45);}}

/* ---- en-tete de page : titre + trajectoire en pointilles ---- */
.fd-head {{display: flex; align-items: center; gap: .8rem; margin: .2rem 0 1.2rem;}}
.fd-head .ico {{width: 46px; height: 46px; border-radius: 14px; display: flex; align-items: center;
  justify-content: center; background: #fff; box-shadow: 0 4px 14px rgba(15,42,71,.10);}}
.fd-head h2 {{margin: 0; font-size: 1.7rem;}}
.fd-head p {{margin: .1rem 0 0; color: {GREY}; font-size: .95rem;}}
.fd-route {{height: 0; border-top: 2px dashed #B9D6F3; margin: .4rem 0 1.4rem; position: relative;}}
.fd-route span {{position: absolute; right: 0; top: -12px; background: #F5F9FD; padding-left: 6px;}}

/* ---- cartes d'embarquement (KPI) ---- */
.fd-pass {{display: flex; background: #fff; border-radius: 16px; height: 100%;
  box-shadow: 0 4px 16px rgba(15,42,71,.07); border: 1px solid #E1ECF8; overflow: hidden;}}
.fd-pass .main {{flex: 1; padding: .95rem 1rem .9rem 1.1rem;}}
.fd-pass .stub {{width: 34px; border-left: 2px dashed #D3E3F4; display: flex; align-items: center;
  justify-content: center; background: #F3F8FE;}}
.fd-pass .label {{color: {GREY}; font-size: .74rem; text-transform: uppercase; letter-spacing: .08em;}}
.fd-pass .value {{color: {NAVY}; font-size: 1.7rem; font-weight: 700; margin-top: .2rem; line-height: 1.15;}}
.fd-pass .hint {{color: {ORANGE}; font-size: .8rem; margin-top: .25rem;}}

/* ---- cartes de contenu ---- */
.fd-card {{background: #fff; border-radius: 16px; padding: 1.05rem 1.2rem; height: 100%;
  box-shadow: 0 4px 16px rgba(15,42,71,.06); border: 1px solid #E1ECF8;}}
.fd-card h4 {{margin: 0 0 .4rem; color: {NAVY}; font-size: 1.05rem;}}
.fd-card p, .fd-card li {{margin: 0; color: #4A5F78; font-size: .92rem;}}
.fd-card ul {{margin: .2rem 0 0; padding-left: 1.1rem;}}
.fd-badge {{display: inline-block; margin-top: .65rem; padding: .12rem .6rem; border-radius: 999px;
  font-size: .74rem; font-weight: 600;}}
.fd-badge.batch, .fd-badge.ok {{background: #E3F7F0; color: {GREEN};}}
.fd-badge.stream, .fd-badge.warn {{background: #FFF1E3; color: #C46A12;}}
.fd-badge.todo, .fd-badge.ko {{background: #FDE8E8; color: {RED};}}
.fd-badge.info {{background: #E6F1FC; color: {SKY};}}

/* ---- etapes du pipeline ---- */
.fd-flow {{display: flex; align-items: stretch; gap: .3rem; flex-wrap: nowrap;}}
.fd-step {{flex: 1; min-width: 0; background: #fff; border-radius: 16px; padding: .9rem 1rem;
  border: 1px solid #E1ECF8; box-shadow: 0 4px 14px rgba(15,42,71,.06); border-top: 4px solid var(--c);}}
.fd-step .t {{font-weight: 700; color: {NAVY};}}
.fd-step .n {{font-size: 1.35rem; font-weight: 700; color: var(--c); margin: .2rem 0;}}
.fd-step .d {{font-size: .82rem; color: {GREY};}}
.fd-arrow {{display: flex; align-items: center;}}

/* ---- voyants de supervision ---- */
.fd-dot {{display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: .4rem;}}
.fd-dot.on {{background: {GREEN}; box-shadow: 0 0 0 4px rgba(18,163,122,.15);}}
.fd-dot.off {{background: #B8C4D3;}}
.fd-svc {{display: flex; align-items: center; justify-content: space-between; margin-bottom: .8rem;}}
.fd-svc a {{font-size: .82rem; font-weight: 600; color: {SKY}; text-decoration: none; padding: .25rem .7rem;
  border-radius: 8px; background: #E6F1FC; white-space: nowrap;}}
.fd-svc a.off {{color: #9AAABD; background: #F0F3F7; pointer-events: none;}}
table.fd-table {{width: 100%; border-collapse: separate; border-spacing: 0; background: #fff; border-radius: 14px;
  overflow: hidden; border: 1px solid #E1ECF8; box-shadow: 0 4px 16px rgba(15,42,71,.06); font-size: .88rem;}}
table.fd-table th {{text-align: left; background: #F3F8FE; color: {GREY}; font-weight: 600; padding: .6rem .8rem;}}
table.fd-table td {{padding: .6rem .8rem; border-top: 1px solid #EEF3F9; color: {NAVY}; vertical-align: top;}}
.fd-note {{color: {GREY}; font-size: .85rem;}}
</style>
"""

_SKY_SVG = f"""
<svg class="sky" viewBox="0 0 600 220" preserveAspectRatio="xMaxYMid slice">
  <g fill="#fff" opacity=".22">
    <ellipse cx="470" cy="60" rx="70" ry="16"/><ellipse cx="510" cy="48" rx="40" ry="16"/>
    <ellipse cx="300" cy="170" rx="80" ry="15"/><ellipse cx="340" cy="158" rx="42" ry="15"/>
  </g>
  <path d="M230 205 C 330 195, 410 130, 520 40" stroke="#fff" stroke-width="2.5"
        stroke-dasharray="8 9" fill="none" opacity=".75"/>
  <circle cx="230" cy="205" r="5" fill="#fff" opacity=".9"/>
  <g transform="translate(507,27) rotate(62) scale(1.6)">
    <path fill="#fff" d="{PLANE_PATH}"/>
  </g>
</svg>
"""


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def hero(title: str, subtitle: str, tags: list[str] | None = None) -> None:
    tags_html = "".join(f'<span class="fd-tag">{html.escape(t)}</span>' for t in tags or [])
    st.markdown(f'<div class="fd-hero">{_SKY_SVG}<h1>{html.escape(title)}</h1>'
                f'<p>{html.escape(subtitle)}</p>{tags_html}</div>', unsafe_allow_html=True)


def page_header(title: str, subtitle: str, rotate: int = 45) -> None:
    st.markdown(
        f'<div class="fd-head"><div class="ico">{plane_svg(26, SKY, rotate)}</div>'
        f'<div><h2>{html.escape(title)}</h2><p>{html.escape(subtitle)}</p></div></div>'
        f'<div class="fd-route"><span>{plane_svg(18, SKY_LIGHT, 90)}</span></div>',
        unsafe_allow_html=True)


def kpi(label: str, value: str, hint: str = "") -> None:
    hint_html = f'<div class="hint">{html.escape(hint)}</div>' if hint else ""
    st.markdown(
        f'<div class="fd-pass"><div class="main"><div class="label">{html.escape(label)}</div>'
        f'<div class="value">{html.escape(value)}</div>{hint_html}</div>'
        f'<div class="stub">{plane_svg(16, "#9CC6EE", 0)}</div></div>', unsafe_allow_html=True)


def card(title: str, text: str = "", badge: str = "", badge_kind: str = "info",
         items: list[str] | None = None) -> None:
    badge_html = f'<span class="fd-badge {badge_kind}">{html.escape(badge)}</span>' if badge else ""
    text_html = f"<p>{html.escape(text)}</p>" if text else ""
    items_html = ("<ul>" + "".join(f"<li>{html.escape(i)}</li>" for i in items) + "</ul>") if items else ""
    st.markdown(f'<div class="fd-card"><h4>{html.escape(title)}</h4>{text_html}{items_html}'
                f'{badge_html}</div>', unsafe_allow_html=True)


def badge(text: str, kind: str = "info") -> str:
    return f'<span class="fd-badge {kind}" style="margin-top:0">{html.escape(text)}</span>'


def space() -> None:
    st.markdown("<div style='height:.6rem'></div>", unsafe_allow_html=True)


# ---- formats francais ----
def fr_int(n) -> str:
    return f"{int(n):,}".replace(",", "\u202f")


def fr_pct(x, digits: int = 1) -> str:
    return f"{float(x) * 100:.{digits}f}".replace(".", ",") + " %"


def fr_num(x, digits: int = 1) -> str:
    return f"{float(x):.{digits}f}".replace(".", ",")


# ---- graphiques Altair au theme du portail ----
def style_chart(chart: alt.Chart, height: int = 300) -> alt.Chart:
    return (chart.properties(height=height)
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor=GREY, titleColor=NAVY, gridColor="#E6EEF7", domainColor="#C9D8E8",
                            labelFontSize=11, titleFontSize=12, titleFontWeight="normal")
            .configure_legend(labelColor=NAVY, titleColor=NAVY)
            .configure_title(color=NAVY, fontSize=14, anchor="start"))
