import functools
import logging

import streamlit as st
from pymongo.errors import PyMongoError

from dashboard.services.data import mode


def heading(title, subtitle, icon):
    st.subheader(f":material/{icon}:  {title}")
    st.caption(subtitle)


def feed(function=None, *, playback=False):
    if function is None:
        return functools.partial(feed, playback=playback)

    @functools.wraps(function)
    def safe():
        try:
            function()
        except PyMongoError as exc:
            logging.warning("mongo_read_failed type=%s", type(exc).__name__)
            st.error("SERVICE INDISPONIBLE · MongoDB ne répond pas. Les données Gold restent consultables.")
    interval = "10s" if mode() == "live" else None
    if playback and mode() == "replay" and st.session_state.get("playing"):
        interval = "1s"
    return st.fragment(run_every=interval)(safe)


def metrics(items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value, border=False)


def number(n):
    return f"{n:,}".replace(",", " ")


def download(frame, name):
    # Prevent spreadsheet interpretation of untrusted callsigns as formulas.
    safe = frame.copy()
    for c in safe.select_dtypes(include=["object", "string"]):
        safe[c] = safe[c].map(lambda x: "'" + x if isinstance(x, str) and x.lstrip().startswith(("=", "+", "-", "@")) else x)
    st.download_button("Exporter en CSV", safe.to_csv(index=False).encode("utf-8-sig"),
                       name + ".csv", "text/csv", icon=":material/download:")


def empty():
    st.info("Aucune observation dans cette sélection. Vérifiez le mode et les filtres dans la barre latérale.")


def palette():
    if st.session_state.get("night"):
        return ["#36dfc6", "#73b4ff", "#c5a0ff", "#ffc65a", "#ff8198"]
    return ["#008478", "#285ede", "#8347cb", "#b56800", "#c32f51"]


def chart(fig, *, host=st, key=None, width="stretch", theme=None):
    dark = st.session_state.get("night", False)
    ink, line, surface = ("#eff6ff", "#2b4561", "#10243a") if dark else ("#10243c", "#dbe5ee", "#ffffff")
    colors = palette()
    fig.update_layout(template="plotly_dark" if dark else "plotly_white", colorway=colors,
                      font=dict(color=ink, family="Inter, system-ui, sans-serif"),
                      paper_bgcolor=surface, plot_bgcolor=surface, hoverlabel=dict(bgcolor=surface, font_color=ink),
                      transition_duration=240, margin=dict(l=20, r=15, b=20, t=55 if fig.layout.title.text else 25))
    fig.update_xaxes(gridcolor=line, zerolinecolor=line, automargin=True)
    fig.update_yaxes(gridcolor=line, zerolinecolor=line, automargin=True)
    for i, trace in enumerate(fig.data):
        if trace.type in ("scatter", "scattergl", "bar") and not getattr(getattr(trace, "line", None), "color", None):
            trace.marker.color = colors[i % len(colors)]
    host.plotly_chart(fig, width=width, theme=None, key=key,
                      config={"displaylogo":False, "doubleClick":"reset", "modeBarButtonsToRemove":["lasso2d","select2d"]})
