import functools
import logging

import streamlit as st
from pymongo.errors import PyMongoError

from dashboard.services.data import mode


def heading(title, subtitle, icon):
    st.subheader(f":material/{icon}:  {title}")
    st.caption(subtitle)


def feed(function):
    @functools.wraps(function)
    def safe():
        try:
            function()
        except PyMongoError as exc:
            logging.warning("mongo_read_failed type=%s", type(exc).__name__)
            st.error("SERVICE INDISPONIBLE · MongoDB ne répond pas. Les données Gold restent consultables.")
    return st.fragment(run_every="10s" if mode() == "live" else None)(safe)


def metrics(items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value, border=True)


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
