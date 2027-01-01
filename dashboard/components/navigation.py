"""Shared controls. Only the theme is persisted outside the Streamlit session."""
import time
from collections import Counter
from pathlib import Path

import streamlit as st
from pymongo.errors import PyMongoError

from dashboard.services import data
from dashboard.services.radar import FT, aircraft, measure

state = st.session_state


def setup():
    state.setdefault("traffic_mode", "demo" if data.demo() else "live")
    state.setdefault("night", st.context.cookies.get("aeroguard_theme") == "dark")
    st.html(Path(__file__).with_name("style.css"))
    theme = "dark" if state.night else "light"
    st.html(f'<span id="ag-{theme}" hidden></span><script>document.cookie="aeroguard_theme={theme}; path=/; max-age=31536000; SameSite=Lax"</script>',
            unsafe_allow_javascript=True)


def change_mode():
    state.traffic_mode = state.mode_picker
    state.playing = False
    state.mode_changed = True


def toggle_theme():
    state.night = not state.night
    state.theme_changed = True


def choose(key, options, search):
    state[key] = options.get(state[search])
    state.open_radar = bool(state[key])


def lookup(planes):
    key = "selected_" + data.mode()
    search = "search_" + data.mode()
    counts = Counter(r["icao24"] for r in planes.values())
    options = {r["icao24"] if counts[r["icao24"]] == 1 else k: k for k, r in planes.items()}
    value = next((v for v, k in options.items() if k == state.get(key)), None)
    if state.get(search) != value:
        state[search] = value

    def label(v):
        if v not in options:
            return ""
        r = planes[options[v]]
        status = "⚠ Signalé" if r.get("alert_flag") else "Observé"
        alt = measure(r.get("altitude_m"), "ft", FT)
        return f"{r.get('callsign') or '—'} · {r['icao24']} · {status} · {alt} · {r.get('source') or ''}"

    st.selectbox("Rechercher un vol", list(options), index=None, key=search, format_func=label,
                 on_change=choose, args=(key, options, search), label_visibility="collapsed",
                 placeholder="Indicatif ou ICAO24…")


def header(planes=None, filters=None, last=None):
    radar = planes is not None
    if not radar:
        query = data.window()
        past = data.mode() == "replay" and "replay_ts" in state
        try:
            records = data.rows("positions_history" if past else "positions_current", query,
                                "icao24 source callsign latitude longitude event_ts altitude_m alert_flag segment_id",
                                6000 if past else 1200)
            planes = dict(list(aircraft(records).items())[:1200])
            last = records[0]["event_ts"] if records else None
        except PyMongoError:
            planes = {}
    if state.pop("open_radar", False) and not radar:
        st.switch_page("views/flights.py")
    with st.container(horizontal=True, vertical_alignment="center", key="topbar", gap="small"):
        with st.container(key="lookup"):
            lookup(planes)
        if filters:
            with st.popover("Filtres", icon=":material/tune:"):
                filters()
        modes = ["demo"] if data.demo() else ["live", "replay"]
        st.radio("Source", modes, index=modes.index(data.mode()), key="mode_picker",
                 format_func={"live":"Direct", "replay":"Rejeu", "demo":"DEMO"}.get,
                 on_change=change_mode, horizontal=True, label_visibility="collapsed", width="content")
        now = int(time.time())
        stamp = state.get("replay_ts", last) if data.mode() == "replay" else now
        age = f"{now-last} s" if last and data.mode() == "live" else "Rejeu" if data.mode() == "replay" else "—"
        st.html(f'<div class="clock">{data.utc(stamp)[11:]} UTC <span>● {age}</span></div>', width="content")
        if st.button("", icon=":material/refresh:", help="Actualiser", key="refresh") and not radar:
            st.rerun()
        st.button("", icon=":material/light_mode:" if state.night else ":material/dark_mode:",
                  help="Mode clair" if state.night else "Mode sombre", on_click=toggle_theme, key="theme")
    if state.pop("mode_changed", False) or state.pop("theme_changed", False):
        st.rerun()


@st.fragment(run_every="10s")
def page_header():
    header()
