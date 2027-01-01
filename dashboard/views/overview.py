import time
import streamlit as st
from dashboard.components.ui import feed, heading, metrics, number
from dashboard.services.data import mode, summary, utc, rows, window, report

heading("Vue d’ensemble", "Trafic et disponibilité des observations · Horaires UTC", "space_dashboard")


@feed
def render():
    now = int(time.time())
    state, last, counts = summary(mode(), now)
    n = counts["positions_current"]
    tone = {"LIVE": "green", "RETARDÉ": "orange", "AUCUNE DONNÉE": "gray"}.get(state, "blue")
    st.markdown(f":{tone}-badge[{state}]　 Dernière observation **{utc(last)} UTC**")
    metrics([("Avions observés", number(n)), ("Événements", number(counts["positions_history"])),
             ("Alertes analytiques", number(counts["alerts"])), ("Prédictions", number(counts["predictions"]))])
    if not n:
        st.warning("Aucune position admissible. Consultez la supervision pour distinguer un retard et une panne.")
        return
    left, right = st.columns([1, 2])
    with left.container(border=True):
        st.markdown("**Couverture météo**")
        for field, label in [("surface", "Surface"), ("upper", "Altitude compatible")]:
            ratio = min(counts[field] / n, 1.)
            st.progress(ratio, text=f"{label} · {ratio:.1%}")
        st.caption("Part des dernières positions par avion.")
    with right.container(border=True):
        st.markdown("**Dernières observations**")
        replay = mode() == "replay" and "replay_ts" in st.session_state
        if replay:
            st.caption("Couverture et avions sur les 6 000 dernières observations · 1 200 appareils maximum.")
        recent = rows("positions_history" if replay else "positions_current", window(), "source icao24 callsign event_ts alert_flag", 5)
        for r in recent:
            flag = ":orange-badge[Signalé]" if r.get("alert_flag") else ":green-badge[Observé]"
            st.markdown(f"{flag}　{r.get('source') or mode()}　`{r['icao24']}`　{utc(r['event_ts'])} UTC")
    check = report("live_e2e.json") if mode() == "live" else {}
    if check:
        st.caption(f"Dernier contrôle enregistré · {check.get('utc')} · Flux {check.get('result')} · ML {check.get('ml', 'non vérifié')}")
    st.caption("Ces indicateurs décrivent les observations en base. La santé des services est détaillée dans la supervision des pipelines.")


render()
