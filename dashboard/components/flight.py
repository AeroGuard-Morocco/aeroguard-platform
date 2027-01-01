from datetime import datetime, timezone
from html import escape
from pathlib import Path

import plotly.graph_objects as go
import streamlit as st
from streamlit.components.v1 import declare_component

from dashboard.components.ui import chart, palette
from dashboard.services.analysis import codes, explain
from dashboard.services.data import utc
from dashboard.services.radar import FT, KT, coords, direction, finite, identity, measure

radar = declare_component("aeroguard_radar", path=str(Path(__file__).with_name("radar")))


def marker(r):
    label = r.get("callsign") or r["icao24"]
    alt = measure(r.get("altitude_m"), "ft", FT)
    speed = measure(r.get("velocity_mps"), "kt", KT)
    return dict(id=identity(r), xy=coords(r), angle=direction(r), label=label,
                alert=bool(r.get("alert_flag")),
                tip=f"{label} · {identity(r)} · {alt} · {speed} · {utc(r['event_ts'])} UTC")


def profile(parts):
    fig = go.Figure()
    colors = palette()
    series = [("altitude_m", FT, "Altitude", "ft"), ("velocity_mps", KT, "Vitesse", "kt"),
              ("vertical_rate_mps", FT*60, "Verticale", "ft/min")]
    axes = {}
    for i, (field, factor, label, unit) in enumerate(series):
        xs, ys = [], []
        for part in parts:
            if xs:
                xs.append(None)
                ys.append(None)
            for point in part:
                xs.append(datetime.fromtimestamp(point["event_ts"], timezone.utc))
                value = point.get(field)
                ys.append(value * factor if finite(value) else None)
        if not any(v is not None for v in ys):
            continue
        suffix = str(i+1) if i else ""
        fig.add_scatter(x=xs, y=ys, name=label, yaxis="y"+suffix, mode="lines+markers",
                        marker_size=5 if len(xs)>1 else 9, connectgaps=False, line=dict(color=colors[i], width=2.5),
                        hovertemplate=label+" · %{y:,.0f} "+unit+"<extra></extra>")
        axes["yaxis"+suffix] = dict(title=dict(text=unit, font_size=11), tickformat=",.0f", nticks=2)
    for i, axis in enumerate(axes.values()):
        axis["domain"] = [1-(i+1)/len(axes)+.05, 1-i/len(axes)]
    fig.update_layout(**axes, height=286, hovermode="x unified", hoversubplots="axis", font_size=11,
                      legend=dict(orientation="h", y=1.01, yanchor="bottom", x=0, font_size=10, itemwidth=30),
                      xaxis=dict(anchor="free", position=0, title="Heure UTC", tickformat="%H:%M:%S", hoverformat="%H:%M:%S UTC",
                                 showspikes=True, spikemode="across", spikesnap="cursor", nticks=3))
    return fig


def weather(r, upper=False):
    layer, temp, wind = ("upper", "250hPa", "250hPa") if upper else ("surface", "2m", "10m")
    if not r.get("weather_"+layer+"_match"):
        return "—"
    values = [measure(r.get("temperature_"+temp), "°C", digits=1),
              measure(r.get("wind_speed_"+wind), "m/s", digits=1)]
    return " · ".join(v for v in values if v != "Indisponible") or "—"


def coverage(points, layer):
    values = [p.get("weather_"+layer+"_match") for p in points]
    if not any(v is not None for v in values):
        return None
    return sum(bool(v) for v in values) * 100 / len(points)


def illustration():
    path = Path(__file__).with_name("radar") / "avion.png"
    if path.is_file():
        st.image(str(path), width="stretch")
        st.html('<div class="art-credit">Illustration générique</div>')
    else:
        st.caption("Illustration indisponible")


def flight_card(r, parts, close, gap):
    title = escape(r.get("callsign") or r["icao24"])
    status = "Signalé" if r.get("alert_flag") else "Observé"
    with st.container(horizontal=True, vertical_alignment="center"):
        st.html(f'<div class="flight-title">{title} <small class="status-{int(bool(r.get("alert_flag")))}">{status}</small></div>'
                f'<div class="sub">{escape(r["icao24"])} · {escape(r.get("source") or "")} · {utc(r["event_ts"])[11:]} UTC</div>')
        st.button("", icon=":material/close:", key="dismiss", help="Fermer la fiche", on_click=close)
    illustration()
    cells = [("Altitude", r.get("altitude_m"), FT, "ft"), ("Vitesse sol", r.get("velocity_mps"), KT, "kt"),
             ("Route sol", direction(r), 1, "°"), ("Taux vertical", r.get("vertical_rate_mps"), FT*60, "ft/min")]
    grid = "".join(f'<div>{label}<b>{measure(x, factor=factor) if finite(x) else "—"} <small>{unit}</small></b></div>'
                   for label, x, factor, unit in cells)
    st.html('<div class="ag-grid">'+grid+'</div>')
    points = [p for part in parts for p in part]
    gauges = ""
    for layer, label in (("surface","Surface"), ("upper","Altitude compatible")):
        percent = coverage(points, layer)
        value = "—" if percent is None else f"{percent:.1f} %"
        gauges += f'<div class="gauge">{label}<b>{value}</b></div>'
        if percent is not None:
            gauges += f'<progress aria-label="{label}" value="{percent}" max="100"></progress>'
    st.html(f'<div class="sub">Couverture météo · {len(points)} obs. · {utc(points[0]["event_ts"])[11:]} – {utc(points[-1]["event_ts"])[11:]} UTC</div>'+gauges)
    profile_tab, detail_tab = st.tabs(["Profil de vol", "Météo et analyse"])
    with profile_tab:
        fig = profile(parts)
        if fig.data:
            chart(fig)
        else:
            st.caption("Aucune mesure de vol pour cette période.")
        st.caption(f"100 observations max. · Ruptures au-delà de {gap} s")
    with detail_tab:
        alerts = ", ".join(explain(c)[0] for c in codes(r))
        horizon = r.get("prediction_horizon_s")
        details = [("Observation", utc(r["event_ts"])+" UTC"), ("Latitude / longitude",f"{r['latitude']:.4f}° / {r['longitude']:.4f}°"),
                   ("Surface",weather(r)), ("250 hPa",weather(r, True)),
                   ("Alerte",alerts or ("Signalé" if r.get("alert_flag") else "Aucune" if r.get("alert_flag") is False else "—")),
                   ("Score brut",measure(r.get("anomaly_score"),digits=3)), ("Modèle",r.get("model_status") or "—"),
                   ("Horizon",measure(horizon,"s")), ("Altitude prévue",measure(r.get("predicted_altitude_m"),"ft",FT)),
                   ("Vitesse prévue",measure(r.get("predicted_velocity_mps"),"kt",KT))]
        st.html("".join(f'<div class="ag-row">{k}<b>{escape(v) if v != "Indisponible" else "—"}</b></div>' for k,v in details))
