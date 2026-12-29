"""Time warmed AppTest replay reruns. Excludes browser paint and tile downloads."""
import statistics
import time

from streamlit.testing.v1 import AppTest


def main():
    app = AppTest.from_file("dashboard/app.py", default_timeout=40).run()
    app.radio[0].set_value("replay").run()
    app.switch_page("views/flights.py").run()
    durations = []
    for _ in range(5):
        start = time.perf_counter()
        app.run()
        durations.append(round((time.perf_counter() - start)*1000, 2))
        if app.exception or not app.dataframe or not app.get("plotly_chart"):
            raise RuntimeError("Rejeu ou carte indisponible")
    print({"rows": len(app.dataframe[0].value), "ms": durations,
           "mean_ms": round(statistics.mean(durations), 2)})


if __name__ == "__main__":
    main()
