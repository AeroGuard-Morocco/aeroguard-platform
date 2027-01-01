FROM python:3.11-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
WORKDIR /opt/aeroguard
COPY requirements-dashboard.txt /tmp/requirements-dashboard.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dashboard.txt \
    && groupadd --gid 10001 aeroguard && useradd -m -u 10001 -g 10001 aeroguard
COPY producers/coverage_area.py producers/coverage.json producers/
COPY --chown=aeroguard:aeroguard dashboard/ dashboard/
COPY --chown=aeroguard:aeroguard .streamlit/config.toml .streamlit/config.toml
COPY --chown=aeroguard:aeroguard demo/ demo/
RUN mkdir -p data/demo_gold_exports reports ml/demo_models \
    && chown -R aeroguard:aeroguard /opt/aeroguard
USER aeroguard
EXPOSE 8501
HEALTHCHECK --interval=30s --timeout=8s --start-period=40s --retries=3 \
 CMD python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health',timeout=5)" || exit 1
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
