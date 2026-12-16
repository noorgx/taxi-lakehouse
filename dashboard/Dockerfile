FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir streamlit==1.52.1 deltalake==1.2.1 plotly==6.5.0 pandas==2.3.3 pyarrow==22.0.0
WORKDIR /app
COPY app.py .
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
