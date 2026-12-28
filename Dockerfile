FROM python:3.12-slim
WORKDIR /app
COPY app/main.py app/live_data.py ./
RUN useradd --uid 10001 appuser
USER 10001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD python -c "import urllib.request,os; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8080')+'/healthz')"
CMD ["python", "main.py"]
