FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./
COPY templates ./templates
COPY static ./static

EXPOSE 5000

# 抓取协程在容器内访问自身的指标地址；日志不缓冲，便于 docker logs 观察
ENV SCRAPE_URL=http://127.0.0.1:5000/metrics
ENV PYTHONUNBUFFERED=1
# app.py 以单 worker hypercorn（ASGI）运行 Quart 应用
CMD ["python", "app.py"]
