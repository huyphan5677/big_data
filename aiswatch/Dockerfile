# bookworm vẫn có OpenJDK 17; bản Debian mới hơn không còn gói này.
FROM python:3.12-slim-bookworm
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/aiswatch
COPY requirements.txt requirements-k8s.txt ./
# run.sh và serve.sh gọi .venv/bin/python nên image cũng dùng đúng đường dẫn này.
RUN python -m venv .venv \
 && .venv/bin/pip install --no-cache-dir -r requirements.txt -r requirements-k8s.txt
COPY . .
RUN useradd -u 10001 -m aiswatch && mkdir -p /data && chown -R aiswatch /data /opt/aiswatch
USER 10001
ENV PYTHONPATH=/opt/aiswatch:/opt/aiswatch/shims AISWATCH_DATA=/data PYTHONUNBUFFERED=1
ENV PATH=/opt/aiswatch/.venv/bin:$PATH
CMD ["python", "-c", "print('aiswatch image')"]
