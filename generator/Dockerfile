FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY generator/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY generator ./generator

ENTRYPOINT ["python", "-m", "generator.simulate"]