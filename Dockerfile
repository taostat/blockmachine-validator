FROM python:3.13-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends gcc libffi-dev \
    && apt-get install -y --only-upgrade ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/validator/

ARG VALIDATOR_VERSION
ENV VALIDATOR_VERSION=${VALIDATOR_VERSION}
ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "validator.main"]
