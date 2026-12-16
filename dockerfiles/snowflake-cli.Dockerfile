FROM python:3.13-slim
LABEL org.opencontainers.image.source=https://github.com/kestra-io/plugin-jdbc
LABEL org.opencontainers.image.description="Image with the latest snowflake-cli package"
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*
RUN pip install --upgrade pip
RUN pip install --no-cache snowflake-cli
# snowflake-cli pins a pip that vendors a vulnerable urllib3
RUN pip install --no-cache --upgrade pip
