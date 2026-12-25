FROM --platform=linux/amd64 python:3.14.11-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0

EXPOSE 8000/tcp

WORKDIR /diaspora-web-service

# The locked dependencies first, so a change to the code alone reuses this
# layer
COPY requirements.txt ./
RUN pip install --no-cache-dir --root-user-action=ignore -r requirements.txt

COPY pyproject.toml ./
COPY web_service web_service
RUN pip install --no-cache-dir --root-user-action=ignore --no-deps .

RUN useradd --create-home diaspora
USER diaspora

# The commit the image is built from; the service adds it to its version
ARG GIT_SHA=local
ENV GIT_SHA=$GIT_SHA

# One process, since the routes share a lock in its memory. The number is set
# here because uvicorn otherwise takes it from WEB_CONCURRENCY. On SIGTERM,
# open requests get 20 s to finish. Idle connections stay open for longer than
# the 60 s of AWS's load balancers, so that none closes as a request arrives.
CMD ["uvicorn", "--factory", "web_service.main:create_production_app", \
     "--host", "0.0.0.0", "--port", "8000", "--workers", "1", \
     "--timeout-graceful-shutdown", "20", "--timeout-keep-alive", "75", \
     "--no-access-log"]
