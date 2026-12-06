FROM python:3.12.13-slim-bookworm@sha256:4766d8b510c428e595d74b9cc5bbb2fae8e26316fffb4adc89908d79aacd58a2

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 \
    PYTHON_BASE_IMAGE=python:3.12.13-slim-bookworm@sha256:4766d8b510c428e595d74b9cc5bbb2fae8e26316fffb4adc89908d79aacd58a2
WORKDIR /app
COPY requirements-runtime.lock pyproject.toml ./
RUN python -m pip install --no-cache-dir -r requirements-runtime.lock
COPY src ./src
RUN python -m pip install --no-cache-dir --no-deps --no-build-isolation .
COPY ASSIGNMENT.md sessions_train.csv stream_sessions.csv ./
COPY artifacts ./artifacts
COPY tests ./tests
RUN mkdir -p state outputs notebooks/archive
ENTRYPOINT ["python", "-B", "-m", "session_scoring.cli"]
CMD ["--help"]
