# Existing research image, pinned by its inspected digest (Linux amd64).
FROM apache/spark:3.5.7-python3@sha256:936ff39fd63e2bb5ed064f0fbe1518198473f1cdbfa2f863d087a9a8e58116ba

USER root
COPY requirements-ml.txt requirements-ml.lock.txt /opt/project/
RUN python3 -m pip install --no-cache-dir --only-binary=:all: --require-hashes --no-deps -r /opt/project/requirements-ml.lock.txt \
    && python3 -m pip check \
    && python3 -c "import sys,numpy,scipy; assert sys.version_info[:2] == (3,8); assert numpy.__version__ == '1.24.4'; assert scipy.__version__ == '1.10.1'; print(sys.version); print(numpy.__version__, scipy.__version__)"

ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
USER spark
COPY scripts/check_environment.py /opt/project/scripts/check_environment.py
RUN python3 /opt/project/scripts/check_environment.py
