# One image for every server of the cluster (Day 4).
#
#   docker compose up --build            # 3 servers
#   docker compose -f docker-compose.5.yml up --build
#
# The generated gRPC code (zk/proto/zk_pb2*.py) is part of the source, so
# the image needs only the runtime libraries.
FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir "grpcio>=1.66" "protobuf>=5.27"

COPY zk ./zk
COPY cluster.docker.json cluster5.docker.json ./

# Each container passes its own --id (see docker-compose.yml).
ENTRYPOINT ["python", "-m", "zk.server", "--bind", "0.0.0.0", "--data-dir", "/data"]
