#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
# TeamPGM 官方 amd64 镜像（PagerMaid 1.5.14 / Python 3.10），固定摘要避免 latest 漂移。
image=${PGM_TEST_IMAGE:-teampgm/pagermaid_pyro@sha256:9605a672d3a337d66bbd8596c98a2efe4c362505ecd4a82cf748809bb1e97bcb}
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  -e PGM_PLUGIN_TESTING=1 -e PGM_ALLOW_ANALYTIC=false -e PGM_ERROR_REPORT=false \
  -e TMPDIR=/pagermaid/workdir/data -e PYTHONDONTWRITEBYTECODE=1 \
  -v "$PWD:/review:ro" --entrypoint sh "$image" /review/tests/run.sh
