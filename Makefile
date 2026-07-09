# E2E entry points (see README.md "E2E" section for the full design). Neither
# target is part of a plain `go build`/`go test ./...` -- both are opt-in,
# real-binary, real-infra proofs.

.PHONY: e2e-api e2e-fuse e2e-fuse-fast e2e-fuse-keep

# API-level (no FUSE): real lfsb-server + lfsb CLI/client against real MinIO.
# Point AWS_ENDPOINT_URL_S3 (plus AWS_REGION/credentials/BUCKET_NAME) at any
# reachable MinIO/S3 so the S3 endpoint resolves. See .github/workflows/ci.yml
# for a known-good MinIO service-container recipe, or start one ad hoc:
#   docker run -d -p 9000:9000 -e MINIO_ROOT_USER=minioadmin \
#     -e MINIO_ROOT_PASSWORD=minioadmin minio/minio server /data
e2e-api:
	LFSB_E2E=1 go test -tags e2e ./e2e/... -v -count=1 -timeout 20m

# Full FUSE stack: minio + lfsb-server + a real litefs primary on one Docker
# network. Requires /dev/fuse + SYS_ADMIN in the Docker VM.
e2e-fuse:
	./scripts/e2e-fuse.sh

e2e-fuse-fast:
	LFSB_E2E_FAST=1 ./scripts/e2e-fuse.sh

e2e-fuse-keep:
	LFSB_E2E_KEEP=1 ./scripts/e2e-fuse.sh
