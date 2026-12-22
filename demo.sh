set -eu
go build -o relay .
if [ "${DISPOSABLE:-}" != yes ]; then echo "use a fresh disposable database"; exit 1; fi
./relay seed
CRASH=after ./relay worker || test $? = 42
./relay drain
./relay reconcile
