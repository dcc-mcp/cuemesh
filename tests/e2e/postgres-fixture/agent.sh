#!/bin/sh
# The counter lives in each app container, so two executions are observable.
[ -z "${CUEMESH_DATABASE_URL+x}" ] || exit 1
IFS= read -r prompt || exit 1
printf '%s\n' invocation >> "${CUEMESH_HOME}/data/postgres-dispatches"
printf '%s\n' '{"type":"result","result":"postgres-fixture-reply"}'
