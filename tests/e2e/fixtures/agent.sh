#!/bin/sh
# Deterministic stream-json runtime for the container test only.
IFS= read -r prompt || exit 1
case "$prompt" in
  *continue-ci*)
    case "$prompt" in
      *fixture-app-result*fixture-cube*) printf '%s\n' '{"type":"result","result":"fixture-history-restored"}' ;;
      *) printf '%s\n' '{"type":"result","is_error":true,"result":"fixture history missing"}' ;;
    esac ;;
  *propose-fixture-cube*)
    printf '%s\n' '{"type":"result","result":"```dcc-plan\n{\"summary\":\"Create fixture-cube\",\"steps\":[{\"action\":\"create\",\"name\":\"FixtureCube\",\"shape\":\"cube\",\"location\":[0,0,0],\"size\":1}]}\n```"}' ;;
  *) exit 2 ;;
esac
