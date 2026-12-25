#!/bin/sh
# Writes what applications write: a JSON line, and an error with its stack trace.
n=0
while true; do
  n=$((n + 1))
  echo "{\"level\":\"error\",\"msg\":\"json $n\",\"trace_id\":\"4bf92f3577b34da6a3ce929d0e0e4736\",\"order\":$n}"
  printf 'java.lang.X: boom %s\n\tat a.B(B.java:1)\nCaused by: y\n' "$n" >&2
  sleep 1
done
