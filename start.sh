#!/bin/sh
for port in 5001 5002 5003; do python app/worker.py "$port" & done
exec python app/balancer.py
