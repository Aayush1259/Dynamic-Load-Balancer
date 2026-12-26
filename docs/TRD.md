# Dynamic Load Balancer: technical design

Updated December 26, 2026. Course project for TCSS 558, improved afterwards.

## Goal

Send each request to a server that can answer it, and lose none when a server crashes or hangs.

## What happens to one request

1. The balancer picks the healthy server with the fewest open requests for its weight.
2. It sends the request over a connection that is already open.
3. If the server refuses or drops the connection, the request goes to the next healthy server.
4. If the server does not answer in 5 seconds, the request goes to one other server, once.
5. The count of open requests always goes down again, even after an error.

A thread checks every server every 5 seconds. A server is taken out after a refused connection or three requests in a row without an answer. It comes back after it passes a check.

## Decisions and why

| Decision | Why | What it costs |
|---|---|---|
| Least connections by default, not round robin | A slow server collects open requests, so it gets fewer new ones. With one server 10 times slower: 846 requests a second against 449 | It has to count open requests under a lock |
| Only GET requests are sent on | Sending a GET twice is safe. Sending a payment twice is not | It cannot stand in front of a normal web app |
| Only one retry after a hang | If all servers are slow, more retries would add load at the worst moment | A request fails if two servers hang |
| Three missed answers, not one | One slow answer does not mean that a server is down | Up to three requests wait 5 seconds first |
| If every server is marked down, try them anyway | The marks can be wrong, and refusing everything is worse | Slower errors when they really are down |
| Connections are kept open | A new one each time was slow, and Windows ran out of ports in a long test | A dropped connection has to be told apart from a dead server |
| No Redis | One balancer holds the counts in memory | Two balancers would need a shared count |

## What was measured

| Question | Before | Now | Script |
|---|---|---|---|
| Requests a second | 268 | 952 | `tests/benchmark.py speed` |
| 95% of answers within | 219 ms | 79 ms | same |
| Lost when 1 of 3 servers crashes | 8 of 4,500 | 0 of 4,500 | `tests/crash_under_load.py` |
| Lost when 1 of 3 servers hangs | 26 of 4,500 | 0 of 4,500 | `tests/benchmark.py hang` |

Everything ran on one Windows laptop with 50 requests at a time. The numbers compare two versions. They do not say what a real network would do.

## Known limits

The balancer is one program, so if it stops, everything stops. It does not pass on request headers. `/status` and `/metrics` have no sign-in, so it should not be put on the open internet.
