# Evidence: freshness alert firing and clearing (20 Dec 2026, UTC)

Machine: Spark container 2 CPUs, 4 GB; alert checker in its own container from the same image;
Mailpit (`--profile alerts`) as the mail server. Live feed: 4 minutes of the normal generator.

## Operator notes and the inbox (Mailpit API)

```
outage: stop requested 2026-12-20T07:15:48.095Z
outage: job stopped 2026-12-20T07:15:51.147Z
recovery: job start 2026-12-20T07:16:44.305Z
inbox total: 2
2026-12-20T07:16:34.937Z | data-oncall@kloudkart.example | [FIRING] live shopper data is 49 s behind (events_v1)
2026-12-20T07:17:35.418Z | data-oncall@kloudkart.example | [RESOLVED] live shopper data is 4 s behind (events_v1)
```

## Alert checker log (every 10 s), from the outage to the all-clear

```
2026-12-20 07:15:44,647 INFO lag 4.5 s, firing False
2026-12-20 07:15:54,690 INFO lag 8.5 s, firing False
2026-12-20 07:16:04,730 INFO lag 18.5 s, firing False
2026-12-20 07:16:14,787 INFO lag 28.6 s, firing False
2026-12-20 07:16:24,843 INFO lag 38.6 s, firing False
2026-12-20 07:16:34,922 INFO lag 48.7 s, firing True
2026-12-20 07:16:34,940 WARNING sent FIRING email, lag 48.7 s
2026-12-20 07:16:44,982 INFO lag 58.8 s, firing True
2026-12-20 07:16:55,112 INFO lag 68.9 s, firing True
2026-12-20 07:17:05,220 INFO lag 79.0 s, firing True
2026-12-20 07:17:15,307 INFO lag 89.1 s, firing True
2026-12-20 07:17:25,365 INFO lag 5.9 s, firing True
2026-12-20 07:17:35,407 INFO lag 3.9 s, firing False
2026-12-20 07:17:35,423 WARNING sent RESOLVED email, lag 3.9 s
2026-12-20 07:17:45,448 INFO lag 4.9 s, firing False
```
