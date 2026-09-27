# Standby server

Churpay runs on **churpay-api-jnb** (Johannesburg, zone A) and keeps a copy on **churpay-api-jnb-standby** (zone B).
Both reach the same Cloud SQL database over Google's private network. That database has had a standby of its own since 2026-09-26: it is `REGIONAL` and switches zones by itself.

| | Main server | Standby |
|---|---|---|
| Public address 34.35.48.102 (api.churpay.com, churpay.com) | yes | no |
| API | serving | running, not serving |
| Background jobs (reminders, payouts, digests) | yes | **off** |
| Gets every deploy and site publish | yes | yes (after the main one) |
| HTTPS certificates | renews them | copied from the main one on every deploy |

## What happens when the main server dies

Every 30 seconds the standby checks the main server twice: over the internal network, and over its public address.
If both checks fail for 3 minutes (6 checks in a row), the standby:

1. **stops the main server.** This makes sure its background jobs can never run on both servers at once.
2. **moves 34.35.48.102 onto itself.** No DNS or certificate change is needed, so apps and links keep working.
3. **starts the background jobs**, but only once Google confirms the main server is stopped.
4. **emails the error-alert address** with the subject "Churpay switched to the standby server".

Churches see about 3–4 minutes of downtime. The Google Cloud uptime alert also emails you when the server goes down and again when it recovers.

The standby **never hands the address back by itself.**

## Before planned work on the main server

If you resize or restart the main server on purpose, pause the watchdog first:

```bash
ssh churpay-jnb-standby 'sudo touch /var/lib/churpay-failover/disabled'
```

When the work is done, remove that file:

```bash
ssh churpay-jnb-standby 'sudo rm /var/lib/churpay-failover/disabled'
```

## After a takeover

Leave the old main server stopped until you are ready. **Never start it with its background jobs on.** Its saved process list still includes them, and the database is shared, so every reminder would go out twice.

The simplest course is to make the old main server the new standby. One script does all of it:

```bash
deploy/standby/rejoin-as-standby.sh churpay-api-jnb africa-south1-a churpay-api-jnb-standby africa-south1-b
```

Swap the names if the takeover went the other way. The script does these steps, which you can also do by hand:

1. Tag it so it starts cut off from the database:

   ```bash
   gcloud compute instances add-tags churpay-api-jnb --zone africa-south1-a --tags churpay-quarantine
   ```

2. Start it:

   ```bash
   gcloud compute instances start churpay-api-jnb --zone africa-south1-a
   ```

   It comes up with a new temporary address.

3. Point the `churpay-jnb-standby` entry in `~/.ssh/config` at that new address.

4. Run `deploy/standby/setup-standby.sh` with the names swapped. It turns the jobs off, installs the watchdog and lifts the quarantine.

   ```bash
   PRIMARY=churpay-api-jnb-standby PRIMARY_ZONE=africa-south1-b SELF=churpay-api-jnb SELF_ZONE=africa-south1-a deploy/standby/setup-standby.sh
   ```

The `churpay-jnb` entry in `~/.ssh/config` stays pointed at 34.35.48.102, which is always the server that is serving. So `scripts/deploy-prod-from-mac.sh` keeps deploying to the right one.

## Cost

About R600 a month: an e2-medium and a 30 GB disk in zone B.

## Drill, 2026-09-27

The main server was stopped at about 03:47 SAST.

| Time (SAST) | What happened |
|---|---|
| 03:50:55 | The watchdog started the takeover. |
| 03:53:25 | The public address was on the standby. Moving it took Google about 2.5 minutes. |
| 03:53:37 | Everything answered again. |

Churches saw about 6–7 minutes of downtime.
