# G548 Weekly hourly refresh

The timer runs on the hour. The worker updates the current and latest complete report weeks from Databricks. It refreshes production yield, eight-week station yield, test distributions, Thermal and NVLink. The dashboard checks the published revision every minute and refreshes its open Weekly queries when a new snapshot is available.

The worker publishes one verified snapshot atomically. Successful runs publish a new revision even when the aggregates match the previous hour. Failed runs retain the last successful snapshot. Every run writes an email-formatted report beside the snapshot in a private reports directory, with the outcome and per-week dataset changes. When the Outlook service is configured, the report is saved as a message in the **G548 Hourly Data Refresh Report** folder in the configured mailbox.

## Configuration

Put the settings in the protected user environment file referenced by the service, `~/.config/teslaProduct/g548-hourly.env`.

| Setting | Purpose |
|---|---|
| `PORTAL_DATABRICKS_HOST` | HTTPS Databricks workspace origin |
| `PORTAL_DATABRICKS_WAREHOUSE_ID` | Warehouse with access to the existing G548 sources |
| `PORTAL_DATABRICKS_CLIENT_ID`, `PORTAL_DATABRICKS_CLIENT_SECRET` | Databricks service-principal OAuth credentials |
| `PORTAL_G548_HOURLY_SNAPSHOT` | Shared protected snapshot path for the worker and FastAPI. Development defaults to `~/DatabricksResults/G548_Hourly_Weekly.json`. |
| `G548_OUTLOOK_MAILBOX` | Outlook target mailbox. The local ignored `operation/.env` can set this for development. |
| `G548_OUTLOOK_TENANT_ID`, `G548_OUTLOOK_CLIENT_ID`, `G548_OUTLOOK_CLIENT_SECRET` | Microsoft Graph application credentials with mailbox-scoped `Mail.ReadWrite` for the report folder. |

The Outlook integration uses [Microsoft Graph message creation in a mail folder](https://learn.microsoft.com/en-us/graph/api/mailfolder-post-messages?view=graph-rest-1.0). The running job uses service credentials configured on the host. If a custom snapshot path is selected, set the same `PORTAL_G548_HOURLY_SNAPSHOT` on the FastAPI service.

## Start the hourly worker

From the portal repository on the development host:

```bash
Back-End/.venv/bin/python -B operation/g548_hourly_refresh.py --development --env-file ~/.config/teslaProduct/g548-hourly.env --check
Back-End/.venv/bin/python -B operation/g548_hourly_refresh.py --development --env-file ~/.config/teslaProduct/g548-hourly.env
install -d ~/.config/systemd/user
install -m 0644 operation/g548-hourly-refresh.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now g548-hourly-refresh.timer
systemctl --user list-timers g548-hourly-refresh.timer
journalctl --user -u g548-hourly-refresh.service -n 20
```

Run the upgraded FastAPI service and the rebuilt front end to enable the dashboard revision check. The one-off command and timer share a lock, and a successful refresh for the same hour is reused on retry. The timer catches up with one refresh after downtime.
