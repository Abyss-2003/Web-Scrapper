# Running the pipeline on Google Cloud Run

Cloud Run runs the pipeline as one always-on container: Chrome under a virtual screen, the collectors, and the
dashboard. You open the dashboard through a secure proxy. Nothing is exposed to the public internet.

Not tested on a real Google Cloud project yet: do the first deploy with one topic and one platform.

## What is different from your laptop

| On the laptop | On Cloud Run |
|---|---|
| Chrome opens a window | Chrome runs on a virtual screen (`Xvfb`), or truly headless with `SCRAPER_HEADLESS=1` |
| You sign in by hand | No one can: sign in on your laptop first, upload the session files as secrets |
| Logs go to files | They also print as JSON, which Cloud Logging reads (`PIPELINE_LOG_FORMAT=gcp` is automatic there) |
| `data/` is on your disk | `/tmp/data` is temporary: **it is lost when the instance restarts or you redeploy** |
| Closing the dashboard tab stops the run | Turned off (`PIPELINE_SERVER_MODE=1`), because nobody keeps a tab open |

## 1. One-time setup

```
gcloud config set project YOUR_PROJECT
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com
```

Sign in to each platform on your laptop, then store the files as secrets:

```
python -m collectors.instagram --login-only
python -m collectors.reddit --login-only
python -m collectors.x --login-only

gcloud secrets create ws-accounts       --data-file=accounts.json
gcloud secrets create ws-instagram-auth --data-file=auth/instagram_auth.json
gcloud secrets create ws-reddit-auth    --data-file=auth/reddit_auth.json
gcloud secrets create ws-x-auth         --data-file=auth/x_auth.json
```

Give the service account that Cloud Run uses the role `Secret Manager Secret Accessor`
(by default `PROJECT_NUMBER-compute@developer.gserviceaccount.com`).
The BNN backend's `bhb-generator` and `tributary-scraper` Cloud Run Jobs use the same four secret names
(`ws-accounts`, `ws-instagram-auth`, `ws-reddit-auth`, `ws-x-auth`) and runtime service account.
The `bhb-generator` job also copies the backend service's configured environment variables and
Secret Manager references at deploy time. The backend service account needs `roles/run.invoker` on
both jobs; the repository Cloud Build configuration grants these bindings during deployment. The
scraper job returns its collected comments to the backend using a Cloud Run identity token, so no
callback secret is needed. Article generation and scraping run in jobs; the API service only starts
them and does not require always-allocated CPU.

## 2. Deploy

```
gcloud run deploy web-scraping --source . --region asia-south1 \
  --no-allow-unauthenticated \
  --execution-environment gen2 --cpu 2 --memory 4Gi \
  --no-cpu-throttling --min-instances 1 --max-instances 1 --timeout 3600 \
  --set-secrets "/secrets/accounts/accounts.json=ws-accounts:latest,/secrets/instagram/instagram_auth.json=ws-instagram-auth:latest,/secrets/reddit/reddit_auth.json=ws-reddit-auth:latest,/secrets/x/x_auth.json=ws-x-auth:latest" \
  --set-env-vars "^@^PIPELINE_TOPICS=NEET paper leak|jantar mantar@PIPELINE_DAYS=2"
```

Leave out any platform you don't use. The `^@^` makes `@` the separator, so topics may contain commas and spaces.
Topics are separated by `|`.

Optional variables: `PIPELINE_FROM`, `PIPELINE_TO` (dates, IST), `PIPELINE_DAYS`, `PIPELINE_CONTINUOUS=1`,
`PIPELINE_EXIT_WHEN_DONE=1`, `PIPELINE_RESUME=1`, `SCRAPER_HEADLESS=1`, `PIPELINE_LOG_FORMAT=text`,
`PIPELINE_ECHO_AGENT_LINES=0`, `PIPELINE_ALLOWED_HOSTS=name1,name2`.

`min-instances 1` with `no-cpu-throttling` keeps the CPU on while the collectors work in the background.
Keep `max-instances` at 1: two copies would collect the same topics twice.

## 3. Open the dashboard

You need the `Cloud Run Invoker` role. Then:

```
gcloud run services proxy web-scraping --region asia-south1 --port 8080
```

and open http://localhost:8080. Download the CSVs from the dashboard before you stop or redeploy the service.

## 4. Logs

Cloud Logging, Logs Explorer: `resource.type="cloud_run_revision" AND resource.labels.service_name="web-scraping"`.
Add `severity>=ERROR` for errors only, or `labels.platform="instagram"` for one platform.

## Limits you should know

- **Storage is temporary.** A restart, a redeploy or Google moving the instance loses `/tmp/data`. Download results
  regularly, or add a Cloud Storage copy step. Data in `/tmp` also counts against the 4 GiB of memory.
- **Stopping gets 10 seconds.** The pipeline saves on a stop signal, but its usual clean stop can take up to 30 s.
- **Sign-in can't be done in the cloud.** If a session expires or a platform shows a captcha or 2FA, the platform
  is paused. Sign in on your laptop again, update the secret (`gcloud secrets versions add ...`) and redeploy.
- **Datacenter addresses are watched.** Instagram and X may challenge or limit logins from Google's IP ranges, even
  with a valid session. This is the platform's decision and can't be fixed in code.
- **Keep secrets out of the image.** `.dockerignore` already excludes `accounts.json`, `auth/` and `.env`.
