# Running jitmaint on IBM watsonx.data tables

watsonx.data keeps Iceberg tables in your object storage and publishes them through an Iceberg REST catalog, the
watsonx.data Metadata Service (MDS). jitmaint connects to that catalog like any other Iceberg client: it reads the
table, rewrites it on the GPU, and commits a new snapshot. Presto, Spark and the watsonx.data console then see the
compacted table. Nothing is installed in watsonx.data, and jitmaint runs on any GPU host that can reach the MDS and
the bucket.

Status: tested against an Iceberg REST catalog set up like the MDS (`/mds/iceberg` path, bearer token, TLS with a
private CA, path-style S3), using `compact --verify` on v2 position-delete and v3 deletion-vector tables. It has not
yet been run against a watsonx.data instance. Reports are welcome.

## 1. Find the catalog endpoint

In the watsonx.data console, open **Infrastructure manager**, select your Iceberg catalog, and note down:

- the **MDS REST endpoint**: the catalog URI is `https://<mds-host>/mds/iceberg`. On Cloud Pak for Data and
  watsonx.data Software, use the *external* MDS endpoint;
- the **catalog name**, which is the `--warehouse` value;
- the associated **bucket**: its endpoint, region, and an access key pair with read and write access.

Only catalogs of type Iceberg are reachable through the MDS REST endpoint.

## 2. Credentials

jitmaint reads its secrets from environment variables, so they stay off the command line:

| Variable | Catalog property | Value |
|---|---|---|
| `JITMAINT_CATALOG_TOKEN` | `token` | the MDS bearer token |
| `JITMAINT_S3_ACCESS_KEY_ID` | `s3.access-key-id` | the bucket's access key |
| `JITMAINT_S3_SECRET_ACCESS_KEY` | `s3.secret-access-key` | the bucket's secret key |

Bearer token:

- **watsonx.data on IBM Cloud:** exchange an IBM Cloud API key for an IAM token. IAM tokens expire after about an
  hour, so get a fresh one for each run:
  ```bash
  export JITMAINT_CATALOG_TOKEN=$(curl -s -X POST https://iam.cloud.ibm.com/identity/token \
    -d grant_type=urn:ibm:params:oauth:grant-type:apikey -d apikey="$IBMCLOUD_API_KEY" | jq -r .access_token)
  ```
- **watsonx.data Software and Developer Edition:** use a platform token for your user, as described in IBM's MDS
  documentation. If you use Basic authentication instead, set `header.Authorization=Basic <base64 user:password>`
  in the catalog file (step 3), and keep that file readable only by you.

The user needs the **Metastore Admin** role on the MDS.

## 3. Catalog file

Put the non-secret catalog properties in a file
([examples/watsonx-data.properties](../examples/watsonx-data.properties)):

```properties
io-impl=org.apache.iceberg.aws.s3.S3FileIO
s3.endpoint=https://s3.us-south.cloud-object-storage.appdomain.cloud
s3.path-style-access=true
client.region=us-south
```

Properties are applied in this order, with later ones winning: the catalog type's defaults, then `--catalog-file`,
then the environment variables, then `--catalog.<key> value` flags.

**TLS.** Cloud Pak for Data and Developer Edition usually serve the MDS with a certificate from a private CA. Add
that certificate to a copy of the JDK's `cacerts`. A truststore that holds only the MDS certificate breaks every
other TLS connection.

```bash
openssl s_client -connect <mds-host>:443 -showcerts </dev/null | openssl x509 > mds.pem
cp "$JAVA_HOME/lib/security/cacerts" truststore.jks && chmod u+w truststore.jks
keytool -importcert -noprompt -alias mds -file mds.pem -keystore truststore.jks -storepass changeit
export JITMAINT_JAVA_OPTS="-Djavax.net.ssl.trustStore=$PWD/truststore.jks -Djavax.net.ssl.trustStorePassword=changeit"
```

**S3-compatible storage.** If commits fail with unreadable `metadata.json` files, or the storage rejects uploads,
your object store does not accept the AWS SDK's default request checksums. Set
`AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED` and `AWS_RESPONSE_CHECKSUM_VALIDATION=WHEN_REQUIRED`.

## 4. Run

The GPU host needs the NVIDIA driver 580 or newer (CUDA 13).

```bash
CAT="--catalog rest --uri https://<mds-host>/mds/iceberg --warehouse <catalog-name> --catalog-file /work/watsonx-data.properties"
RUN="docker run --rm --gpus all --ipc host -v $PWD:/work \
  -e JITMAINT_CATALOG_TOKEN -e JITMAINT_S3_ACCESS_KEY_ID -e JITMAINT_S3_SECRET_ACCESS_KEY -e JITMAINT_JAVA_OPTS \
  ghcr.io/beestream-ai/jiticeberg-maint"

$RUN qualify  $CAT --table sales.orders            # GPU found? table supported?
$RUN estimate $CAT --table sales.orders            # expected GPU time and cost against Spark on a CPU
$RUN compact  $CAT --table sales.orders --verify   # one commit; --verify checks rows and checksum
$RUN convert  $CAT --table sales.cdc_orders        # equality deletes -> deletion vectors
```

Mount the truststore into `/work` as well, and point `JITMAINT_JAVA_OPTS` at `/work/truststore.jks`.

## 5. Schedule

- Run `compact` nightly from cron, a systemd timer or any scheduler on the GPU host. Run `convert` every few
  minutes for CDC tables.
- On Red Hat OpenShift, run the same image as a Kubernetes CronJob on a GPU node: request `nvidia.com/gpu: 1`, and
  keep the token and keys in a Secret.
- Fetch the IAM token inside the job, because it expires.

## 6. Check the result in watsonx.data

From the watsonx.data Presto or Spark engine:

```sql
SELECT count(*) FROM <catalog>.sales.orders;                          -- same as before the run
SELECT snapshot_id, operation, committed_at FROM <catalog>.sales."orders$snapshots" ORDER BY committed_at DESC;
```

The newest snapshot is jitmaint's `replace` commit. Expire old snapshots with your usual job.

## Limits

- **One maintenance writer per table.** jitmaint commits through Iceberg's optimistic concurrency, the same as
  Spark's `rewrite_data_files`. A conflicting commit fails cleanly and can be retried.
- **Iceberg catalogs only.** Hive-catalog tables in watsonx.data are not reachable through the MDS REST endpoint.
- **The MDS REST API is marked beta by IBM.** If its contract changes, check this guide against IBM's
  [MDS Iceberg API reference](https://cloud.ibm.com/apidocs/watsonxdata-ibm-mds-iceberg).
