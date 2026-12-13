# A test stand on AWS

`txd` against a REST catalog the way a company runs one: Lakekeeper behind Keycloak, on one EC2
instance, with the tables in a real S3 bucket. `txd` and PyIceberg run on the laptop and reach the
instance through an SSH tunnel; the files they read and write go straight to S3, with keys
Lakekeeper vends per table through STS.

```
laptop                          EC2 instance (Docker)                    AWS
txd, PyIceberg ── ssh -L ──┬──> Lakekeeper :8181 ── Postgres
                           └──> Keycloak   :30080
     └──────────── S3, with the keys Lakekeeper vends ─────────────────> bucket txd-stand-<account>
```

What it checks that the tests and a local stand cannot: STS keys scoped to one table by a session
policy (moto ignores those), S3 over the internet, a token renewed against Keycloak, and vended
keys renewed through Lakekeeper's refresh endpoint before they expire.

**Cost.** A t3.medium is $0.048 an hour on demand in eu-central-1, plus its public IPv4 address,
its disk and a few MB in S3: an afternoon costs well under a dollar. [Tear it down](#tear-it-down)
when done.

## What it needs

- The AWS CLI v2, signed in as someone who may create an S3 bucket, IAM users, roles and policies,
  and an EC2 instance in the account's default VPC.
- Python 3.10 or newer, for PyIceberg.
- `txd`: from the repository root, `sbt app/stage` builds it into
  `target/out/jvm/scala-3.10.1/txd/universal/stage/bin/`.
- Ports 8181 and 30080 free on the laptop.

Everything below runs on the laptop, from this directory, in zsh or bash.

## Names

```bash
cd dev/lakekeeper-aws
export AWS_REGION=eu-central-1
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET=txd-stand-$ACCOUNT
```

The region is where the bucket and the instance go: pick the nearest. Run this block again in
every new terminal: the steps below use these three.

## The bucket and its identities

The bucket, a policy that may read and write it, an IAM user Lakekeeper signs in as, and a role
the user assumes to make each table's keys – as in
[Lakekeeper's guide](https://docs.lakekeeper.io/docs/nightly/storage-s3/#aws-with-an-access-key).

```bash
aws s3api create-bucket --bucket "$BUCKET" \
  --create-bucket-configuration LocationConstraint="$AWS_REGION"
POLICY_ARN=$(aws iam create-policy --policy-name txd-stand-warehouse \
  --policy-document "$(sed "s/@BUCKET@/$BUCKET/g" aws/warehouse-policy.json)" \
  --query Policy.Arn --output text)
aws iam create-user --user-name txd-stand-lakekeeper
aws iam attach-user-policy --user-name txd-stand-lakekeeper --policy-arn "$POLICY_ARN"
aws iam create-role --role-name txd-stand-warehouse \
  --assume-role-policy-document "$(sed "s/@ACCOUNT@/$ACCOUNT/g" aws/trust-policy.json)"
aws iam attach-role-policy --role-name txd-stand-warehouse --policy-arn "$POLICY_ARN"
read -r KEY_ID KEY_SECRET < <(aws iam create-access-key --user-name txd-stand-lakekeeper \
  --query 'AccessKey.[AccessKeyId,SecretAccessKey]' --output text)
```

In us-east-1, `create-bucket` takes no `--create-bucket-configuration`. New buckets block public
access by default. IAM takes a few seconds to know a new user: if
`create-role` says *Invalid principal in policy*, run it again.

The access key stays in this shell, `KEY_ID` and `KEY_SECRET`, until it goes to Lakekeeper in
[the warehouse step](#lakekeeper-bootstrap-and-the-warehouse). If the shell is lost before that,
delete the key (`aws iam list-access-keys --user-name txd-stand-lakekeeper`, then
`aws iam delete-access-key`) and make another with the last command.

## The instance

An Ubuntu 24.04 t3.medium in the default VPC, reachable by SSH from this laptop's address only.
Its first boot installs Docker ([aws/user-data.sh](aws/user-data.sh)).

```bash
aws ec2 create-key-pair --key-name txd-stand --key-type ed25519 \
  --query KeyMaterial --output text > ~/.ssh/txd-stand.pem
chmod 600 ~/.ssh/txd-stand.pem
SG=$(aws ec2 create-security-group --group-name txd-stand-ssh \
  --description "SSH to the txd test stand" --query GroupId --output text)
aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port 22 \
  --cidr "$(curl -s https://checkip.amazonaws.com)/32"
aws ec2 run-instances \
  --image-id resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
  --instance-type t3.medium --key-name txd-stand --security-group-ids "$SG" \
  --user-data file://aws/user-data.sh \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=txd-stand}]' \
  --query 'Instances[0].InstanceId' --output text
```

Its address, and a wait for Docker to be installed (the first SSH asks to trust the host):

```bash
IP=$(aws ec2 describe-instances \
  --filters Name=tag:Name,Values=txd-stand Name=instance-state-name,Values=running \
  --query 'Reservations[].Instances[].PublicIpAddress' --output text)
ssh -i ~/.ssh/txd-stand.pem ubuntu@"$IP" cloud-init status --wait
```

`IP` is empty for the minute the instance takes to start: run it again. If SSH stops answering
later, the laptop's address has probably changed: authorize the new one as above.

## Start the stand

[compose.yaml](compose.yaml) runs Postgres, Keycloak, Lakekeeper v0.15.3, and two one-off jobs:
Lakekeeper's migration and [keycloak-setup.sh](keycloak-setup.sh), which makes the realm
`iceberg` with five-minute tokens and the clients `txd` and `pyiceberg`. Every port is bound to
the instance's loopback. The secrets are made on the instance, into `.env`:

```bash
scp -i ~/.ssh/txd-stand.pem compose.yaml keycloak-setup.sh ubuntu@"$IP":
ssh -i ~/.ssh/txd-stand.pem ubuntu@"$IP" 'umask 077 &&
  printf "PG_PASSWORD=%s\nPG_ENCRYPTION_KEY=%s\nKC_ADMIN_PASSWORD=%s\n" \
    "$(openssl rand -hex 16)" "$(openssl rand -hex 32)" "$(openssl rand -hex 16)" > .env &&
  docker compose up -d && docker compose ps -a'
```

`lakekeeper` should be *Up*, then *(healthy)* a few seconds later; `migrate` and
`keycloak-setup` *Exited (0)*. The two clients' credentials, into this shell:

```bash
creds=$(ssh -i ~/.ssh/txd-stand.pem ubuntu@"$IP" docker compose logs --no-log-prefix keycloak-setup)
export TXD_STAND_CREDENTIAL=$(printf '%s\n' "$creds" | grep '^credential for txd:' | tail -1 | cut -d' ' -f4)
export PYICEBERG_CREDENTIAL=$(printf '%s\n' "$creds" | grep '^credential for pyiceberg:' | tail -1 | cut -d' ' -f4)
```

## The tunnel

In a second terminal, left open for as long as the stand is used:

```bash
export AWS_REGION=eu-central-1
IP=$(aws ec2 describe-instances \
  --filters Name=tag:Name,Values=txd-stand Name=instance-state-name,Values=running \
  --query 'Reservations[].Instances[].PublicIpAddress' --output text)
ssh -i ~/.ssh/txd-stand.pem -N -L 8181:localhost:8181 -L 30080:localhost:30080 ubuntu@"$IP"
```

Use `localhost`, not `127.0.0.1`, in every URI on the laptop: a token names the address it was
asked for as its issuer, and Lakekeeper accepts `http://localhost:30080/realms/iceberg`.

## Lakekeeper: bootstrap and the warehouse

A token for `txd`, Lakekeeper's one-time bootstrap, then the warehouse `lake`
([aws/warehouse.json](aws/warehouse.json)) with the access key from the first step:

```bash
TOKEN=$(curl -s -u "$TXD_STAND_CREDENTIAL" -d grant_type=client_credentials -d scope=lakekeeper \
  http://localhost:30080/realms/iceberg/protocol/openid-connect/token \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')
curl -s -o /dev/null -w 'bootstrap: %{http_code}\n' -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"accept-terms-of-use": true}' \
  http://localhost:8181/management/v1/bootstrap
sed -e "s|@BUCKET@|$BUCKET|g; s|@REGION@|$AWS_REGION|g; s|@ACCOUNT@|$ACCOUNT|g" \
    -e "s|@ACCESS_KEY_ID@|$KEY_ID|g; s|@SECRET_ACCESS_KEY@|$KEY_SECRET|g" aws/warehouse.json \
  | curl -s -w '\n%{http_code}\n' -H "Authorization: Bearer $TOKEN" \
      -H 'Content-Type: application/json' -d @- http://localhost:8181/management/v1/warehouse
```

`bootstrap: 204`, then the warehouse as JSON and `201`. Before it answers, Lakekeeper writes to
the bucket and checks that the keys it vends reach only the location they are made for. Right
after the first step that can fail while IAM catches up (*InvalidAccessKeyId*, *AccessDenied*):
run the last command again in ten seconds. Then `unset KEY_ID KEY_SECRET`.

The vended keys last 15 minutes (`sts-token-validity-seconds`, the shortest STS allows).

## The tables

[make_tables.py](make_tables.py) writes them with PyIceberg, as any client would: `demo.pageviews`,
30 days of page views a commit a day, a partition spec that changes on day 11, a column added on
day 21, a tag and a delete; and `demo.orders`, five small commits.

```bash
python3 -m venv /tmp/txd-stand-venv && . /tmp/txd-stand-venv/bin/activate
pip install "pyiceberg[pyarrow,pyiceberg-core]"
python3 make_tables.py
```

It prints each day as it commits it, and ends with each table's snapshot count – 31 and 5 – and
its location in the bucket. Run again, it drops both tables and writes them anew.

## Checks

```bash
export TXD_CONFIG="$PWD/catalogs.yaml"
export PATH="$PWD/../../target/out/jvm/scala-3.10.1/txd/universal/stage/bin:$PATH"
```

[catalogs.yaml](catalogs.yaml) has one catalog, `stand`, with the `txd` client's credential from
`TXD_STAND_CREDENTIAL`.

| Do | Expect |
|---|---|
| `txd ls -c stand`, then `txd ls -c stand demo` | `demo`; then `demo.orders` and `demo.pageviews` |
| `txd describe -c stand demo.pageviews` | the `referrer` column, partitioning by day and country, the sort order, the tag `before-day-15` |
| `txd snapshots -c stand demo.pageviews -n 0` | 31 snapshots, the last one the delete |
| `txd explore -c stand`, then `demo.pageviews` → `partitions` → a partition → a data file → **Check** | the footer read from S3 with vended keys, beside the table's record of the file |
| the data file's row group → a column chunk | the chunk's metadata; Pages says *no page index: the writer did not write one* – PyIceberg writes through pyarrow, which writes none by default |
| `explore` again with no AWS keys of your own – `env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN -u AWS_PROFILE AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null txd explore -c stand` – then **Check** a file | the footer is read: the keys can only have come from Lakekeeper, so the checks around it prove vending, not the laptop's own AWS identity |
| `storage` under `demo.pageviews` | the table's location listed in S3: no orphans, nothing missing. The vended keys must be allowed to list it |
| leave `explore` open for 6 minutes, then open `demo.orders` | it opens: the five-minute token was renewed |
| leave it open for 16 minutes after opening `demo.pageviews`, then **Check** a file not opened yet | the footer is read: the keys were renewed, not *access denied by storage* |
| `TXD_STAND_CREDENTIAL=txd:wrong txd ls -c stand` | `access denied by http://localhost:30080/…/token`, Keycloak's `unauthorized_client` under it |
| `txd ls -c stand -p scope=catalog` | `cannot use catalog stand`, `invalid_scope`, and the advice to set `scope` |
| Ctrl-C in the tunnel's terminal, then `txd ls -c stand` | `cannot reach the identity provider: http://localhost:30080/…/token` – the token is asked for first – with the refused address under it |

When something is not as expected: the command, its output, and the server's side of it –
`ssh -i ~/.ssh/txd-stand.pem ubuntu@"$IP" docker compose logs --tail 50 lakekeeper` (or `keycloak`).

## Tear it down

The instance, its key and security group; the IAM user, its key, the role and the policy; the
bucket and everything in it:

```bash
ID=$(aws ec2 describe-instances --filters Name=tag:Name,Values=txd-stand \
  Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[].Instances[].InstanceId' --output text)
aws ec2 terminate-instances --instance-ids $ID && aws ec2 wait instance-terminated --instance-ids $ID
aws ec2 delete-security-group --group-name txd-stand-ssh
aws ec2 delete-key-pair --key-name txd-stand && rm ~/.ssh/txd-stand.pem
for key in $(aws iam list-access-keys --user-name txd-stand-lakekeeper \
    --query 'AccessKeyMetadata[].AccessKeyId' --output text); do
  aws iam delete-access-key --user-name txd-stand-lakekeeper --access-key-id "$key"
done
POLICY_ARN=arn:aws:iam::$ACCOUNT:policy/txd-stand-warehouse
aws iam detach-user-policy --user-name txd-stand-lakekeeper --policy-arn "$POLICY_ARN"
aws iam delete-user --user-name txd-stand-lakekeeper
aws iam detach-role-policy --role-name txd-stand-warehouse --policy-arn "$POLICY_ARN"
aws iam delete-role --role-name txd-stand-warehouse
aws iam delete-policy --policy-arn "$POLICY_ARN"
aws s3 rb "s3://$BUCKET" --force
```
