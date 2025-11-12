# MeshCentral via Fargate (public IP) + Route 53 Auto‑Update (Zero‑ALB)

**Goal**: Self‑host MeshCentral with a **public Fargate task** that you start/stop on demand. A **DNS lookup** to `support.<your-domain>` triggers **auto‑start**, Lambda updates the **Route 53 A record** to the task’s public IP, and an **idle-stop** job shuts the service down to save cost. No ALB.

---

## 1) Architecture (Option A – Recommended)

* **ECS/Fargate Service**: 1 task running `ylianst/meshcentral`, container port **443**, public IP enabled.
* **Persistence** (optional but recommended): **EFS** mount at `/meshcentral/meshcentral-data` to keep NeDB/certs.
* **TLS**: Use **DNS‑01 ACME** (inside container) so changing IPs don’t matter.
* **DNS Auto‑Start**:

  * **Route 53 Resolver Query Logging → CloudWatch Logs**.
  * **CloudWatch Logs Metric Filter** for `support.<your-domain>.` queries → **CloudWatch Alarm (ALARM)**.
  * **EventBridge Rule (Alarm → LambdaStart)** triggers **Start Lambda**.
  * **Start Lambda** → `ecs:UpdateService(desiredCount=1)` → wait for public IP → `route53:UPSERT A`.
  * **Stop Lambda** runs on schedule (e.g., every 10 min) and sets `desiredCount=0` if idle.

---

## 2) Prereqs

* **Hosted Zone** in Route 53 and desired **record name**, e.g. `support.example.com`.
* **VPC Resolver Query Logging** enabled to a **CloudWatch Log Group** (name noted below).
* **ECS Cluster** (Fargate) with **public subnets** and a SG that allows inbound **443** from your users.
* Optional: **EFS** file system + access point in the same VPC/subnets (if you want persistence).

> If you already have a working ECS/Fargate MeshCentral task, you can point this SAM stack at it via parameters and skip the EFS bits.

---

## 3) Repo Layout

```
meshcentral-autostart/
├─ template.yaml
└─ src/
   ├─ start/handler.py
   └─ stop/handler.py
```

---

## 4) `template.yaml` (SAM)

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Transform: AWS::Serverless-2016-10-31
Description: MeshCentral auto-start/stop via DNS query (no ALB)

Parameters:
  ClusterArn:
    Type: String
    Description: ECS Cluster ARN or name
  ServiceName:
    Type: String
    Description: ECS Service name (MeshCentral)
  HostedZoneId:
    Type: String
    Description: Route53 Hosted Zone ID for support record
  RecordName:
    Type: String
    Description: FQDN to update (e.g., support.example.com.)
  ResolverLogGroupName:
    Type: String
    Description: Existing CloudWatch Log Group receiving Route53 Resolver query logs
  IdleMinutes:
    Type: Number
    Default: 30
    Description: Stop service if no sessions after this many minutes

Globals:
  Function:
    Runtime: python3.11
    Timeout: 60
    MemorySize: 256
    Tracing: Active
    Environment:
      Variables:
        CLUSTER: !Ref ClusterArn
        SERVICE: !Ref ServiceName
        HOSTED_ZONE_ID: !Ref HostedZoneId
        RECORD_NAME: !Ref RecordName
        IDLE_MINUTES: !Ref IdleMinutes

Resources:
  StartFunction:
    Type: AWS::Serverless::Function
    Properties:
      CodeUri: src/start
      Handler: handler.handler
      Policies:
        - Statement:
            - Effect: Allow
              Action: ["ecs:UpdateService","ecs:ListTasks","ecs:DescribeTasks"]
              Resource: "*"
            - Effect: Allow
              Action: ["ec2:DescribeNetworkInterfaces"]
              Resource: "*"
            - Effect: Allow
              Action: ["route53:ChangeResourceRecordSets"]
              Resource: !Sub arn:aws:route53:::hostedzone/${HostedZoneId}

  StopFunction:
    Type: AWS::Serverless::Function
    Properties:
      CodeUri: src/stop
      Handler: handler.handler
      Policies:
        - Statement:
            - Effect: Allow
              Action: ["ecs:UpdateService","ecs:ListTasks","ecs:DescribeTasks"]
              Resource: "*"
            - Effect: Allow
              Action: ["route53:ChangeResourceRecordSets"]
              Resource: !Sub arn:aws:route53:::hostedzone/${HostedZoneId}

  # Metric for DNS lookups to the support host
  DnsQueryMetric:
    Type: AWS::Logs::MetricFilter
    Properties:
      LogGroupName: !Ref ResolverLogGroupName
      FilterPattern: '{ $.queryName = "'!Ref RecordName'" }'
      MetricTransformations:
        - MetricName: SupportHostHits
          MetricNamespace: DNS
          MetricValue: '1'

  DnsQueryAlarm:
    Type: AWS::CloudWatch::Alarm
    Properties:
      AlarmName: !Sub SupportHost-DNS-Query-${RecordName}
      Namespace: DNS
      MetricName: SupportHostHits
      Statistic: Sum
      Period: 60
      EvaluationPeriods: 1
      Threshold: 0
      ComparisonOperator: GreaterThanThreshold
      TreatMissingData: notBreaching

  # Alarm -> StartFunction
  AlarmToStartRule:
    Type: AWS::Events::Rule
    Properties:
      EventPattern:
        source: ["aws.cloudwatch"]
        detail-type: ["CloudWatch Alarm State Change"]
        detail:
          state:
            value: ["ALARM"]
          alarmName: [!Ref DnsQueryAlarm]
      Targets:
        - Arn: !GetAtt StartFunction.Arn
          Id: StartFn
    DependsOn: DnsQueryAlarm

  PermissionForEventsToInvokeStart:
    Type: AWS::Lambda::Permission
    Properties:
      FunctionName: !Ref StartFunction
      Action: lambda:InvokeFunction
      Principal: events.amazonaws.com
      SourceArn: !GetAtt AlarmToStartRule.Arn

  # Periodic idle stop (e.g., every 10 minutes)
  IdleStopRule:
    Type: AWS::Events::Rule
    Properties:
      ScheduleExpression: rate(10 minutes)
      Targets:
        - Arn: !GetAtt StopFunction.Arn
          Id: StopFn

  PermissionForEventsToInvokeStop:
    Type: AWS::Lambda::Permission
    Properties:
      FunctionName: !Ref StopFunction
      Action: lambda:InvokeFunction
      Principal: events.amazonaws.com
      SourceArn: !GetAtt IdleStopRule.Arn

Outputs:
  StartFunctionName:
    Value: !Ref StartFunction
  StopFunctionName:
    Value: !Ref StopFunction
```

---

## 5) `src/start/handler.py`

```python
import os, time
import boto3

CLUSTER = os.environ["CLUSTER"]
SERVICE = os.environ["SERVICE"]
ZONE_ID = os.environ["HOSTED_ZONE_ID"]
RECORD  = os.environ["RECORD_NAME"]

ecs = boto3.client("ecs")
ec2 = boto3.client("ec2")
r53 = boto3.client("route53")

def _public_ip_for_running_task():
    tasks = ecs.list_tasks(cluster=CLUSTER, serviceName=SERVICE, desiredStatus="RUNNING").get("taskArns", [])
    if not tasks:
        return None
    t = ecs.describe_tasks(cluster=CLUSTER, tasks=[tasks[0]])["tasks"][0]
    eni = None
    for att in t.get("attachments", []):
        if att.get("type") == "ElasticNetworkInterface":
            for d in att.get("details", []):
                if d.get("name") == "networkInterfaceId":
                    eni = d.get("value")
                    break
    if not eni:
        return None
    ni = ec2.describe_network_interfaces(NetworkInterfaceIds=[eni])["NetworkInterfaces"][0]
    return ni.get("Association", {}).get("PublicIp")


def _upsert_a(ip):
    r53.change_resource_record_sets(
        HostedZoneId=ZONE_ID,
        ChangeBatch={
            "Changes": [
                {
                    "Action": "UPSERT",
                    "ResourceRecordSet": {
                        "Name": RECORD,
                        "Type": "A",
                        "TTL": 30,
                        "ResourceRecords": [{"Value": ip}],
                    },
                }
            ]
        },
    )


def handler(event, context):
    # Ensure service is running
    ecs.update_service(cluster=CLUSTER, service=SERVICE, desiredCount=1)

    # Wait for task + public IP
    for _ in range(36):  # up to ~3 minutes
        ip = _public_ip_for_running_task()
        if ip:
            _upsert_a(ip)
            break
        time.sleep(5)

    return {"ok": True}
```

---

## 6) `src/stop/handler.py`

```python
import os, time
import boto3

CLUSTER = os.environ["CLUSTER"]
SERVICE = os.environ["SERVICE"]
ZONE_ID = os.environ["HOSTED_ZONE_ID"]
RECORD  = os.environ["RECORD_NAME"]
IDLE_MIN = int(os.environ.get("IDLE_MINUTES", "30"))

ecs = boto3.client("ecs")
r53 = boto3.client("route53")

# Minimal policy: simply stop if there are no RUNNING tasks.
# Enhance by tracking last-activity in DynamoDB if you want precise idle windows.

def handler(event, context):
    tasks = ecs.list_tasks(cluster=CLUSTER, serviceName=SERVICE, desiredStatus="RUNNING").get("taskArns", [])
    if not tasks:
        ecs.update_service(cluster=CLUSTER, service=SERVICE, desiredCount=0)
        # Optionally delete A record (keep if you prefer cold-DNS)
        try:
            r53.change_resource_record_sets(
                HostedZoneId=ZONE_ID,
                ChangeBatch={
                    "Changes": [
                        {
                            "Action": "DELETE",
                            "ResourceRecordSet": {
                                "Name": RECORD,
                                "Type": "A",
                                "TTL": 30,
                            },
                        }
                    ]
                },
            )
        except Exception:
            pass
    return {"ok": True}
```

---

## 7) Deploy

```bash
# From meshcentral-autostart/
sam build
sam deploy \
  --guided \
  --stack-name meshcentral-autostart \
  --capabilities CAPABILITY_IAM
```

Fill parameters when prompted:

* `ClusterArn`: your ECS cluster ARN or name
* `ServiceName`: ECS service name (MeshCentral)
* `HostedZoneId`: Zxxxxxxxxxx
* `RecordName`: support.example.com.
* `ResolverLogGroupName`: /aws/route53resolver/<your-log-group>
* `IdleMinutes`: 30 (or your choice)

---

## 8) ECS/Fargate service (quick notes)

* **AssignPublicIp**: ENABLED in service networking.
* **Container**: `ylianst/meshcentral`, port 443.
* **SecurityGroup**: allow inbound 443 from your users; egress 0.0.0.0/0.
* **EFS** (optional): mount to `/meshcentral/meshcentral-data` if you want persistence.
* **TLS**: prefer **DNS‑01** ACME inside container; set `HOSTNAME` env to your FQDN.

---

## 9) Ops & Hardening

* **TTL** 30s on the A record for quick flips.
* **Abuse guard**: make the hostname semi‑secret or gate with WAF/IP allowlist.
* **Auditing**: log Start/Stop events to Aurora (add a line in Lambdas) with caseNumber.
* **Costs**: Fargate hours only when running; Route 53 + Lambda + Events ≈ pennies.

---

## 10) Optional: EFS & ECS infra via IaC

If you want, create a separate stack (CDK/CFN) that provisions:

* EFS (file system, mount targets, access point)
* ECS TaskDefinition (volumes/mounts for EFS)
* ECS Service (public subnets, public IP)
  This SAM stack focuses on the **auto‑start/stop** path so you can pair it with existing ECS infra.
