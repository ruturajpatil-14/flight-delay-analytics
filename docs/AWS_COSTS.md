# AWS resource and cost summary

**Estimate dated December 4, 2026.** This is a conservative budget for two V2 verification executions in Mumbai. AWS Price List API supplied the regional EC2, EBS, S3 Standard and request rates. AWS lists the IPv4 rate and the shared eligible internet transfer allowance separately. [EC2 pricing](https://aws.amazon.com/ec2/pricing/on-demand/) · [EBS pricing](https://aws.amazon.com/ebs/pricing/) · [S3 pricing](https://aws.amazon.com/s3/pricing/) · [IPv4 pricing](https://aws.amazon.com/vpc/pricing/)

| Item | Planning basis | Estimated USD |
| --- | --- | --- |
| EC2 | `m7i-flex.large` at $0.10075 per hour, up to three hours total | $0.3023 |
| Encrypted gp3 | 30 GB at $0.0912 per GB-month, prorated for three hours using a 720-hour month | $0.0114 |
| Temporary public IPv4 | One address at $0.005 per hour during each job | $0.0150 |
| Persistent S3 Standard | 3 GB planning allowance at $0.025 per GB-month, one month | $0.0750 |
| S3 write and list requests | 25,000 at $0.005 per 1,000 | $0.1250 |
| S3 read requests | 50,000 at $0.0004 per 1,000 | $0.0200 |
| Transfer contingency | Public release downloads are small. Reserve $0.15 if the shared eligible allowance is exhausted | $0.1500 |
| Worker logging | Compressed in S3 and included above. The worker has no CloudWatch log forwarding | Included |

The subtotal is **$0.70**. A conservative 18% India GST allowance brings it to **$0.83**. This is an estimate before credits, including about **$0.08 per month** for the 3 GB storage allowance before tax and any ongoing requests. Tax treatment and credit application depend on the AWS account. [AWS Asia-Pacific tax rates](https://aws.amazon.com/tax-help/apac-vat-rates/)

The 3 GB figure is a billing allowance. Persistent bytes must be measured from S3 after approval and verification, including retained versions. The initial job processes January–August. The second job processes September and compares all January–September aggregates with V1. Run IDs are approved in advance and each worker has a configurable deadline. The EC2 instance, EBS volume and public IPv4 end with the worker.

## Account and actual evidence

The AWS Free Tier API reported **Free and active**, with **$119.96998** in remaining credits and an expiration of **March 10, 2027**. This is a point-in-time observation. Check the account again immediately before creating AWS resources. The CLI's existing sign-in may need renewal even though the connected AWS tool can read the account plan.

The V1 run took 40 minutes and 20 seconds on the same instance family. A V1 billing line attributable to that run was unavailable during this audit. V2 cloud provisioning remains behind the approval gate. Budgeted charges and measured usage should be reported separately once the V2 runs complete. [Cloud execution and cleanup](AWS_RUNBOOK.md)
