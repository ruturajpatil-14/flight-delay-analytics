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

The preflight allowance was 3 GB. The baseline covered January–August, and the second job processed September. Both jobs used preapproved IDs and a 70-minute worker deadline. The EC2 instance, EBS volume and public IPv4 ended with each worker.

## Measured resource use and account evidence

The two workers added up to **53 min 35 sec** from EC2 launch to CloudFormation stack deletion. At the regional listed rates, that conservative interval corresponds to about **$0.10** in EC2, gp3 and IPv4 charges before credits and tax. The S3 storage audit counted **258 object versions** totaling **812,731,456 bytes** (about **0.76 GiB**) after cleanup. The estimated storage cost at that size is about **$0.02 per month** before credits, tax, requests and transfer. Staging accounted for 88,570 bytes and expires under the staging-only lifecycle rule.

The AWS Free Tier API confirmed the plan remained **Free and active**, with expiration on **March 10, 2027**. The credit balance was **$119.969980** before the first run and **$119.888609** at the post-run check. The observed **$0.081371** decrease is for the account and cannot be assigned to this project from the available billing evidence. The published rates and resource durations above are separate estimates. [Cloud execution and cleanup](AWS_RUNBOOK.md)
